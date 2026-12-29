use std::collections::BTreeMap;

use kian_core::events::{EndReason, EventKind};
use kian_store::{EventStore, InboxError};
use kian_superagent::{BoundThread, ThreadLiveness, bound_workers, thread_liveness};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerActivity {
    Busy,
    Idle,
    Unknown,
}

impl WorkerActivity {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Busy => "busy",
            Self::Idle => "idle",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct WorkerBindingState {
    pub live: Vec<BoundThread>,
    pub reserved: Vec<BoundThread>,
    pub unresolved: bool,
}

impl WorkerBindingState {
    #[must_use]
    pub fn activity(&self) -> WorkerActivity {
        if !self.live.is_empty() || !self.reserved.is_empty() {
            WorkerActivity::Busy
        } else if self.unresolved {
            WorkerActivity::Unknown
        } else {
            WorkerActivity::Idle
        }
    }
}

pub async fn binding_states<F>(
    store: &EventStore,
    now_ms: u64,
    queue_timeout_for: F,
) -> Result<BTreeMap<String, WorkerBindingState>, InboxError>
where
    F: Fn(&str) -> u64,
{
    let lineage = crate::cache_metrics::thread_started_events(store).await?;
    let mut states: BTreeMap<String, WorkerBindingState> = BTreeMap::new();
    for (id, threads) in bound_workers(&lineage) {
        let ttl_ms = queue_timeout_for(&id);
        let mut state = WorkerBindingState::default();
        for thread in threads {
            let events = match store
                .scan_kinds(
                    thread.worker_session,
                    &[
                        EventKind::SessionCreated,
                        EventKind::InputAdmitted,
                        EventKind::ThreadCompleted,
                        EventKind::SessionEnded {
                            reason: EndReason::Completed,
                        },
                    ],
                )
                .await
            {
                Ok(events) => events,
                Err(_) => {
                    state.unresolved = true;
                    continue;
                }
            };
            match thread_liveness(&events) {
                ThreadLiveness::Live => state.live.push(thread),
                ThreadLiveness::NeverStarted => {
                    if now_ms.saturating_sub(thread.started_ts) < ttl_ms {
                        state.reserved.push(thread);
                    }
                }
                ThreadLiveness::Released => {}
            }
        }
        states.insert(id, state);
    }
    Ok(states)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kian_core::events::{Event, SCHEMA_VERSION};
    use kian_core::model::{Epoch, SessionId};
    use kian_store::AppendGuard;
    use serde_json::json;
    use uuid::Uuid;

    const T0: u64 = 1_000;
    const TTL: u64 = 500;

    async fn append(
        store: &EventStore,
        session: SessionId,
        seq: u64,
        kind: EventKind,
        bytes: serde_json::Value,
    ) {
        store
            .append(
                session,
                Event {
                    seq,
                    session,
                    epoch: Epoch(0),
                    ts: T0,
                    kind,
                    bytes,
                    version: SCHEMA_VERSION,
                },
                AppendGuard {
                    epoch: Epoch(0),
                    expected_seq: seq,
                },
            )
            .await
            .expect("append");
    }

    async fn seed_binding(store: &EventStore, worker: &str, worker_session: SessionId) {
        let root = SessionId::new();
        append(store, root, 1, EventKind::SessionCreated, json!({})).await;
        append(
            store,
            root,
            2,
            EventKind::ThreadStarted,
            json!({
                "thread_id": Uuid::new_v4().to_string(),
                "parent": root.0.to_string(),
                "worker": worker_session.0.to_string(),
                "pinned_version": 1,
                "task": {"role": "user", "content": "delegate"},
                "exec_worker": worker,
            }),
        )
        .await;
    }

    async fn seed_worker(store: &EventStore, worker_session: SessionId, endings: &[EventKind]) {
        append(
            store,
            worker_session,
            1,
            EventKind::SessionCreated,
            json!({}),
        )
        .await;
        append(
            store,
            worker_session,
            2,
            EventKind::InputAdmitted,
            json!({"role": "user", "content": "task"}),
        )
        .await;
        for (seq, kind) in (3..).zip(endings.iter()) {
            let bytes = if *kind == EventKind::ThreadCompleted {
                json!({"status": "completed"})
            } else {
                json!({})
            };
            append(store, worker_session, seq, *kind, bytes).await;
        }
    }

    async fn open_store(name: &str) -> (EventStore, std::path::PathBuf) {
        let path = std::env::temp_dir().join(format!(
            "kian-worker-activity-{name}-{}.sqlite",
            Uuid::new_v4()
        ));
        let store = EventStore::open(&path).await.expect("open store");
        (store, path)
    }

    #[tokio::test]
    async fn live_binding_is_busy_and_released_binding_is_idle() {
        let (store, path) = open_store("live").await;
        let live = SessionId::new();
        let released = SessionId::new();
        seed_binding(&store, "mac-mini", live).await;
        seed_worker(&store, live, &[]).await;
        seed_binding(&store, "builder-1", released).await;
        seed_worker(&store, released, &[EventKind::ThreadCompleted]).await;

        let states = binding_states(&store, T0, |_| TTL).await.expect("states");
        assert_eq!(states["mac-mini"].live.len(), 1);
        assert_eq!(states["mac-mini"].activity(), WorkerActivity::Busy);
        assert!(states["builder-1"].live.is_empty());
        assert_eq!(states["builder-1"].activity(), WorkerActivity::Idle);
        store.close().await;
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn resumable_endings_still_hold_the_worker() {
        let (store, path) = open_store("resumable").await;
        let cases = [
            (
                "interrupted",
                EventKind::SessionEnded {
                    reason: EndReason::Interrupted,
                },
            ),
            (
                "awaiting-input",
                EventKind::SessionEnded {
                    reason: EndReason::AwaitingInput,
                },
            ),
            (
                "awaiting-budget",
                EventKind::SessionEnded {
                    reason: EndReason::AwaitingBudget,
                },
            ),
        ];
        for (name, ending) in cases {
            let session = SessionId::new();
            seed_binding(&store, name, session).await;
            seed_worker(&store, session, &[ending]).await;
        }
        let failed_session = SessionId::new();
        seed_binding(&store, "failed-status", failed_session).await;
        append(
            &store,
            failed_session,
            1,
            EventKind::SessionCreated,
            json!({}),
        )
        .await;
        append(
            &store,
            failed_session,
            2,
            EventKind::InputAdmitted,
            json!({}),
        )
        .await;
        append(
            &store,
            failed_session,
            3,
            EventKind::ThreadCompleted,
            json!({"status": "failed"}),
        )
        .await;

        let states = binding_states(&store, T0, |_| TTL).await.expect("states");
        for name in [
            "interrupted",
            "awaiting-input",
            "awaiting-budget",
            "failed-status",
        ] {
            assert_eq!(states[name].activity(), WorkerActivity::Busy, "{name}");
        }
        store.close().await;
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn cancelled_and_rotated_endings_release_the_worker() {
        let (store, path) = open_store("released").await;
        for (name, reason) in [
            ("cancelled", EndReason::Cancelled),
            ("rotated", EndReason::Rotated),
            ("completed", EndReason::Completed),
        ] {
            let session = SessionId::new();
            seed_binding(&store, name, session).await;
            seed_worker(&store, session, &[EventKind::SessionEnded { reason }]).await;
        }
        let states = binding_states(&store, T0, |_| TTL).await.expect("states");
        for name in ["cancelled", "rotated", "completed"] {
            assert_eq!(states[name].activity(), WorkerActivity::Idle, "{name}");
        }
        store.close().await;
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn never_started_reservation_is_busy_until_its_queue_timeout() {
        let (store, path) = open_store("reservation").await;
        let session = SessionId::new();
        seed_binding(&store, "reserved", session).await;
        append(&store, session, 1, EventKind::SessionCreated, json!({})).await;

        let before = binding_states(&store, T0 + TTL - 1, |_| TTL)
            .await
            .expect("states");
        assert_eq!(before["reserved"].reserved.len(), 1);
        assert_eq!(before["reserved"].activity(), WorkerActivity::Busy);

        let after = binding_states(&store, T0 + TTL, |_| TTL)
            .await
            .expect("states");
        assert!(after["reserved"].reserved.is_empty());
        assert_eq!(after["reserved"].activity(), WorkerActivity::Idle);
        store.close().await;
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn multiple_live_bindings_still_read_busy() {
        let (store, path) = open_store("multiple").await;
        for _ in 0..2 {
            let session = SessionId::new();
            seed_binding(&store, "mac-mini", session).await;
            seed_worker(&store, session, &[]).await;
        }
        let states = binding_states(&store, T0, |_| TTL).await.expect("states");
        assert_eq!(states["mac-mini"].live.len(), 2);
        assert_eq!(states["mac-mini"].activity(), WorkerActivity::Busy);
        store.close().await;
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn unresolved_projection_is_unknown_not_idle() {
        let state = WorkerBindingState {
            unresolved: true,
            ..WorkerBindingState::default()
        };
        assert_eq!(state.activity(), WorkerActivity::Unknown);
        assert_eq!(state.activity().as_str(), "unknown");
        assert_eq!(
            WorkerBindingState::default().activity(),
            WorkerActivity::Idle
        );
    }
}
