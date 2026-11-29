//! Assembly adapters for the job conductor (design/JOB-MODEL.md §5.3,
//! §13.1, §13.3).
//!
//! These carry no semantics of their own: they translate the bundle's
//! ports onto the drain, the mounted inbox and the resolved job catalogue.
//! The conductor's decisions (readiness, placement, retries, verdicts) live
//! in `kian_superagent::job::conduct` and stay there.
//!
//! - `DrainRunPort` — the conductor's write path: its own drain's append
//!   and cached read, the interrupt flag, and the rows it promotes. Nothing
//!   here can reach another session's drain (constraint 9, J5).
//! - `JobAlertPort` — §13.3's alert admission. The catalogue is resolved
//!   after the driver is assembled (the plugin runs before the engine), so
//!   it is installed into this port at boot by `Server::from_config`; an
//!   unmounted catalogue yields no alerts, never a fabricated one.
//! - `EmptyDirectory` — a deployment with no worker catalogue. Placement
//!   then refuses with `no_capable_worker`, which is the honest answer: a
//!   capability nobody declared is not a capability the runtime may assume.

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use futures::future::BoxFuture;
use futures::stream::{BoxStream, StreamExt};
use kian_core::events::{Event, EventKind};
use kian_core::model::SessionId;
use kian_core::seams::LoopOutcome;
use kian_orchestrator::DrainCtx;
use kian_store::EventStore;
use kian_store::artifact::StoredJobTriggerCursorWrite;
use kian_superagent::WorkerStreamsPort;
use kian_superagent::job::alert::AlertSpec;
use kian_superagent::job::conduct::{
    AlertPort, ChildCancelOutcome, ChildCancelPort, ChildCancelRequest, DeliverPort, RunPort,
    RunPortFor,
};
use kian_superagent::job::dependency::{
    RunLookupError, RunLookupPort, RunSnapshot, RunVerdictFact, StepVerdictFact,
};
use kian_superagent::job::inbox::{
    InboxWriteError as JobInboxWriteError, InboxWriter as JobInboxWriter,
};
use kian_superagent::job::status::{self, JobMarker};
use kian_superagent::job::trigger::{
    ChannelOccurrence, ChannelOccurrencePort, EventSourcePort, EventTail, JobTrigger,
    JobTriggerCoordinator, ParentVerdict, ParentVerdictPort, ParentWatermark,
    TriggerAdmissionOutcome, TriggerCursor, TriggerCursorPort, TriggerOutcome, TriggerRunPort,
    TriggerRunRequest,
};
use kian_superagent::router::{
    JobPlanAdmissionRequest, JobPlanAdmissionStore, JobPlanContextCheck, JobPlanSource,
    admit_job_plan_with_trigger_ref,
};
use kian_superagent::{InboxWriter, MemberView, WorkerDirectoryError, WorkerDirectoryPort};
use serde_json::Value;

/// The server clock, adapted to the conductor's own clock trait.
///
/// The trait is declared by the bundle (JOB-MODEL §5.4) so the conductor can
/// read a monotonic millisecond clock without naming an orchestrator type; the
/// server's real clock is this adapter's input.
pub struct JobClock(Arc<dyn kian_orchestrator::Clock>);

impl JobClock {
    pub fn new(clock: Arc<dyn kian_orchestrator::Clock>) -> Self {
        Self(clock)
    }
}

impl kian_superagent::job::conduct::Clock for JobClock {
    fn now_ms(&self) -> u64 {
        self.0.now_ms()
    }
}

/// The conductor's `RunPort` over one drain hold (JOB-MODEL §5.3).
///
/// Writes carry the hold's epoch, so a stale port is fenced out by the store
/// exactly like every other drain write (constraint 5).
struct DrainRunPort(DrainCtx);

impl RunPort for DrainRunPort {
    fn session(&self) -> SessionId {
        self.0.session()
    }

    fn emit(&self, kind: EventKind, bytes: Value) -> BoxFuture<'static, Result<(), String>> {
        let ctx = self.0.clone();
        Box::pin(async move {
            ctx.append(kind, bytes)
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
        })
    }

    fn read_stream(&self) -> BoxFuture<'static, Result<Vec<Event>, String>> {
        let ctx = self.0.clone();
        Box::pin(async move { ctx.events_vec().await.map_err(|error| error.to_string()) })
    }

    fn interrupt_requested(&self) -> bool {
        self.0.interrupt_requested()
    }

    fn take_inputs(&self) -> BoxFuture<'static, Result<Vec<Value>, String>> {
        let ctx = self.0.clone();
        Box::pin(async move {
            ctx.take_eligible_inputs()
                .await
                .map(|rows| rows.into_iter().map(|row| row.payload).collect())
                .map_err(|error| error.to_string())
        })
    }
}

/// The per-hold `RunPort` factory (the `PortFor` shape of the other
/// decorators).
#[must_use]
pub fn run_port_for_ctx() -> RunPortFor<DrainCtx> {
    Arc::new(|ctx: &DrainCtx| Arc::new(DrainRunPort(ctx.clone())) as Arc<dyn RunPort>)
}

/// The real read-only exact-run adapter: derive the target session from
/// `(job, slot)`, then read that one committed stream from `EventStore`.
pub struct StoreRunLookupPort {
    store: EventStore,
}

impl StoreRunLookupPort {
    #[must_use]
    pub fn new(store: EventStore) -> Self {
        Self { store }
    }
}

impl RunLookupPort for StoreRunLookupPort {
    fn lookup(
        &self,
        job: String,
        slot: String,
    ) -> BoxFuture<'static, Result<Option<RunSnapshot>, RunLookupError>> {
        let store = self.store.clone();
        Box::pin(async move {
            let session = kian_superagent::job::plan::run_session(&job, &slot);
            let events = store
                .rebuild(session)
                .await
                .map_err(|error| RunLookupError::Unreadable(error.to_string()))?;
            let marker = match status::marker(&events) {
                None => return Ok(None),
                Some(Ok(marker)) => marker,
                Some(Err(error)) => {
                    let detail = error.to_string();
                    return Err(match error {
                        status::MarkerError::DigestMismatch { .. }
                        | status::MarkerError::Duplicate { .. }
                        | status::MarkerError::NotOnFirstInput { .. }
                        | status::MarkerError::InvalidProvenance { .. } => {
                            RunLookupError::IdentityConflict(detail)
                        }
                        status::MarkerError::Malformed(_) => RunLookupError::Unreadable(detail),
                    });
                }
            };
            let run_verdict = status::run_verdict(&events)
                .map(|verdict| {
                    let plan_digest = verdict
                        .payload
                        .get(status::JOB_KEY)
                        .and_then(|job| job.get("plan_digest"))
                        .and_then(Value::as_str)
                        .ok_or_else(|| {
                            RunLookupError::Unreadable(
                                "the committed run verdict carries no plan_digest".to_string(),
                            )
                        })?;
                    Ok(RunVerdictFact {
                        outcome: verdict.outcome,
                        plan_digest: plan_digest.to_string(),
                    })
                })
                .transpose()?;
            let step_verdicts = status::step_verdicts(&events)
                .into_iter()
                .map(|verdict| StepVerdictFact {
                    step: verdict.step,
                    attempt: verdict.attempt,
                    outcome: verdict.outcome,
                })
                .collect();
            Ok(Some(RunSnapshot {
                session,
                marker,
                run_verdict,
                step_verdicts,
            }))
        })
    }
}

/// §13.3's alert port: the declared alerts of a job, admitted as ordinary
/// input rows through the mounted inbox (durable row first, then the
/// advisory wake — constraint 6).
pub struct JobAlertPort {
    inbox: Arc<dyn InboxWriter>,
    catalog: std::sync::OnceLock<Arc<crate::job_config::JobCatalog>>,
}

impl JobAlertPort {
    /// A port with no catalogue yet — the plugin assembles before the
    /// config-resolved catalogue exists.
    #[must_use]
    pub fn new(inbox: Arc<dyn InboxWriter>) -> Arc<Self> {
        Arc::new(Self {
            inbox,
            catalog: std::sync::OnceLock::new(),
        })
    }

    /// Installs the boot-resolved catalogue. Returns `false` when one was
    /// already installed (the first boot resolution wins; a reload never
    /// silently re-points a mounted port).
    pub fn install(&self, catalog: Arc<crate::job_config::JobCatalog>) -> bool {
        self.catalog.set(catalog).is_ok()
    }

    /// Whether a catalogue is mounted (an unmounted port admits nothing —
    /// the run still ends and its failure is still recorded).
    #[must_use]
    pub fn mounted(&self) -> bool {
        self.catalog.get().is_some()
    }
}

impl AlertPort for JobAlertPort {
    fn alerts_for(&self, job_id: &str) -> Vec<AlertSpec> {
        let Some(catalog) = self.catalog.get() else {
            return Vec::new();
        };
        catalog
            .alerts_for(job_id)
            .iter()
            .map(|alert| AlertSpec {
                id: alert.id.clone(),
                channel: alert.channel.clone(),
                target: alert.target.clone(),
            })
            .collect()
    }

    fn raise(
        &self,
        session: SessionId,
        payload: Value,
        key: String,
    ) -> BoxFuture<'static, Result<(), String>> {
        let inbox = Arc::clone(&self.inbox);
        Box::pin(async move {
            let marker = payload
                .get(kian_superagent::job::status::JOB_KEY)
                .ok_or_else(|| "alert input carries no job marker".to_string())?;
            let marker = kian_superagent::job::status::parse_marker(marker)
                .map_err(|error| format!("invalid alert marker: {error}"))?;
            let failed_run = marker
                .slot
                .strip_prefix("alert:")
                .filter(|suffix| !suffix.is_empty())
                .ok_or_else(|| "alert slot does not name a failed run".to_string())?;
            if marker.trigger != kian_superagent::job::alert::TRIGGER_ALERT
                || !(marker.job_id.starts_with("alert:") || marker.job_id.starts_with("alert."))
                || marker.run_id
                    != kian_superagent::job::plan::alert_run_id(&marker.job_id, failed_run)
                || key != format!("kian:alert:{failed_run}")
            {
                return Err("alert run identity does not match its failed run".to_string());
            }
            let violations = kian_superagent::job::plan::validate_plan(&marker.plan);
            if !violations.is_empty() {
                return Err(format!(
                    "invalid alert plan: {}",
                    violations
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join("; ")
                ));
            }
            inbox
                .admit(session, payload, Some(key))
                .await
                .map_err(|error| error.to_string())?;
            let _ = inbox.wake(session);
            Ok(())
        })
    }
}

/// The parent-side child-cancel adapter: derive the durable intent, admit it
/// to the child inbox, then fire only the advisory wake.
pub struct JobChildCancelPort {
    inbox: Arc<dyn JobInboxWriter>,
    wake: Arc<dyn InboxWriter>,
    streams: Arc<dyn WorkerStreamsPort>,
}

impl JobChildCancelPort {
    #[must_use]
    pub fn new(
        inbox: Arc<dyn JobInboxWriter>,
        wake: Arc<dyn InboxWriter>,
        streams: Arc<dyn WorkerStreamsPort>,
    ) -> Arc<Self> {
        Arc::new(Self {
            inbox,
            wake,
            streams,
        })
    }
}

impl ChildCancelPort for JobChildCancelPort {
    fn cancel(
        &self,
        request: ChildCancelRequest,
    ) -> BoxFuture<'static, Result<ChildCancelOutcome, String>> {
        let inbox = Arc::clone(&self.inbox);
        let wake = Arc::clone(&self.wake);
        let streams = Arc::clone(&self.streams);
        Box::pin(async move {
            let mut target_epoch = request.target_epoch;
            match streams.read_stream(request.child).await {
                Ok(events)
                    if events.is_empty()
                        || !events
                            .iter()
                            .any(|event| event.kind == EventKind::InputAdmitted) =>
                {
                    return Ok(ChildCancelOutcome::SatisfiedNoChild);
                }
                Ok(events) => {
                    target_epoch =
                        target_epoch.or_else(|| events.last().map(|event| event.epoch.0));
                    let terminal = events.iter().rev().find_map(|event| match event.kind {
                        EventKind::SessionEnded { reason } => Some(matches!(
                            reason,
                            kian_core::events::EndReason::Completed
                                | kian_core::events::EndReason::Cancelled
                                | kian_core::events::EndReason::Rotated
                        )),
                        _ => None,
                    });
                    if terminal == Some(true) {
                        return Ok(ChildCancelOutcome::AlreadyTerminal);
                    }
                }
                Err(_) => {}
            }
            let intent = kian_core::control::InterruptIntent {
                reason: Some(request.reason),
                requested_by: Some(request.requested_by),
                requested_at_ms: request.requested_at_ms,
                target_epoch,
                terminal: true,
                cause: Some(kian_core::control::InterruptIntent::JOB_CHILD_CANCEL.to_string()),
            };
            intent.validate()?;
            let key = kian_core::control::InterruptIntent::job_child_cancel_idempotency_key(
                &request.run,
                &request.step,
                request.attempt,
                target_epoch,
            );
            match inbox
                .admit(request.child, intent.envelope(), Some(key))
                .await
            {
                Ok(receipt) => {
                    let _ = wake.wake(request.child);
                    Ok(if receipt.deduplicated {
                        ChildCancelOutcome::Deduplicated
                    } else {
                        ChildCancelOutcome::Accepted
                    })
                }
                Err(JobInboxWriteError::SessionTerminal { .. }) => {
                    match streams.read_stream(request.child).await {
                        Ok(events)
                            if events.is_empty()
                                || !events
                                    .iter()
                                    .any(|event| event.kind == EventKind::InputAdmitted) =>
                        {
                            Ok(ChildCancelOutcome::SatisfiedNoChild)
                        }
                        Ok(events)
                            if events.iter().rev().any(|event| {
                                matches!(
                                    event.kind,
                                    EventKind::SessionEnded {
                                        reason: kian_core::events::EndReason::Completed
                                            | kian_core::events::EndReason::Cancelled
                                            | kian_core::events::EndReason::Rotated
                                    }
                                )
                            }) =>
                        {
                            Ok(ChildCancelOutcome::AlreadyTerminal)
                        }
                        Ok(_) => Err("child refused admission but is not terminal".to_string()),
                        Err(error) => Err(error.0),
                    }
                }
                Err(JobInboxWriteError::Write(error)) => Err(error),
            }
        })
    }
}

struct StoreParentVerdictPort {
    store: EventStore,
}

impl ParentVerdictPort for StoreParentVerdictPort {
    fn settled_head(
        &self,
        source_job: String,
    ) -> BoxFuture<'static, Result<Option<ParentWatermark>, String>> {
        let store = self.store.clone();
        Box::pin(async move {
            let Some((ts, session, seq)) = store
                .job_trigger_verdict_head(&source_job)
                .await
                .map_err(|error| error.to_string())?
            else {
                return Ok(None);
            };
            let session = uuid::Uuid::parse_str(&session)
                .map(SessionId)
                .map_err(|error| format!("source verdict session `{session}`: {error}"))?;
            Ok(Some(ParentWatermark {
                ts,
                session: Some(session),
                seq,
            }))
        })
    }

    fn verdicts_after(
        &self,
        source_job: String,
        after: ParentWatermark,
        limit: usize,
    ) -> BoxFuture<'static, Result<Vec<ParentVerdict>, String>> {
        let store = self.store.clone();
        Box::pin(async move {
            let session = after
                .session
                .map(|session| session.0.to_string())
                .unwrap_or_default();
            let events = store
                .job_trigger_verdicts_after(&source_job, after.ts, &session, after.seq, limit)
                .await
                .map_err(|error| error.to_string())?;
            let mut verdicts = Vec::with_capacity(events.len());
            for event in events {
                let Some(verdict) = status::run_verdict(std::slice::from_ref(&event)) else {
                    continue;
                };
                let stream = store
                    .rebuild(event.session)
                    .await
                    .map_err(|error| error.to_string())?;
                let marker = status::scan_marker(&stream)
                    .first
                    .ok_or_else(|| "source verdict stream has no job marker".to_string())?
                    .map_err(|error| error.to_string())?
                    .marker;
                if marker.job_id != source_job {
                    continue;
                }
                let outcome = match verdict.outcome {
                    kian_superagent::job::outcome::RunOutcome::Succeeded => {
                        TriggerOutcome::Succeeded
                    }
                    kian_superagent::job::outcome::RunOutcome::Unverified => {
                        TriggerOutcome::Unverified
                    }
                    kian_superagent::job::outcome::RunOutcome::Failed => TriggerOutcome::Failed,
                    kian_superagent::job::outcome::RunOutcome::Cancelled => {
                        TriggerOutcome::Cancelled
                    }
                };
                verdicts.push(ParentVerdict {
                    source_run: marker.run_id.clone(),
                    source_session: event.session,
                    verdict_seq: event.seq,
                    verdict_ts: event.ts,
                    outcome,
                    ancestry: marker_ancestry(&marker),
                });
            }
            Ok(verdicts)
        })
    }
}

struct StoreChannelOccurrencePort {
    store: EventStore,
}

impl ChannelOccurrencePort for StoreChannelOccurrencePort {
    fn head(&self, channel: String) -> BoxFuture<'static, Result<u64, String>> {
        let store = self.store.clone();
        Box::pin(async move {
            store
                .job_trigger_channel_head(&channel)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn occurrences_after(
        &self,
        channel: String,
        after_admitted_seq: u64,
        limit: usize,
    ) -> BoxFuture<'static, Result<Vec<ChannelOccurrence>, String>> {
        let store = self.store.clone();
        Box::pin(async move {
            let rows = store
                .job_trigger_channel_inputs_after(&channel, after_admitted_seq, limit)
                .await
                .map_err(|error| error.to_string())?;
            Ok(rows
                .into_iter()
                .map(|row| {
                    let kian = row
                        .payload
                        .get("kian")
                        .or_else(|| row.payload.pointer("/content/kian"));
                    let spill = row.payload.get("spill");
                    let event_id = row
                        .idempotency_key
                        .strip_prefix(&format!("chan:{channel}:"))
                        .unwrap_or_default()
                        .to_string();
                    let topic = spill
                        .and_then(|spill| spill.get("topic"))
                        .or_else(|| kian.and_then(|kian| kian.get("topic")))
                        .and_then(Value::as_str)
                        .map(str::to_string);
                    let payload = spill
                        .and_then(|spill| spill.get("raw"))
                        .or_else(|| kian.and_then(|kian| kian.get("raw")))
                        .cloned()
                        .unwrap_or_else(|| row.payload.clone());
                    ChannelOccurrence {
                        admitted_seq: row.admitted_seq,
                        channel: channel.clone(),
                        event_id,
                        topic,
                        ancestry: channel_ancestry(&payload),
                        payload,
                    }
                })
                .collect())
        })
    }
}

struct StoreSessionEventPort {
    store: EventStore,
}

impl EventSourcePort for StoreSessionEventPort {
    fn tail(
        &self,
        session: SessionId,
        after_seq: u64,
        limit: usize,
    ) -> BoxFuture<'static, Result<EventTail, String>> {
        let store = self.store.clone();
        Box::pin(async move {
            let head = store
                .head(session)
                .await
                .map_err(|error| error.to_string())?;
            let version = head.next_seq.saturating_sub(1);
            let start = after_seq.saturating_add(1);
            let end = start
                .saturating_add(limit.max(1) as u64)
                .min(version.saturating_add(1));
            let events = if start < end {
                store
                    .scan(session, start..end)
                    .await
                    .map_err(|error| error.to_string())?
            } else {
                Vec::new()
            };
            let terminal = end == version.saturating_add(1)
                && events
                    .last()
                    .is_some_and(|event| matches!(event.kind, EventKind::SessionEnded { .. }));
            Ok(EventTail {
                version,
                events,
                terminal,
            })
        })
    }

    fn ancestry(&self, session: SessionId) -> BoxFuture<'static, Result<Vec<String>, String>> {
        let store = self.store.clone();
        Box::pin(async move {
            let events = store
                .rebuild(session)
                .await
                .map_err(|error| error.to_string())?;
            if let Some(marker) = status::marker(&events) {
                let marker = marker.map_err(|error| error.to_string())?;
                return Ok(marker_ancestry(&marker));
            }
            let Some(parent) = events
                .iter()
                .rev()
                .find(|event| event.kind == EventKind::ThreadStarted)
                .and_then(|event| event.bytes.get("parent"))
                .and_then(Value::as_str)
                .and_then(|raw| uuid::Uuid::parse_str(raw).ok())
                .map(SessionId)
            else {
                return Ok(Vec::new());
            };
            let parent_events = store
                .rebuild(parent)
                .await
                .map_err(|error| error.to_string())?;
            let Some(marker) = status::marker(&parent_events) else {
                return Ok(Vec::new());
            };
            let marker = marker.map_err(|error| error.to_string())?;
            Ok(marker_ancestry(&marker))
        })
    }
}

struct StoreTriggerCursorPort {
    store: EventStore,
}

impl TriggerCursorPort for StoreTriggerCursorPort {
    fn load(
        &self,
        trigger_id: String,
        position: String,
    ) -> BoxFuture<'static, Result<Option<TriggerCursor>, String>> {
        let store = self.store.clone();
        Box::pin(async move {
            store
                .load_job_trigger_cursor(&trigger_id, &position)
                .await
                .map(|cursor| {
                    cursor.map(|cursor| TriggerCursor {
                        declaration_digest: cursor.declaration_digest,
                        after_ts: cursor.cursor_ts,
                        after_session: uuid::Uuid::parse_str(&cursor.cursor_session)
                            .ok()
                            .map(SessionId),
                        after_seq: cursor.cursor_seq,
                    })
                })
                .map_err(|error| error.to_string())
        })
    }

    fn store(
        &self,
        trigger_id: String,
        position: String,
        cursor: TriggerCursor,
    ) -> BoxFuture<'static, Result<TriggerCursor, String>> {
        let store = self.store.clone();
        Box::pin(async move {
            store
                .store_job_trigger_cursor(&trigger_id, &position, &cursor_write(&cursor))
                .await
                .map(|cursor| TriggerCursor {
                    declaration_digest: cursor.declaration_digest,
                    after_ts: cursor.cursor_ts,
                    after_session: uuid::Uuid::parse_str(&cursor.cursor_session)
                        .ok()
                        .map(SessionId),
                    after_seq: cursor.cursor_seq,
                })
                .map_err(|error| error.to_string())
        })
    }

    fn advance(
        &self,
        trigger_id: String,
        position: String,
        expected_digest: String,
        cursor: TriggerCursor,
    ) -> BoxFuture<'static, Result<(), String>> {
        let store = self.store.clone();
        Box::pin(async move {
            store
                .advance_job_trigger_cursor(
                    &trigger_id,
                    &position,
                    &expected_digest,
                    &cursor_write(&cursor),
                )
                .await
                .map_err(|error| error.to_string())
        })
    }
}

struct CatalogJobTriggerRunPort {
    catalog: OnceLock<Arc<crate::job_config::JobCatalog>>,
    store: Arc<dyn JobPlanAdmissionStore>,
    context_check: Arc<JobPlanContextCheck>,
}

impl CatalogJobTriggerRunPort {
    fn install(&self, catalog: Arc<crate::job_config::JobCatalog>) -> bool {
        self.catalog.set(catalog).is_ok()
    }
}

impl TriggerRunPort for CatalogJobTriggerRunPort {
    fn admit(
        &self,
        request: TriggerRunRequest,
    ) -> BoxFuture<'static, Result<TriggerAdmissionOutcome, String>> {
        let catalog = self.catalog.get().cloned();
        let store = Arc::clone(&self.store);
        let context_check = Arc::clone(&self.context_check);
        Box::pin(async move {
            let catalog =
                catalog.ok_or_else(|| "job trigger catalog is not installed".to_string())?;
            let Some(job) = catalog.job(&request.job_id) else {
                return Ok(TriggerAdmissionOutcome::Refused {
                    code: "invalid_job_input".to_string(),
                    detail: format!("job `{}` is not declared", request.job_id),
                });
            };
            let prepared = catalog
                .admission_with_trigger_ref(&request.job_id, request.trigger, &request.trigger_ref)
                .ok_or_else(|| "job trigger admission preparation failed".to_string())?;
            debug_assert_eq!(prepared.slot, request.trigger_ref.slot());
            let path = format!("superagent.jobs.triggers[{}]", request.trigger_ref.id);
            let outcome = admit_job_plan_with_trigger_ref(
                store.as_ref(),
                JobPlanAdmissionRequest {
                    candidate: job.plan.frozen_json(),
                    requested_job: request.job_id,
                    slot: request.trigger_ref.slot(),
                    trigger: request.trigger.to_string(),
                    source: JobPlanSource::Config,
                    selfdev: None,
                    path,
                },
                context_check.as_ref(),
                &request.trigger_ref,
            )
            .await;
            match outcome {
                Ok(receipt) if receipt.deduplicated => Ok(TriggerAdmissionOutcome::Deduplicated {
                    run_id: receipt.run_id,
                    session: receipt.session,
                }),
                Ok(receipt) => Ok(TriggerAdmissionOutcome::Admitted {
                    run_id: receipt.run_id,
                    session: receipt.session,
                }),
                Err(error) => {
                    let detail = error.to_string();
                    if detail.contains("admission storage read/write failed") {
                        return Err(detail);
                    }
                    let code = if detail.contains("event_trigger_identity_conflict") {
                        "event_trigger_identity_conflict"
                    } else {
                        "invalid_job_input"
                    };
                    Ok(TriggerAdmissionOutcome::Refused {
                        code: code.to_string(),
                        detail,
                    })
                }
            }
        })
    }
}

pub struct JobTriggerAssembly {
    coordinator: Arc<JobTriggerCoordinator>,
    run_port: Arc<CatalogJobTriggerRunPort>,
}

impl JobTriggerAssembly {
    #[must_use]
    pub fn new(
        store: EventStore,
        wake: Arc<dyn InboxWriter>,
        channels: BTreeMap<String, crate::config::ChannelConfig>,
    ) -> Arc<Self> {
        let run_port = Arc::new(CatalogJobTriggerRunPort {
            catalog: OnceLock::new(),
            store: crate::job_config::StoreJobAdmission::new(
                store.clone(),
                Some(Arc::new(move |session| {
                    let _ = wake.wake(session);
                })),
            ),
            context_check: crate::job_config::job_plan_context_check(channels),
        });
        let coordinator = JobTriggerCoordinator::new(
            Arc::new(StoreParentVerdictPort {
                store: store.clone(),
            }),
            Arc::new(StoreChannelOccurrencePort {
                store: store.clone(),
            }),
            Arc::new(StoreSessionEventPort {
                store: store.clone(),
            }),
            Arc::new(StoreTriggerCursorPort { store }),
            Arc::clone(&run_port) as Arc<dyn TriggerRunPort>,
        );
        Arc::new(Self {
            coordinator,
            run_port,
        })
    }

    pub fn install(&self, catalog: Arc<crate::job_config::JobCatalog>) -> bool {
        let installed = self.run_port.install(Arc::clone(&catalog));
        let triggers: Vec<JobTrigger> = catalog.triggers().to_vec();
        installed && self.coordinator.install(triggers)
    }

    #[must_use]
    pub fn coordinator(&self) -> &Arc<JobTriggerCoordinator> {
        &self.coordinator
    }
}

fn cursor_write(cursor: &TriggerCursor) -> StoredJobTriggerCursorWrite {
    StoredJobTriggerCursorWrite {
        declaration_digest: cursor.declaration_digest.clone(),
        cursor_ts: cursor.after_ts,
        cursor_session: cursor
            .after_session
            .map(|session| session.0.to_string())
            .unwrap_or_default(),
        cursor_seq: cursor.after_seq,
    }
}

fn marker_ancestry(marker: &JobMarker) -> Vec<String> {
    let mut ancestry = vec![marker.run_id.clone()];
    if let Some(trigger_ref) = marker.trigger_ref.as_ref() {
        ancestry.extend(trigger_ref.ancestry.iter().cloned());
    }
    ancestry
}

fn channel_ancestry(payload: &Value) -> Vec<String> {
    [
        "/run_id",
        "/job/run",
        "/kian/run_id",
        "/kian/job/run",
        "/raw/job/run",
        "/spill/raw/job/run",
    ]
    .into_iter()
    .find_map(|path| payload.pointer(path).and_then(Value::as_str))
    .map(|run| vec![run.to_string()])
    .unwrap_or_default()
}

/// A deployment with no worker catalogue: every placement refuses with
/// `no_capable_worker` — never a guessed worker, never a silent local
/// fallback (JOB-MODEL §9.2).
pub struct EmptyDirectory;

impl WorkerDirectoryPort for EmptyDirectory {
    fn known_ids(&self) -> BoxFuture<'static, Result<Vec<String>, WorkerDirectoryError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn members(&self) -> BoxFuture<'static, Result<Vec<MemberView>, WorkerDirectoryError>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn member(
        &self,
        _id: &str,
    ) -> BoxFuture<'static, Result<Option<MemberView>, WorkerDirectoryError>> {
        Box::pin(async { Ok(None) })
    }
}

/// The stream a run gets when the conductor is not mounted in this process
/// (a bundle without job deps, or a test server).
///
/// It records the honest failure and then settles the run: a run whose steps
/// were never dispatched must not look like a run that succeeded, and it must
/// not fall back onto a plain agent loop over the marker payload either.
pub fn unmounted_run(
    ctx: DrainCtx,
    plan_digest: Option<String>,
) -> BoxStream<'static, LoopOutcome> {
    futures::stream::once(async move {
        let payload = kian_superagent::job::status::run_verdict_payload(
            None,
            kian_superagent::job::outcome::RunOutcome::Failed,
            plan_digest.as_deref().unwrap_or(""),
            &[],
            None,
            Some("effect_unknown"),
        );
        if let Err(error) = ctx.append(EventKind::EvidenceVerdict, payload).await {
            tracing::warn!(
                session = %ctx.session().0,
                %error,
                "job run: cannot record the unmounted verdict"
            );
        }
        LoopOutcome::SoftFailed {
            reason: "job runs are not mounted in this process".to_string(),
        }
    })
    .boxed()
}

/// The delivery port over the one mounted channel registry (§13.1): the
/// conductor names the channel the plan froze; an unmounted name is an
/// honest `Unavailable`.
#[must_use]
pub fn deliver_port(channels: &kian_superagent::ChannelRegistry) -> Arc<dyn DeliverPort> {
    Arc::new(channels.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use kian_core::events::SCHEMA_VERSION;
    use kian_core::model::Epoch;
    use kian_superagent::AdmitReceipt;
    use kian_superagent::WorkerStreamsError;

    #[derive(Default)]
    struct CancelShared {
        stream: Vec<Event>,
        terminal_refusal: bool,
        deduplicated: bool,
        log: Mutex<Vec<String>>,
        admitted: Mutex<Option<(Value, Option<String>)>>,
    }

    struct CancelInbox(Arc<CancelShared>);

    impl JobInboxWriter for CancelInbox {
        fn admit(
            &self,
            session: SessionId,
            payload: Value,
            idempotency_key: Option<String>,
        ) -> BoxFuture<'static, Result<kian_superagent::job::inbox::AdmitReceipt, JobInboxWriteError>>
        {
            let shared = Arc::clone(&self.0);
            Box::pin(async move {
                if shared.terminal_refusal {
                    return Err(JobInboxWriteError::SessionTerminal { session });
                }
                shared
                    .log
                    .lock()
                    .map_err(|error| JobInboxWriteError::Write(error.to_string()))?
                    .push("admit".to_string());
                *shared
                    .admitted
                    .lock()
                    .map_err(|error| JobInboxWriteError::Write(error.to_string()))? =
                    Some((payload, idempotency_key));
                Ok(kian_superagent::job::inbox::AdmitReceipt {
                    deduplicated: shared.deduplicated,
                })
            })
        }
    }

    impl InboxWriter for CancelInbox {
        fn admit(
            &self,
            _session: SessionId,
            _payload: Value,
            _idempotency_key: Option<String>,
        ) -> BoxFuture<'static, Result<AdmitReceipt, kian_superagent::InboxWriteError>> {
            Box::pin(async {
                Err(kian_superagent::InboxWriteError::Write(
                    "not used by the child-cancel port".to_string(),
                ))
            })
        }

        fn wake(&self, _session: SessionId) -> kian_orchestrator::WakeOutcome {
            self.0.log.lock().expect("the log").push("wake".to_string());
            kian_orchestrator::WakeOutcome::Folded
        }
    }

    struct CancelStreams {
        stream: Vec<Event>,
        unreadable: AtomicBool,
    }

    impl WorkerStreamsPort for CancelStreams {
        fn read_stream(
            &self,
            _session: SessionId,
        ) -> BoxFuture<'static, Result<Vec<Event>, WorkerStreamsError>> {
            let unreadable = self.unreadable.load(Ordering::Acquire);
            let stream = self.stream.clone();
            Box::pin(async move {
                if unreadable {
                    Err(WorkerStreamsError("unreadable child".to_string()))
                } else {
                    Ok(stream)
                }
            })
        }
    }

    fn event(session: SessionId, seq: u64, kind: EventKind) -> Event {
        Event {
            seq,
            session,
            epoch: Epoch(7),
            ts: seq,
            kind,
            bytes: Value::Object(Default::default()),
            version: SCHEMA_VERSION,
        }
    }

    fn request(child: SessionId) -> ChildCancelRequest {
        ChildCancelRequest {
            run: "digest@manual:T1".to_string(),
            step: "fetch".to_string(),
            attempt: 1,
            child,
            target_epoch: None,
            requested_by: "job:digest@manual:T1:fetch:1".to_string(),
            requested_at_ms: 9,
            reason: "timeout".to_string(),
        }
    }

    #[tokio::test]
    async fn child_cancel_adapter_admits_then_wakes_with_the_derived_epoch_key() {
        let child = SessionId::new();
        let shared = Arc::new(CancelShared {
            stream: vec![event(child, 1, EventKind::InputAdmitted)],
            ..CancelShared::default()
        });
        let inbox = Arc::new(CancelInbox(Arc::clone(&shared)));
        let port = JobChildCancelPort::new(
            Arc::clone(&inbox) as Arc<dyn JobInboxWriter>,
            Arc::clone(&inbox) as Arc<dyn InboxWriter>,
            Arc::new(CancelStreams {
                stream: shared.stream.clone(),
                unreadable: AtomicBool::new(false),
            }),
        );
        assert_eq!(
            port.cancel(request(child)).await,
            Ok(ChildCancelOutcome::Accepted)
        );
        let (payload, key) = shared.admitted.lock().expect("admitted").clone().unwrap();
        assert_eq!(payload["kian"]["terminal"], true);
        assert_eq!(payload["kian"]["cause"], "job_child_cancel");
        assert_eq!(
            key,
            Some("kian:job:child-cancel:digest@manual:T1:fetch:1:7".to_string())
        );
        assert_eq!(
            shared.log.lock().expect("the log").as_slice(),
            ["admit", "wake"]
        );
    }

    #[tokio::test]
    async fn child_cancel_adapter_settles_terminal_and_no_child_without_a_row() {
        let child = SessionId::new();
        let shared = Arc::new(CancelShared {
            stream: vec![
                event(child, 1, EventKind::InputAdmitted),
                event(
                    child,
                    2,
                    EventKind::SessionEnded {
                        reason: kian_core::events::EndReason::Cancelled,
                    },
                ),
            ],
            terminal_refusal: true,
            ..CancelShared::default()
        });
        let inbox = Arc::new(CancelInbox(Arc::clone(&shared)));
        let port = JobChildCancelPort::new(
            Arc::clone(&inbox) as Arc<dyn JobInboxWriter>,
            Arc::clone(&inbox) as Arc<dyn InboxWriter>,
            Arc::new(CancelStreams {
                stream: shared.stream.clone(),
                unreadable: AtomicBool::new(false),
            }),
        );
        assert_eq!(
            port.cancel(request(child)).await,
            Ok(ChildCancelOutcome::AlreadyTerminal)
        );
        assert!(shared.log.lock().expect("the log").is_empty());

        let empty = Arc::new(CancelShared {
            stream: vec![event(child, 1, EventKind::SessionCreated)],
            ..CancelShared::default()
        });
        let inbox = Arc::new(CancelInbox(Arc::clone(&empty)));
        let port = JobChildCancelPort::new(
            Arc::clone(&inbox) as Arc<dyn JobInboxWriter>,
            Arc::clone(&inbox) as Arc<dyn InboxWriter>,
            Arc::new(CancelStreams {
                stream: empty.stream.clone(),
                unreadable: AtomicBool::new(false),
            }),
        );
        assert_eq!(
            port.cancel(request(child)).await,
            Ok(ChildCancelOutcome::SatisfiedNoChild)
        );
        assert!(empty.log.lock().expect("the log").is_empty());
    }
}
