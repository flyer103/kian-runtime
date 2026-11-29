use kian_cli::config::ServeConfig;
use kian_cli::job_runtime::{StoreRunLookupPort, run_port_for_ctx};
use kian_cli::server::Server;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use kian_core::events::{EndReason, Event, EventKind, SCHEMA_VERSION};
use kian_core::model::{InputRow, SessionId};
use kian_core::seams::{ChannelError, LoopDriver, LoopOutcome, SendReceipt};
use kian_orchestrator::{DrainCtx, Engine, EngineConfig, SystemClock, WakeOutcome};
use kian_store::{AppendGuard, EventStore};
use kian_superagent::directory::{MemberView, WorkerDirectoryError, WorkerDirectoryPort};
use kian_superagent::job::alert::AlertSpec;
use kian_superagent::job::conduct::{AlertPort, Clock, DeliverPort, JobDeps, JobLoopDriver};
use kian_superagent::job::dependency::RunLookupPort;
use kian_superagent::job::plan;
use kian_superagent::job::status;
use kian_superagent::worker::WorkerStreamsError;
use kian_superagent::{
    AdmitReceipt, InboxWriteError, InboxWriter, ResidentBinding, WorkerSpawner, worker_template,
};
use serde_json::json;

fn config(root: &std::path::Path) -> ServeConfig {
    let sqlite = root.join("events.sqlite");
    let yaml = format!(
        r#"
listen: "127.0.0.1:0"
storage:
  sqlite: "{}"
agent:
  id: default
  model_slots:
    main: {{provider: mock, model: mock-model}}
  tools: []
providers:
  mock:
    base_url: "http://127.0.0.1:1"
    api_key_env: KIAN_JOB_DRIVER_KEY
recovery:
  budget:
    tokens: 16
    wall_clock_ms: 300000
    retry_cost_tokens: 1
  rules:
    - class: unknown
      action: fail
plugins: ["openai-compat", "local-tools", "superagent"]
agents:
  worker:
    id: worker
    version: 1
    model_slots:
      main: {{provider: mock, model: mock-model}}
    tools: []
superagent:
  worker:
    agent: worker
  jobs:
    jobs:
      - id: digest
        plan:
          - id: gather
            prompt: gather
            output_schema:
              type: object
              properties:
                summary: {{type: string}}
"#,
        sqlite.display()
    );
    ServeConfig::parse(&yaml).expect("job-only config parses")
}

#[tokio::test]
async fn a_job_only_server_assembles_without_a_router_resident() {
    unsafe { std::env::set_var("KIAN_JOB_DRIVER_KEY", "test-key") };
    let root = std::env::temp_dir().join(format!("kian-job-driver-e2e-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&root).expect("temp dir");
    let server = Server::from_config(config(&root))
        .await
        .expect("job-only server assembles");
    assert!(
        !server.startup_order().contains(&"router_bootstrapped"),
        "a Router-free deployment never bootstraps a Router"
    );
    assert!(server.superagent_runtime().is_none());
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn the_store_adapter_reads_exact_run_identity_and_verdicts_without_the_run_index() {
    let root = std::env::temp_dir().join(format!("kian-job-run-lookup-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&root).expect("temp dir");
    let job = "upstream";
    let slot = "manual:UP";
    let run = plan::run_id(job, slot);
    let session = plan::run_session(job, slot);
    let plan: plan::JobPlan = serde_json::from_value(json!({
        "id": job,
        "steps": [{
            "id": "main",
            "prompt": "upstream",
            "verify": [{"check": "final_message_present"}]
        }]
    }))
    .expect("upstream plan");
    let digest = plan.digest();
    let store = EventStore::open(root.join("events.sqlite"))
        .await
        .expect("open real store");

    append_event(&store, session, EventKind::SessionCreated, json!({})).await;
    append_event(
        &store,
        session,
        EventKind::InputAdmitted,
        json!({
            "content": "run upstream",
            "job": status::marker_payload(job, slot, "manual", &plan)
        }),
    )
    .await;
    let step_gate = kian_loop::evidence::GateVerdict {
        passed: true,
        checks: Vec::new(),
        attempt: 0,
    };
    append_event(
        &store,
        session,
        EventKind::EvidenceVerdict,
        status::step_verdict_payload(
            &run,
            "main",
            &step_gate,
            kian_superagent::job::outcome::AttemptOutcome::Succeeded,
        ),
    )
    .await;
    append_event(
        &store,
        session,
        EventKind::EvidenceVerdict,
        status::run_verdict_payload(
            Some(&run),
            kian_superagent::job::outcome::RunOutcome::Succeeded,
            &digest,
            &[(
                "main".to_string(),
                kian_superagent::job::outcome::AttemptOutcome::Succeeded,
            )],
            None,
            None,
        ),
    )
    .await;

    let snapshot = StoreRunLookupPort::new(store.clone())
        .lookup(job.to_string(), slot.to_string())
        .await
        .expect("lookup succeeds")
        .expect("run exists");
    assert_eq!(snapshot.session, session);
    assert_eq!(snapshot.marker.run_id, run);
    assert_eq!(snapshot.marker.plan_digest, digest);
    assert_eq!(
        snapshot.run_verdict.expect("run verdict").outcome,
        kian_superagent::job::outcome::RunOutcome::Succeeded
    );
    assert_eq!(snapshot.step_verdicts.len(), 1);
    assert_eq!(snapshot.step_verdicts[0].step, "main");

    store.close().await;
    let _ = std::fs::remove_dir_all(root);
}

struct OneResumableFailure {
    turns: AtomicUsize,
}

impl LoopDriver for OneResumableFailure {
    type Ctx = DrainCtx;

    fn drive(&self, ctx: Self::Ctx) -> BoxStream<'static, LoopOutcome> {
        self.turns.fetch_add(1, Ordering::SeqCst);
        futures::stream::once(async move {
            ctx.append(
                EventKind::ThreadStarted,
                json!({
                    "job": {
                        "run": "digest@manual:T1",
                        "step": "gather",
                        "attempt": 1
                    }
                }),
            )
            .await
            .expect("thread marker");
            LoopOutcome::SoftFailed {
                reason: "needs an operator".to_string(),
            }
        })
        .boxed()
    }
}

async fn wait_until<F, Fut>(mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if check().await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "condition did not become true"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

async fn append_event(
    store: &EventStore,
    session: SessionId,
    kind: EventKind,
    bytes: serde_json::Value,
) {
    let head = store.head(session).await.expect("stream head");
    let event = Event {
        seq: head.next_seq,
        session,
        epoch: head.epoch,
        ts: EngineJobClock.now_ms(),
        kind,
        bytes,
        version: SCHEMA_VERSION,
    };
    store
        .append(
            session,
            event,
            AppendGuard {
                epoch: head.epoch,
                expected_seq: head.next_seq,
            },
        )
        .await
        .expect("append test event");
}

#[tokio::test]
async fn terminal_child_cancel_ends_the_job_child_cancelled_and_releases_it() {
    unsafe {
        std::env::set_var("NO_PROXY", "127.0.0.1,localhost");
        std::env::set_var("no_proxy", "127.0.0.1,localhost");
    }
    let root = std::env::temp_dir().join(format!("kian-job-child-cancel-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&root).expect("temp dir");
    let sqlite = root.join("events.sqlite");
    let store = EventStore::open(&sqlite).await.expect("store");
    let driver = Arc::new(OneResumableFailure {
        turns: AtomicUsize::new(0),
    });
    let engine = Engine::with_clock(
        store.clone(),
        Arc::clone(&driver),
        EngineConfig::default(),
        Arc::new(SystemClock),
    );
    let child = engine.create_session().await.expect("child session");
    engine
        .admit(
            child,
            json!("perform the job step"),
            Some("job-child-task".to_string()),
        )
        .await
        .expect("child task");
    wait_until(|| {
        let store = store.clone();
        async move {
            let events = store.rebuild(child).await.expect("stream");
            kian_core::state::project(&events).expect("projection")
                == kian_core::state::SessionState::Idle
                && events.iter().any(|event| {
                    matches!(
                        event.kind,
                        EventKind::SessionEnded {
                            reason: EndReason::Failed
                        }
                    )
                })
        }
    })
    .await;
    let failed = store.rebuild(child).await.expect("failed stream");
    let target_epoch = failed.last().expect("end").epoch.0;
    let intent = kian_core::control::InterruptIntent {
        reason: Some("parent cutoff".to_string()),
        requested_by: Some("job:digest@manual:T1:gather:1".to_string()),
        requested_at_ms: 1,
        target_epoch: Some(target_epoch),
        terminal: true,
        cause: Some(kian_core::control::InterruptIntent::JOB_CHILD_CANCEL.to_string()),
    };
    engine
        .admit(
            child,
            intent.envelope(),
            Some(
                kian_core::control::InterruptIntent::job_child_cancel_idempotency_key(
                    "digest@manual:T1",
                    "gather",
                    1,
                    Some(target_epoch),
                ),
            ),
        )
        .await
        .expect("terminal intent");
    wait_until(|| {
        let store = store.clone();
        async move {
            kian_core::state::project(&store.rebuild(child).await.expect("stream"))
                .expect("projection")
                == kian_core::state::SessionState::Cancelled
        }
    })
    .await;

    let events = store.rebuild(child).await.expect("cancelled stream");
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(
                event.kind,
                EventKind::SessionEnded {
                    reason: EndReason::Cancelled
                }
            ))
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == EventKind::ControlInterrupt)
            .count(),
        1
    );
    assert_eq!(
        kian_superagent::thread_liveness(&events),
        kian_superagent::ThreadLiveness::Released
    );
    assert_eq!(
        driver.turns.load(Ordering::SeqCst),
        1,
        "the terminal intent is consumed before further work"
    );
    store.close().await;
    let _ = std::fs::remove_dir_all(root);
}

#[derive(Clone)]
struct StoreStreams(EventStore);

impl kian_superagent::WorkerStreamsPort for StoreStreams {
    fn read_stream(
        &self,
        session: SessionId,
    ) -> BoxFuture<'static, Result<Vec<kian_core::events::Event>, WorkerStreamsError>> {
        let store = self.0.clone();
        Box::pin(async move {
            store
                .rebuild(session)
                .await
                .map_err(|error| WorkerStreamsError(error.to_string()))
        })
    }
}

struct NoopInbox;

impl InboxWriter for NoopInbox {
    fn admit(
        &self,
        _session: SessionId,
        _payload: serde_json::Value,
        _idempotency_key: Option<String>,
    ) -> BoxFuture<'static, Result<AdmitReceipt, InboxWriteError>> {
        Box::pin(async {
            Ok(AdmitReceipt {
                deduplicated: false,
            })
        })
    }

    fn wake(&self, _session: SessionId) -> WakeOutcome {
        WakeOutcome::Folded
    }
}

struct EmptyDirectory;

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

struct TestDeliver;

impl DeliverPort for TestDeliver {
    fn supports_delivery_idempotency(&self, _channel: &str) -> bool {
        true
    }

    fn send(
        &self,
        _channel: &str,
        _target: serde_json::Value,
        _content: serde_json::Value,
    ) -> BoxFuture<'static, Result<SendReceipt, ChannelError>> {
        Box::pin(async {
            Ok(SendReceipt {
                message_id: "real-engine-delivery".to_string(),
                ts_ms: 1,
            })
        })
    }

    fn send_keyed(
        &self,
        _channel: &str,
        _target: serde_json::Value,
        _content: serde_json::Value,
        _delivery_key: String,
    ) -> BoxFuture<'static, Result<SendReceipt, ChannelError>> {
        self.send("", serde_json::Value::Null, serde_json::Value::Null)
    }
}

struct NoAlerts;

impl AlertPort for NoAlerts {
    fn alerts_for(&self, _job_id: &str) -> Vec<AlertSpec> {
        Vec::new()
    }

    fn raise(
        &self,
        _session: SessionId,
        _payload: serde_json::Value,
        _key: String,
    ) -> BoxFuture<'static, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

struct EngineJobClock;

impl Clock for EngineJobClock {
    fn now_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or(0)
    }
}

fn parallel_delivery_plan() -> plan::JobPlan {
    serde_json::from_value(json!({
        "id": "parallel-deliver",
        "limits": {"max_parallel": 2},
        "steps": [
            {
                "id": "notify-a",
                "action": "deliver",
                "channel": "mock-im",
                "target": {"handle": "owner"},
                "content": {"text": "first"}
            },
            {
                "id": "notify-b",
                "action": "deliver",
                "channel": "mock-im",
                "target": {"handle": "owner"},
                "content": {"text": "second"}
            }
        ]
    }))
    .expect("a parallel delivery plan")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parallel_delivery_job_runs_through_the_real_store_and_engine() {
    let root = std::env::temp_dir().join(format!("kian-job-parallel-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&root).expect("temp dir");
    let job = "parallel-deliver";
    let slot = "manual:WAVE4C";
    let session = plan::run_session(job, slot);
    let run_plan = parallel_delivery_plan();
    let store = EventStore::open(root.join("events.sqlite"))
        .await
        .expect("open real store");
    let spawner = WorkerSpawner::new(
        ResidentBinding::new(session),
        &worker_template("mock", "mock-worker", 1),
        Arc::new(NoopInbox),
    );
    let deps = JobDeps::new(
        Arc::new(StoreStreams(store.clone())),
        Arc::new(spawner),
        Arc::new(EmptyDirectory),
        Arc::new(TestDeliver),
        Arc::new(NoAlerts),
        Arc::new(EngineJobClock),
    );
    let driver = JobLoopDriver::new(run_port_for_ctx(), Arc::new(deps));
    let engine = Engine::with_clock(
        store.clone(),
        Arc::new(driver),
        EngineConfig::default(),
        Arc::new(SystemClock),
    );
    engine
        .create_session_with(session, json!({}))
        .await
        .expect("create run session");
    let admitted_at = EngineJobClock.now_ms();
    store
        .admit(InputRow {
            id: uuid::Uuid::new_v4(),
            session,
            payload: json!({
                "content": "run the parallel deliveries",
                "job": status::marker_payload(job, slot, "manual", &run_plan)
            }),
            admitted_at,
            eligible_at: admitted_at,
            idempotency_key: Some("parallel-delivery-run".to_string()),
        })
        .await
        .expect("admit the job run");
    engine
        .startup_rebuild()
        .await
        .expect("start the real engine");

    wait_until(|| {
        let store = store.clone();
        async move {
            store.rebuild(session).await.is_ok_and(|events| {
                events
                    .iter()
                    .any(|event| matches!(event.kind, EventKind::SessionEnded { .. }))
            })
        }
    })
    .await;
    let events = store.rebuild(session).await.expect("parallel run stream");
    let intents: Vec<_> = events
        .iter()
        .filter(|event| {
            event.kind == EventKind::ToolCall
                && event
                    .bytes
                    .get("call_id")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|call| call.starts_with("job:deliver:"))
        })
        .filter_map(|event| {
            event
                .bytes
                .get("call_id")
                .and_then(serde_json::Value::as_str)
        })
        .collect();
    assert_eq!(
        intents,
        vec!["job:deliver:notify-a:1", "job:deliver:notify-b:1"],
        "deliver attempts retain declaration order: {events:#?}"
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == EventKind::ChannelDelivered)
            .count(),
        2
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event.kind == EventKind::EvidenceVerdict
                    && event
                        .bytes
                        .get("gate")
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|gate| gate.starts_with("step:"))
            })
            .count(),
        2
    );
    let run = status::run_verdict(&events).expect("run verdict");
    assert_eq!(
        run.outcome,
        kian_superagent::job::outcome::RunOutcome::Succeeded
    );

    store.close().await;
    let _ = std::fs::remove_dir_all(root);
}
