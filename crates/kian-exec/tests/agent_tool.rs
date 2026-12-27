//! ADR-125: the worker-delegated agent **tool surface**
//! (`agent_run` / `agent_start` / `agent_list`).
//!
//! L1: the invocation-time gate reads the durable declaration (live vs
//! cached vs static pin), refuses an undeclared adapter *before* a queue
//! row exists, and refuses a `timeout_ms` above the sync wait bound.
//! L2: a real registered worker (real TCP, real endpoint, a real child
//! process for the adapter binary) answers both the sync tool and the
//! async start tool, and the async answer is delivered through the
//! completion sink.
//!
//! The adapter binary is a shell script the test owns: no model, no
//! network, no credentials.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use futures::future::BoxFuture;
use kian_core::agent::AgentDeclaration;
use kian_core::model::SessionId;
use kian_core::seams::{ToolCall, ToolProvider};
use kian_exec::async_jobs::AsyncJobStatus;
use kian_exec::{
    AsyncJob, AsyncJobs, AsyncResultSink, DefaultRoute, ExecStore, LeaveReason, MembershipConfig,
    RegisteredWorker, RegistrationConfig, RegistrationListener, RegistrationSink, RemoteAgentTool,
    RemoteExecBackend, RemoteExecConfig, RouteTransport, WorkerDirectory, WorkerToken,
};
use tokio::sync::watch;
use uuid::Uuid;

const TOKEN: &str = "t0ken-not-a-secret";

fn temp_db() -> PathBuf {
    std::env::temp_dir().join(format!("kian-agent-tool-{}.sqlite", Uuid::new_v4()))
}

fn no_proxy() {
    static ONCE: OnceLock<()> = OnceLock::new();
    ONCE.get_or_init(|| unsafe {
        std::env::set_var("NO_PROXY", "127.0.0.1,localhost");
        std::env::set_var("no_proxy", "127.0.0.1,localhost");
    });
}

fn queue_config(timeout_ms: u64) -> RemoteExecConfig {
    RemoteExecConfig {
        queue_timeout: Duration::from_millis(timeout_ms),
        poll_interval: Duration::from_millis(40),
        max_redrives: 1,
        redrive_grace: Duration::ZERO,
    }
}

fn call(id: &str, name: &str, arguments: serde_json::Value) -> ToolCall {
    ToolCall {
        id: id.into(),
        name: name.into(),
        arguments,
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn declaration() -> AgentDeclaration {
    AgentDeclaration {
        name: "hermes".into(),
        version: "0.23.6".into(),
    }
}

/// A backend over one sqlite file with workers membership mounted (no
/// route yet). Enough for the L1 gate: the declaration is read from the
/// registry projection, never from a connection.
async fn l1_backend(db: &Path, timeout_ms: u64) -> Arc<RemoteExecBackend> {
    Arc::new(
        RemoteExecBackend::with_membership(
            ExecStore::open(db).await.unwrap(),
            Vec::new(),
            DefaultRoute::Dynamic,
            queue_config(timeout_ms),
            "kian-test",
            Duration::from_secs(30),
            kian_core::secrets::SecretRedactor::patterns_only(),
            Some(MembershipConfig {
                directory: WorkerDirectory::new(),
                offline_after_ms: 30_000,
            }),
        )
        .unwrap(),
    )
}

/// A static endpoint pin declares nothing (ADR-032 D4): `agent_list` says
/// so, and both running tools refuse before anything is queued.
#[tokio::test]
async fn static_pin_declares_nothing_and_refuses_before_a_row() {
    let db = temp_db();
    let backend = l1_backend(&db, 20_000).await;
    let tool = RemoteAgentTool::static_pin(Arc::clone(&backend), "pinned-box");

    let listed = tool
        .invoke(call("call-list", "agent_list", serde_json::json!({})))
        .await
        .unwrap();
    assert!(!listed.is_error);
    assert_eq!(
        listed.output["endpoint_id"],
        serde_json::json!("pinned-box")
    );
    assert_eq!(listed.output["source"], serde_json::json!("static_pin"));
    assert_eq!(listed.output["agents"], serde_json::json!([]));

    let refused = tool
        .invoke(call(
            "call-pinned-run",
            "agent_run",
            serde_json::json!({"agent": "hermes", "prompt": "hi"}),
        ))
        .await
        .unwrap();
    assert!(refused.is_error, "a refusal is an honest error output");
    assert_eq!(refused.output["rejected"], serde_json::json!(true));
    let text = refused.output["error"].as_str().expect("error text");
    assert!(text.contains("static endpoint pin"), "was: {text}");
    assert!(
        backend
            .store()
            .get(kian_exec::tool::command_id_for_tool_call("call-pinned-run"))
            .await
            .unwrap()
            .is_none(),
        "a refused call must not leave a queue row"
    );

    backend.shutdown().await;
    let _ = std::fs::remove_file(&db);
}

/// The freshness labels: a live worker reads `live`, a cached offline
/// row and an endpoint this database never saw read
/// `cached_declaration` (never a guess).
#[tokio::test]
async fn agent_list_reports_live_then_cached_declarations() {
    let db = temp_db();
    let backend = l1_backend(&db, 20_000).await;
    backend
        .store()
        .upsert_endpoint_with_declaration(
            "builder-1",
            "127.0.0.1:50001",
            now_ms(),
            "online",
            Some("linux builder"),
            4,
            &[],
            &[
                declaration(),
                AgentDeclaration {
                    name: "codex".into(),
                    version: "codex-cli 0.166.0".into(),
                },
            ],
        )
        .await
        .unwrap();

    let live = RemoteAgentTool::new(Arc::clone(&backend), "builder-1")
        .invoke(call("call-live", "agent_list", serde_json::json!({})))
        .await
        .unwrap();
    assert_eq!(live.output["source"], serde_json::json!("live"));
    let agents = live.output["agents"].as_array().expect("agents array");
    assert_eq!(agents.len(), 2);
    assert_eq!(agents[0]["name"], serde_json::json!("hermes"));
    assert_eq!(agents[1]["name"], serde_json::json!("codex"));

    backend
        .store()
        .upsert_endpoint_with_declaration(
            "builder-1",
            "127.0.0.1:50001",
            now_ms(),
            "offline",
            Some("linux builder"),
            4,
            &[],
            &[declaration()],
        )
        .await
        .unwrap();
    let cached = RemoteAgentTool::new(Arc::clone(&backend), "builder-1")
        .invoke(call("call-cached", "agent_list", serde_json::json!({})))
        .await
        .unwrap();
    assert_eq!(
        cached.output["source"],
        serde_json::json!("cached_declaration")
    );
    assert_eq!(cached.output["agents"].as_array().map(Vec::len), Some(1));

    let unknown = RemoteAgentTool::new(Arc::clone(&backend), "ghost-box")
        .invoke(call("call-ghost", "agent_list", serde_json::json!({})))
        .await
        .unwrap();
    assert_eq!(
        unknown.output["source"],
        serde_json::json!("cached_declaration")
    );
    assert_eq!(unknown.output["agents"], serde_json::json!([]));

    backend.shutdown().await;
    let _ = std::fs::remove_file(&db);
}

/// An adapter the worker did not declare is refused at invocation time —
/// the schemas never change with a declaration, so this is the only guard
/// — and the refusal names the declaration and the hint.
#[tokio::test]
async fn undeclared_agent_refuses_before_a_row() {
    let db = temp_db();
    let backend = l1_backend(&db, 20_000).await;
    backend
        .store()
        .upsert_endpoint_with_declaration(
            "builder-1",
            "127.0.0.1:50001",
            now_ms(),
            "online",
            None,
            4,
            &[],
            &[declaration()],
        )
        .await
        .unwrap();

    let tool = RemoteAgentTool::new(Arc::clone(&backend), "builder-1");
    let refused = tool
        .invoke(call(
            "call-undeclared",
            "agent_run",
            serde_json::json!({"agent": "codex", "prompt": "ship it"}),
        ))
        .await
        .unwrap();
    assert!(refused.is_error);
    assert_eq!(refused.output["rejected"], serde_json::json!(true));
    let text = refused.output["error"].as_str().expect("error text");
    assert!(text.contains("did not declare agent"), "was: {text}");
    assert!(text.contains("codex"), "names the adapter: {text}");
    assert_eq!(
        refused.output["declared"][0]["name"],
        serde_json::json!("hermes")
    );
    let hint = refused.output["hint"].as_str().expect("hint");
    assert!(hint.contains("agent_list"), "was: {hint}");
    assert!(
        backend
            .store()
            .get(kian_exec::tool::command_id_for_tool_call("call-undeclared"))
            .await
            .unwrap()
            .is_none(),
        "a refused call must not leave a queue row"
    );

    backend.shutdown().await;
    let _ = std::fs::remove_file(&db);
}

/// A `timeout_ms` above the caller's own wait bound is refused before
/// anything is enqueued, and the error names both bounds (ADR-030's phase
/// discipline, applied to agent runs by ADR-125 D4).
#[tokio::test]
async fn agent_run_refuses_timeout_above_the_wait_bound() {
    let db = temp_db();
    let backend = l1_backend(&db, 500).await;
    backend
        .store()
        .upsert_endpoint_with_declaration(
            "builder-1",
            "127.0.0.1:50001",
            now_ms(),
            "online",
            None,
            4,
            &[],
            &[declaration()],
        )
        .await
        .unwrap();

    let tool = RemoteAgentTool::new(Arc::clone(&backend), "builder-1");
    let refused = tool
        .invoke(call(
            "call-oversized-agent",
            "agent_run",
            serde_json::json!({"agent": "hermes", "prompt": "long one", "timeout_ms": 60_000}),
        ))
        .await
        .unwrap();
    assert!(refused.is_error);
    assert_eq!(refused.output["rejected"], serde_json::json!(true));
    assert_eq!(refused.output["wait_bound_ms"], serde_json::json!(500));
    let text = refused.output["error"].as_str().expect("error text");
    assert!(text.contains("60000"), "names the requested bound: {text}");
    assert!(text.contains("500"), "names the enforced bound: {text}");
    let hint = refused.output["hint"].as_str().expect("hint");
    assert!(
        hint.contains("agent_start"),
        "points at the async arm: {hint}"
    );
    assert!(
        backend
            .store()
            .get(kian_exec::tool::command_id_for_tool_call(
                "call-oversized-agent"
            ))
            .await
            .unwrap()
            .is_none()
    );

    backend.shutdown().await;
    let _ = std::fs::remove_file(&db);
}

/// A real registered worker over real TCP: probe a fake adapter, declare
/// it, cache the declaration, and answer through the tool.
struct Rig {
    backend: Arc<RemoteExecBackend>,
    jobs: Arc<AsyncJobs>,
    sink: Arc<RecordingSink>,
    shutdown: watch::Sender<bool>,
    conn: tokio::task::JoinHandle<()>,
    dir: PathBuf,
}

impl Rig {
    async fn shutdown(self) {
        self.shutdown.send_replace(true);
        let _ = tokio::time::timeout(Duration::from_secs(5), self.conn).await;
        self.backend.shutdown().await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[derive(Default)]
struct RecordingSink {
    delivered: Mutex<Vec<AsyncJob>>,
}

impl AsyncResultSink for RecordingSink {
    fn deliver(&self, job: AsyncJob) -> BoxFuture<'static, Result<(), String>> {
        self.delivered.lock().unwrap().push(job);
        Box::pin(async { Ok(()) })
    }
}

fn session_for_call() -> kian_exec::SessionForCall {
    Arc::new(|_call_id: &str| {
        Box::pin(async {
            Some(SessionId(Uuid::from_u128(
                0xa51c_0000_0000_0000_0000_0000_0000_0002,
            )))
        }) as BoxFuture<'static, Option<SessionId>>
    })
}

fn fake_adapter(dir: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let path = dir.join("fake-hermes");
    let gate = dir.join("gate");
    std::fs::write(
        &path,
        format!(
            "#!/bin/sh\ncase \"$1\" in\n  --version) printf 'fake-agent 1.2.3\\n' ;;\n  *) p=''; while [ $# -gt 1 ]; do if [ \"$1\" = '-z' ]; then p=\"$2\"; fi; shift; done; if [ \"$p\" = 'hello gated' ]; then while [ ! -f '{}' ]; do sleep 0.02; done; fi; printf 'answer:%s\\n' \"$p\" ;;\nesac\n",
            gate.display()
        ),
    )
    .expect("write fake adapter");
    let mut perms = std::fs::metadata(&path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).unwrap();
    path
}

struct DeclaringSink {
    backend: Arc<RemoteExecBackend>,
    online: Arc<AtomicUsize>,
}

impl RegistrationSink for DeclaringSink {
    fn member_online(&self, worker: RegisteredWorker) -> BoxFuture<'static, ()> {
        let backend = Arc::clone(&self.backend);
        let online = Arc::clone(&self.online);
        Box::pin(async move {
            let id = worker.id.clone();
            let generation = worker.generation;
            let description = worker.description.clone();
            let version = worker.version;
            let capabilities = worker.capabilities.clone();
            let agents = worker.agents.clone();
            backend
                .attach_route_with_declaration(
                    id,
                    RouteTransport::Registered(kian_exec::RegisteredTransport::new(worker)),
                    generation,
                    description.as_deref(),
                    version,
                    &capabilities,
                    &agents,
                )
                .await;
            online.fetch_add(1, Ordering::SeqCst);
        })
    }

    fn member_offline(
        &self,
        id: &str,
        generation: u64,
        _reason: LeaveReason,
    ) -> BoxFuture<'static, ()> {
        let backend = Arc::clone(&self.backend);
        let id = id.to_string();
        Box::pin(async move {
            backend.detach_route(&id, generation).await;
        })
    }
}

async fn spawn_rig() -> Rig {
    spawn_rig_with_policy(None).await
}

async fn spawn_rig_with_policy(policy: Option<kian_endpoint::RunPolicy>) -> Rig {
    no_proxy();

    let dir = std::env::temp_dir().join(format!("kian-agent-tool-bin-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let binary = fake_adapter(&dir);
    let settings = kian_endpoint::AgentSettings {
        bins: [("hermes".to_string(), binary.display().to_string())]
            .into_iter()
            .collect(),
        disabled: vec![
            "codex".to_string(),
            "claude".to_string(),
            "dsh".to_string(),
            "kimi".to_string(),
            "pi".to_string(),
        ],
        policy,
        ..Default::default()
    };
    let declarations = kian_endpoint::probe(&settings).await;
    assert_eq!(declarations.len(), 1, "only the hermes adapter is present");
    assert_eq!(declarations[0].name, "hermes");

    let directory = WorkerDirectory::new();
    let backend = Arc::new(
        RemoteExecBackend::with_membership(
            ExecStore::open(temp_db()).await.unwrap(),
            Vec::new(),
            DefaultRoute::Dynamic,
            queue_config(20_000),
            "kian-test",
            Duration::from_millis(20_000),
            kian_core::secrets::SecretRedactor::patterns_only(),
            Some(MembershipConfig {
                directory: Arc::clone(&directory),
                offline_after_ms: 30_000,
            }),
        )
        .unwrap(),
    );
    let online = Arc::new(AtomicUsize::new(0));
    let listener = Arc::new(RegistrationListener::new(
        RegistrationConfig::new(
            "127.0.0.1:0".parse().unwrap(),
            WorkerToken::new(TOKEN.into()),
            30_000,
        ),
        Arc::new(kian_exec::watchdog::SystemClock),
        Arc::new(DeclaringSink {
            backend: Arc::clone(&backend),
            online: Arc::clone(&online),
        }),
        Arc::clone(&directory),
    ));
    let running = Arc::clone(&listener);
    tokio::spawn(async move {
        let _ = running.run().await;
    });
    for _ in 0..200 {
        if listener.local_addr().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let addr = listener.local_addr().expect("listener bound");

    let endpoint = Arc::new(
        kian_endpoint::Endpoint::new("agent-box", Arc::new(kian_endpoint::LocalExecutor))
            .with_agents(settings),
    );
    let (shutdown, shutdown_rx) = watch::channel(false);
    let conn = tokio::spawn(kian_endpoint::connect_registered(
        endpoint,
        kian_endpoint::RegisterInfo {
            endpoint_id: "agent-box".into(),
            description: Some("agent box".into()),
            token: kian_endpoint::proto::RegisterToken::new(TOKEN.into()),
            capabilities: Vec::new(),
            agents: declarations,
        },
        addr,
        shutdown_rx,
    ));

    for _ in 0..500 {
        if online.load(Ordering::SeqCst) > 0
            && backend.route_ids().contains(&"agent-box".to_string())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(backend.route_ids().contains(&"agent-box".to_string()));

    let sink = Arc::new(RecordingSink::default());
    let jobs = AsyncJobs::new(
        Arc::clone(&backend),
        "agent-box",
        sink.clone(),
        session_for_call(),
    );
    Rig {
        backend,
        jobs,
        sink,
        shutdown,
        conn: tokio::spawn(async move {
            let _ = conn.await;
        }),
        dir,
    }
}

async fn wait_for_job(
    store: &ExecStore,
    job_id: Uuid,
    pred: impl Fn(&AsyncJob) -> bool,
) -> AsyncJob {
    for _ in 0..1_000 {
        if let Some(row) = store.get_async_job(job_id).await.unwrap()
            && pred(&row)
        {
            return row;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for job {job_id} to settle");
}

async fn wait_for_deliveries(sink: &RecordingSink, n: usize) -> Vec<AsyncJob> {
    for _ in 0..1_000 {
        let seen = sink.delivered.lock().unwrap().clone();
        if seen.len() >= n {
            return seen;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for {n} deliveries");
}

/// L2 sync: the tool routes a real `agent_command` to the worker and
/// returns the adapter's answer as tool output (not an error).
#[tokio::test]
async fn agent_run_returns_the_workers_answer() {
    let rig = spawn_rig().await;
    let tool = RemoteAgentTool::new(Arc::clone(&rig.backend), "agent-box");

    let listed = tool
        .invoke(call("call-list", "agent_list", serde_json::json!({})))
        .await
        .unwrap();
    assert_eq!(listed.output["source"], serde_json::json!("live"));

    let answer = tool
        .invoke(call(
            "call-sync",
            "agent_run",
            serde_json::json!({"agent": "hermes", "prompt": "hello tool", "timeout_ms": 10_000}),
        ))
        .await
        .unwrap();
    assert!(!answer.is_error, "was: {answer:?}");
    assert_eq!(
        answer.output["text"],
        serde_json::json!("answer:hello tool")
    );
    assert_eq!(answer.output["exit_code"], serde_json::json!(0));
    assert_eq!(answer.output["timed_out"], serde_json::json!(false));
    assert_eq!(answer.output["text_truncated"], serde_json::json!(false));

    rig.shutdown().await;
}

/// L2: a policy refusal crosses the wire as a settled result, so the
/// tool reports the worker's reason as a typed error instead of a
/// failed adapter run.
#[tokio::test]
async fn agent_run_surfaces_the_workers_policy_refusal() {
    let rig = spawn_rig_with_policy(Some(kian_endpoint::RunPolicy {
        allow: vec![kian_core::agent::AgentKind::Claude],
        ..Default::default()
    }))
    .await;
    let tool = RemoteAgentTool::new(Arc::clone(&rig.backend), "agent-box");

    let refused = tool
        .invoke(call(
            "call-refused",
            "agent_run",
            serde_json::json!({"agent": "hermes", "prompt": "hello policy", "timeout_ms": 10_000}),
        ))
        .await
        .unwrap();

    assert!(refused.is_error, "was: {refused:?}");
    assert_eq!(
        refused.output["refused"]["code"],
        serde_json::json!("agent_not_allowed")
    );
    assert_eq!(refused.output["text"], serde_json::json!(""));
    assert_eq!(refused.output["timed_out"], serde_json::json!(false));
    assert!(
        refused.output["hint"]
            .as_str()
            .is_some_and(|hint| hint.contains("agents.policy")),
        "was: {refused:?}"
    );

    rig.shutdown().await;
}

/// L1: `agent_status` is typed for ids it cannot find and for rows that
/// are not agent runs (the job table is shared with exec and fs).
#[tokio::test]
async fn agent_status_refuses_unknown_and_non_agent_jobs() {
    let db = temp_db();
    let backend = l1_backend(&db, 20_000).await;
    let tool = RemoteAgentTool::new(Arc::clone(&backend), "builder-1");

    let unknown = tool
        .invoke(call(
            "call-missing",
            "agent_status",
            serde_json::json!({"job_id": Uuid::new_v4().to_string()}),
        ))
        .await
        .expect_err("unknown job");
    assert!(unknown.to_string().contains("unknown async job"));

    let exec_job = Uuid::new_v4();
    backend
        .store()
        .insert_async_job(
            exec_job,
            kian_core::model::SessionId(Uuid::new_v4()),
            "builder-1",
            kian_core::seams::ExecCommand {
                argv: vec!["true".into()],
                env: Default::default(),
                cwd: None,
                timeout_ms: None,
            },
            None,
        )
        .await
        .unwrap();
    let not_agent = tool
        .invoke(call(
            "call-exec",
            "agent_status",
            serde_json::json!({"job_id": exec_job.to_string()}),
        ))
        .await
        .expect_err("exec job");
    assert!(not_agent.to_string().contains("not an agent run"));

    backend.shutdown().await;
    let _ = std::fs::remove_file(&db);
}

/// L2 async: `agent_start` admits a durable job row and returns at once;
/// the adapter's answer settles the row and is delivered once through the
/// completion sink.
#[tokio::test]
async fn agent_start_settles_and_delivers_the_answer() {
    let rig = spawn_rig().await;
    let tool = RemoteAgentTool::new(Arc::clone(&rig.backend), "agent-box")
        .with_jobs(Arc::clone(&rig.jobs));
    // The adapter holds its answer until this file exists, so the progress
    // observation below happens strictly while the row is still inflight.
    let gate = rig.dir.join("gate");

    let started = tool
        .invoke(call(
            "call-async",
            "agent_start",
            serde_json::json!({"agent": "hermes", "prompt": "hello gated"}),
        ))
        .await
        .unwrap();
    assert!(!started.is_error, "was: {started:?}");
    assert_eq!(started.output["status"], serde_json::json!("started"));
    let job_id = Uuid::parse_str(started.output["job_id"].as_str().unwrap()).unwrap();
    assert_eq!(
        job_id,
        kian_exec::tool::command_id_for_tool_call("call-async")
    );

    // v5: a frame is stored only while the row is live, and a frame that
    // races the settle may be lost (ADR-128 T2) — so observe the start
    // frame while the gated adapter keeps the run inflight.
    let progress = wait_for_progress(rig.backend.store(), job_id).await;
    assert_eq!(progress["phase"], serde_json::json!("start"));
    let inflight = rig
        .backend
        .store()
        .get_async_job(job_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(inflight.status, AsyncJobStatus::Inflight);

    // agent_status reads that same row back without a wire round trip.
    let status = tool
        .invoke(call(
            "call-status",
            "agent_status",
            serde_json::json!({"job_id": job_id.to_string()}),
        ))
        .await
        .unwrap();
    assert!(!status.is_error, "was: {status:?}");
    assert_eq!(status.output["status"], serde_json::json!("inflight"));
    assert_eq!(
        status.output["progress"]["phase"],
        serde_json::json!("start")
    );

    let release_gate = gate.clone();
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(150)).await;
        std::fs::write(&release_gate, b"go").expect("release the adapter");
    });
    let waited = tokio::time::timeout(
        Duration::from_secs(5),
        tool.invoke(call(
            "call-status-wait",
            "agent_status",
            serde_json::json!({"job_id": job_id.to_string(), "wait_ms": 5000}),
        )),
    )
    .await
    .expect("agent_status wait_ms must return before its bound")
    .unwrap();
    release.await.expect("gate release task");
    assert!(!waited.is_error, "was: {waited:?}");
    assert_eq!(waited.output["status"], serde_json::json!("done"));

    let row = wait_for_job(rig.backend.store(), job_id, |r| r.status.is_terminal()).await;
    assert_eq!(row.status, AsyncJobStatus::Done);
    assert_eq!(
        row.result.as_ref().unwrap()["text"],
        serde_json::json!("answer:hello gated")
    );
    assert_eq!(
        row.result.as_ref().unwrap()["exit_code"],
        serde_json::json!(0)
    );

    let delivered = wait_for_deliveries(&rig.sink, 1).await;
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0].job_id, job_id);

    rig.shutdown().await;
}

async fn wait_for_progress(store: &kian_exec::ExecStore, job_id: Uuid) -> serde_json::Value {
    for _ in 0..200 {
        let row = store.get_async_job(job_id).await.unwrap().unwrap();
        if let Some(progress) = row.progress {
            return progress;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("timed out waiting for a progress frame on {job_id}");
}
