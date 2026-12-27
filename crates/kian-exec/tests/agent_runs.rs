//! ADR-125: worker-delegated local agent runs.
//!
//! Two levels:
//! - L1: the `agent` command family round-trips the durable queue (command
//!   kind, result kind, `to_agent` mapping).
//! - L2: a real worker (real TCP, real endpoint process, a real child
//!   process for the adapter binary) declares an agent, the server caches
//!   the declaration, and a dispatched `agent_command` executes the
//!   adapter and returns its answer.
//!
//! The adapter binary is a shell script the test owns: it answers
//! `--version` for the probe and the hermes argv shape for the run — no
//! real model, no network, no credentials.

use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures::future::BoxFuture;
use kian_core::agent::{AgentCommand, AgentDeclaration, AgentResult};
use kian_exec::store::{CommandKind, WorkerCommand};
use kian_exec::{
    CommandOutcome, DefaultRoute, EnqueueOutcome, ExecStore, LeaveReason, QueueStatus,
    RegisteredWorker, RegistrationConfig, RegistrationListener, RegistrationSink,
    RemoteExecBackend, RemoteExecConfig, RouteTransport, WaitPolicy, WorkerDirectory, WorkerToken,
};
use tokio::sync::watch;
use uuid::Uuid;

const TOKEN: &str = "t0ken-not-a-secret";

fn temp_db() -> PathBuf {
    std::env::temp_dir().join(format!("kian-agent-runs-{}.sqlite", Uuid::new_v4()))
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

/// A fake adapter binary answering both the probe and the hermes argv
/// shape (`-z --yolo <prompt>`): the run prints the answer on stdout.
fn fake_adapter(dir: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let path = dir.join("fake-hermes");
    std::fs::write(
        &path,
        "#!/bin/sh\ncase \"$1\" in\n  --version) printf 'fake-agent 1.2.3\\n' ;;\n  *) p=''; while [ $# -gt 1 ]; do if [ \"$1\" = '-z' ]; then p=\"$2\"; fi; shift; done; printf 'answer:%s\\n' \"$p\" ;;\nesac\n",
    )
    .expect("write fake adapter");
    let mut perms = std::fs::metadata(&path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).unwrap();
    path
}

fn agent_command(prompt: &str) -> AgentCommand {
    AgentCommand {
        agent: "hermes".into(),
        prompt: prompt.into(),
        cwd: None,
        timeout_ms: Some(10_000),
        session_id: None,
        priority: 0,
    }
}

/// L1: the agent family survives the queue exactly like exec/fs — kind,
/// command json, result json, and the typed `to_agent` projection.
#[tokio::test]
async fn agent_rows_round_trip_the_queue() {
    let db = temp_db();
    let store = ExecStore::open(&db).await.unwrap();
    let id = Uuid::new_v4();
    let command = WorkerCommand::Agent(agent_command("fix the failing test"));

    assert!(matches!(
        store
            .enqueue(id, "builder-1", command.clone(), None)
            .await
            .unwrap(),
        EnqueueOutcome::Inserted
    ));
    let row = store.get(id).await.unwrap().expect("row");
    assert_eq!(row.status, QueueStatus::Pending);
    assert_eq!(row.command.kind(), CommandKind::Agent);
    assert_eq!(row.command.kind().as_str(), "agent");
    match &row.command {
        WorkerCommand::Agent(cmd) => {
            assert_eq!(cmd.agent, "hermes");
            assert_eq!(cmd.prompt, "fix the failing test");
            assert_eq!(cmd.timeout_ms, Some(10_000));
        }
        other => panic!("expected an agent command, got {other:?}"),
    }

    let result = AgentResult {
        text: "the answer".into(),
        exit_code: Some(0),
        timed_out: false,
        stderr_tail: None,
        text_truncated: false,
        session_id: None,
        usage: None,
        partial: false,
        cancelled: false,
        refused: None,
    };
    store
        .mark_done(
            id,
            &CommandOutcome::Agent {
                result: result.clone(),
            },
        )
        .await
        .unwrap();
    let done = store.get(id).await.unwrap().expect("row");
    assert_eq!(done.status, QueueStatus::Done);
    assert_eq!(done.outcome.unwrap().to_agent().unwrap(), result);
    store.close().await;
    let _ = std::fs::remove_file(&db);
}

/// L1: agent rows claim in priority order, and exec/fs rows stay at the
/// historical FIFO (priority 0) so the knob cannot reorder them silently.
#[tokio::test]
async fn agent_priority_orders_the_claim_queue() {
    let db = temp_db();
    let store = ExecStore::open(&db).await.unwrap();
    let session = kian_core::model::SessionId(Uuid::new_v4());

    let mut low = agent_command("low");
    low.priority = -5;
    let mut high = agent_command("high");
    high.priority = 9;
    let mid = agent_command("mid");

    for (prompt, cmd) in [("low", low), ("high", high), ("mid", mid)] {
        store
            .enqueue(
                Uuid::new_v4(),
                "builder-1",
                WorkerCommand::Agent(cmd),
                Some(prompt),
            )
            .await
            .unwrap();
    }
    store
        .enqueue(
            Uuid::new_v4(),
            "builder-1",
            WorkerCommand::Exec(kian_core::seams::ExecCommand {
                argv: vec!["true".into()],
                env: Default::default(),
                cwd: None,
                timeout_ms: None,
            }),
            Some("exec"),
        )
        .await
        .unwrap();

    let rows = store.drivable("builder-1").await.unwrap();
    let order: Vec<i32> = rows.iter().map(|row| row.priority).collect();
    assert_eq!(order, vec![9, 0, 0, -5]);
    let _ = session;

    store.close().await;
    let _ = std::fs::remove_file(&db);
}

/// L3 (ignored): the same adapter path against the real CLIs installed on
/// this machine. Not part of the default suite — it needs installed and
/// logged-in CLIs, network access and (for some adapters) credentials, so a
/// green CI run is not evidence of this row.
#[tokio::test]
#[ignore = "requires installed and logged-in agent CLIs"]
async fn live_adapters_answer_on_this_machine() {
    let settings = kian_endpoint::AgentSettings::default();
    let declarations = kian_endpoint::probe(&settings).await;
    println!("declared adapters: {declarations:?}");
    assert!(
        !declarations.is_empty(),
        "no adapter probed successfully on this machine"
    );

    let cwd = std::env::temp_dir();
    let mut answered = 0usize;
    let mut with_session = 0usize;
    let mut with_usage = 0usize;
    let mut resumed = 0usize;
    for declaration in &declarations {
        let kind = kian_core::agent::AgentKind::parse(&declaration.name).expect("closed set");
        let command = AgentCommand {
            agent: declaration.name.clone(),
            prompt: "Reply with exactly: OK".into(),
            cwd: Some(cwd.display().to_string()),
            timeout_ms: Some(180_000),
            session_id: None,
            priority: 0,
        };
        match kian_endpoint::run_agent(kind, &command, &settings).await {
            Ok(result) => {
                println!(
                    "{}: exit={:?} timed_out={} partial={} session={:?} usage={:?} stderr_tail={:?} text={:?}",
                    declaration.name,
                    result.exit_code,
                    result.timed_out,
                    result.partial,
                    result.session_id.as_deref().unwrap_or(""),
                    result.usage,
                    result.stderr_tail.as_deref().unwrap_or(""),
                    result.text.chars().take(160).collect::<String>(),
                );
                if result.exit_code == Some(0) && !result.text.is_empty() {
                    answered += 1;
                }
                if result.session_id.is_some() {
                    with_session += 1;
                }
                if result.usage.is_some() {
                    with_usage += 1;
                }
                if let Some(session_id) = result.session_id {
                    let resume = AgentCommand {
                        agent: declaration.name.clone(),
                        prompt: "What did you just reply? Reply with exactly that word.".into(),
                        cwd: Some(cwd.display().to_string()),
                        timeout_ms: Some(180_000),
                        session_id: Some(session_id),
                        priority: 0,
                    };
                    match kian_endpoint::run_agent(kind, &resume, &settings).await {
                        Ok(result) => {
                            println!(
                                "{} resume: exit={:?} timed_out={} text={:?}",
                                declaration.name,
                                result.exit_code,
                                result.timed_out,
                                result.text.chars().take(160).collect::<String>(),
                            );
                            if result.exit_code == Some(0) && !result.text.is_empty() {
                                resumed += 1;
                            }
                        }
                        Err(error) => {
                            println!("{} resume: spawn/io error {error:?}", declaration.name)
                        }
                    }
                }
            }
            Err(error) => println!("{}: spawn/io error {error:?}", declaration.name),
        }
    }
    println!(
        "answered={answered} with_session={with_session} with_usage={with_usage} resumed={resumed}"
    );
    assert!(answered > 0, "no declared adapter produced an answer");
    assert!(
        with_session > 0,
        "no adapter exposed a resume handle (agent_status and resume would be blind)"
    );
    assert!(
        resumed > 0,
        "no adapter accepted a resume handle back (the v5 handle is unproven)"
    );
    assert!(
        with_usage > 0,
        "no adapter reported usage (the v5 usage object is unproven)"
    );
}

struct DeclaringSink {
    backend: Arc<RemoteExecBackend>,
}

impl RegistrationSink for DeclaringSink {
    fn member_online(&self, worker: RegisteredWorker) -> BoxFuture<'static, ()> {
        let backend = Arc::clone(&self.backend);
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

/// A live worker rig: real TCP, the real registration listener, the real
/// endpoint process, and a real child process for the adapter binary.
struct Rig {
    backend: Arc<RemoteExecBackend>,
    shutdown_tx: watch::Sender<bool>,
    conn: tokio::task::JoinHandle<()>,
    dir: PathBuf,
}

impl Rig {
    async fn shutdown(self) {
        self.shutdown_tx.send_replace(true);
        let _ = tokio::time::timeout(Duration::from_secs(5), self.conn).await;
        self.backend.shutdown().await;
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

async fn spawn_rig(
    settings: kian_endpoint::AgentSettings,
    declarations: Vec<AgentDeclaration>,
) -> Rig {
    no_proxy();
    let dir = std::env::temp_dir().join(format!("kian-agent-bin-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();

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
            Some(kian_exec::MembershipConfig {
                directory: Arc::clone(&directory),
                offline_after_ms: 30_000,
            }),
        )
        .expect("membership backend"),
    );

    let listener = Arc::new(RegistrationListener::new(
        RegistrationConfig::new(
            "127.0.0.1:0".parse().unwrap(),
            WorkerToken::new(TOKEN.into()),
            30_000,
        ),
        Arc::new(kian_exec::watchdog::SystemClock),
        Arc::new(DeclaringSink {
            backend: Arc::clone(&backend),
        }),
        Arc::clone(&directory),
    ));
    let l = Arc::clone(&listener);
    tokio::spawn(async move {
        let _ = l.run().await;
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
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let conn = tokio::spawn(async move {
        let _ = kian_endpoint::connect_registered(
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
        )
        .await;
    });

    for _ in 0..500 {
        if backend.route_ids().contains(&"agent-box".to_string()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(backend.route_ids().contains(&"agent-box".to_string()));

    Rig {
        backend,
        shutdown_tx,
        conn,
        dir,
    }
}

/// L2: probe → declare → cache → dispatch → answer, over real TCP with a
/// real child process. Also proves the server sanitizes the declaration
/// and the registry projection carries it (D5).
#[tokio::test]
async fn declared_agent_probes_dispatches_and_answers() {
    let dir = std::env::temp_dir().join(format!("kian-agent-bin-{}", Uuid::new_v4()));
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
        ..Default::default()
    };
    // The probe really executes the adapter; only a zero exit + a version
    // line declares it.
    let declarations = kian_endpoint::probe(&settings).await;
    assert_eq!(declarations.len(), 1, "only the hermes adapter is present");
    assert_eq!(declarations[0].name, "hermes");
    assert!(
        declarations[0].version.contains("fake-agent"),
        "was: {}",
        declarations[0].version
    );

    let rig = spawn_rig(settings, declarations).await;

    // D5: the declaration is cached on the registry projection.
    let mut cached = Vec::<AgentDeclaration>::new();
    for _ in 0..500 {
        if let Ok(rows) = rig.backend.store().endpoints().await
            && let Some(row) = rows.iter().find(|r| r.endpoint_id == "agent-box")
        {
            cached = row.agents.clone();
            if !cached.is_empty() {
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(cached.len(), 1, "declaration cached on the registry row");
    assert_eq!(cached[0].name, "hermes");

    let id = Uuid::new_v4();
    let outcome = tokio::time::timeout(
        Duration::from_secs(15),
        rig.backend.tracked_command(
            id,
            "agent-box",
            WorkerCommand::Agent(agent_command("hello worker")),
            None,
            WaitPolicy::Caller,
        ),
    )
    .await
    .expect("agent run resolves within 15s")
    .expect("agent run dispatched");
    match outcome {
        CommandOutcome::Agent { result } => {
            assert_eq!(result.text, "answer:hello worker");
            assert_eq!(result.exit_code, Some(0));
            assert!(!result.timed_out);
            assert!(result.stderr_tail.is_none());
        }
        other => panic!("expected an agent outcome, got {other:?}"),
    }

    rig.shutdown().await;
}

/// A fake adapter that never answers on its own: it proves the worker kill
/// bound is honest (the run reports `timed_out` with a null exit code and
/// the late answer is never fabricated into the result).
fn slow_adapter(dir: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let path = dir.join("fake-slow");
    std::fs::write(
        &path,
        "#!/bin/sh\ncase \"$1\" in\n  --version) printf 'fake-slow 1.0.0\\n' ;;\n  *) sleep 30; printf 'late answer\\n' ;;\nesac\n",
    )
    .expect("write slow adapter");
    let mut perms = std::fs::metadata(&path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).unwrap();
    path
}

/// L2: a run that outlives its kill bound is killed (its process group) and
/// settles as `timed_out` with a null exit code — no fabricated answer.
#[tokio::test]
async fn agent_run_kill_bound_is_honest() {
    let dir = std::env::temp_dir().join(format!("kian-agent-bin-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let binary = slow_adapter(&dir);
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
        ..Default::default()
    };
    let declarations = kian_endpoint::probe(&settings).await;
    assert_eq!(declarations.len(), 1, "the slow adapter answers --version");
    let rig = spawn_rig(settings, declarations).await;

    let started = std::time::Instant::now();
    let outcome = tokio::time::timeout(
        Duration::from_secs(20),
        rig.backend.tracked_command(
            Uuid::new_v4(),
            "agent-box",
            WorkerCommand::Agent(AgentCommand {
                agent: "hermes".into(),
                prompt: "say something eventually".into(),
                cwd: None,
                timeout_ms: Some(1_000),
                session_id: None,
                priority: 0,
            }),
            None,
            WaitPolicy::Caller,
        ),
    )
    .await
    .expect("a timed-out run still resolves the row")
    .expect("agent run dispatched");
    match outcome {
        CommandOutcome::Agent { result } => {
            assert!(result.timed_out, "the kill bound was reached");
            assert_eq!(result.exit_code, None);
            assert!(
                !result.text.contains("late answer"),
                "a late answer is never fabricated: {:?}",
                result.text
            );
        }
        other => panic!("expected an agent outcome, got {other:?}"),
    }
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "the kill bound landed before the adapter's own sleep"
    );

    rig.shutdown().await;
}

/// A fake adapter that reports its own pid in the last prompt argument and
/// then blocks: the cancel test needs evidence the run really was a live
/// child process, and that it is gone afterwards.
fn cancellable_adapter(dir: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let path = dir.join("fake-cancel");
    std::fs::write(
        &path,
        "#!/bin/sh\ncase \"$1\" in\n  --version) printf 'fake-cancel 1.0.0\\n' ;;\n  *) for a in \"$@\"; do p=\"$a\"; done; printf '%s' \"$$\" > \"$p\"; sleep 45 ;;\nesac\n",
    )
    .expect("write cancellable adapter");
    let mut perms = std::fs::metadata(&path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(&path, perms).unwrap();
    path
}

/// ADR-130 L2: a dispatched agent run is a real child process on the worker;
/// the server's cancel frame kills its process group and settles the run as
/// `cancelled` (not a timeout, not an empty failure), and the answer is
/// never fabricated.
#[tokio::test]
async fn cancelled_agent_run_kills_the_adapter_process() {
    let dir = std::env::temp_dir().join(format!("kian-agent-bin-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let binary = cancellable_adapter(&dir);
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
        ..Default::default()
    };
    let declarations = kian_endpoint::probe(&settings).await;
    assert_eq!(declarations.len(), 1);
    let rig = spawn_rig(settings, declarations).await;

    let pidfile = dir.join("adapter.pid");
    let id = Uuid::new_v4();
    let backend = Arc::clone(&rig.backend);
    let prompt = pidfile.display().to_string();
    let dispatch = tokio::spawn(async move {
        backend
            .tracked_command(
                id,
                "agent-box",
                WorkerCommand::Agent(agent_command(&prompt)),
                None,
                WaitPolicy::Caller,
            )
            .await
    });

    let mut pid = String::new();
    for _ in 0..500 {
        if let Ok(text) = std::fs::read_to_string(&pidfile)
            && !text.trim().is_empty()
        {
            pid = text.trim().to_string();
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!pid.is_empty(), "the adapter started and reported its pid");

    assert!(
        rig.backend.cancel_agent_command("agent-box", id).await,
        "the live route carries the cancel"
    );

    let outcome = tokio::time::timeout(Duration::from_secs(15), dispatch)
        .await
        .expect("the cancel settles the run within 15s")
        .expect("dispatch task")
        .expect("the run was dispatched");
    match outcome {
        CommandOutcome::Agent { result } => {
            assert!(result.cancelled, "the run reports its own outcome");
            assert!(!result.timed_out, "cancel is not a timeout");
            assert!(result.text.is_empty(), "no fabricated answer");
            assert_eq!(result.exit_code, None);
            assert!(result.stderr_tail.is_none());
        }
        other => panic!("expected an agent outcome, got {other:?}"),
    }

    let mut dead = false;
    for _ in 0..500 {
        let status = std::process::Command::new("/bin/kill")
            .arg("-0")
            .arg(&pid)
            .status()
            .expect("kill -0 runs");
        if !status.success() {
            dead = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(dead, "the adapter process must be gone, pid {pid}");

    rig.shutdown().await;
}
