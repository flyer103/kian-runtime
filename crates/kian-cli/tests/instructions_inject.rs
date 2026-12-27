//! ADR-137 acceptance: project instructions are admitted natively at session
//! creation, before the memory index, in-process against a real sqlite store
//! and the scripted mock provider (no network beyond localhost; `NO_PROXY`
//! forced). The discovery root and the user directory are injected temp
//! paths — never the real `$HOME`.
//!
//! A quiet admit is an inbox row; it becomes the session's first
//! `input/admitted` event when the first drain consumes it — so every
//! ordering assertion reads the stream after the first turn settles.
//!
//! - the control plane's `create_session` admits instructions, then memory,
//!   then the triggering input (the drain's consumption order), and repeat
//!   bootstraps before the first turn add no second row;
//! - the session bootstrap (the ADR-038 families) admits the instructions
//!   row on a session that exists before the server assembles (the wider
//!   freshness rule), exactly once across a retry;
//! - the configured `memory.session` never receives instructions;
//! - `enabled: false` admits no instructions row; with no `memory:` section
//!   either, no bootstrap is installed at all (byte-identical to before);
//! - containment holds at the public surface: a skills directory symlinked
//!   out of the root is `escapes_root` and injects nothing of it, and a FIFO
//!   in place of a skills directory is no skills at all — session creation
//!   never blocks on it (unix).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::response::IntoResponse;
use kian_cli::api::ControlPlane;
use kian_cli::server::Server;
use kian_core::events::{EndReason, Event, EventKind, SCHEMA_VERSION};
use kian_core::model::{Epoch, SessionId};
use kian_store::{AppendGuard, EventStore};
use kian_testkit as common;
use serde_json::json;

const ANSWER: &str = "done";

async fn scripted_provider() -> String {
    let frame = json!({"choices": [{"delta": {"content": ANSWER}}]});
    let tail = json!({"choices": [{"delta": {}, "finish_reason": "stop"}]});
    let body = format!("data: {frame}\n\ndata: {tail}\n\n");
    let app = axum::Router::new()
        .route(
            "/chat/completions",
            axum::routing::post(
                move |axum::extract::State(body): axum::extract::State<String>| async move {
                    let mut response = (axum::http::StatusCode::OK, body).into_response();
                    response.headers_mut().insert(
                        "content-type",
                        axum::http::HeaderValue::from_static("text/event-stream"),
                    );
                    response
                },
            ),
        )
        .with_state(body);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock");
    let addr = listener.local_addr().expect("mock addr");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("mock serve");
    });
    format!("http://{addr}")
}

/// Polls `cond` every 25 ms until it holds or `timeout_ms` elapses (the
/// async twin of `common::wait_for`, for conditions that await).
async fn wait_for_async<F, Fut>(timeout_ms: u64, mut cond: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
    loop {
        if cond().await {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
}

/// A project tree under a repository boundary: an `AGENTS.md` and one
/// skill at the root, an `AGENTS.md` above the `.git` directory that the
/// walk must never reach.
fn project_tree(base: &Path) -> PathBuf {
    let repo = base.join("repo");
    let root = repo.join("app");
    std::fs::create_dir_all(root.join(".agents/skills/deploy")).unwrap();
    std::fs::create_dir_all(repo.join(".git")).unwrap();
    std::fs::write(root.join("AGENTS.md"), "Run cargo test before pushing.").unwrap();
    std::fs::write(
        root.join(".agents/skills/deploy/SKILL.md"),
        "Deploy via the dsh bridge.",
    )
    .unwrap();
    std::fs::write(base.join("AGENTS.md"), "OUTSIDE the repository").unwrap();
    std::fs::canonicalize(&root).unwrap()
}

fn instructions_block(root: &Path, enabled: bool) -> String {
    let switch = if enabled {
        String::new()
    } else {
        "  enabled: false\n".to_string()
    };
    format!(
        "instructions:\n{switch}  root: \"{}\"\n  user_dir: \"\"\n",
        root.display()
    )
}

fn memory_block(anchor: Option<SessionId>) -> String {
    let session_line = anchor
        .map(|session| format!("  session: \"{}\"\n", session.0))
        .unwrap_or_default();
    format!("memory:\n  scope: e2e-agent\n{session_line}  dreamer:\n    agent: dreamer\n")
}

fn write_config(
    dir: &Path,
    name: &str,
    sqlite: &Path,
    provider_base: &str,
    instructions_block: &str,
    memory_block: &str,
) -> PathBuf {
    let yaml = format!(
        r#"listen: "127.0.0.1:0"
storage:
  sqlite: "{}"
agent:
  id: e2e-agent
  model_slots:
    main:
      provider: mock
      model: mock-model
agents:
  dreamer:
    id: dreamer
    model_slots:
      main:
        provider: mock
        model: mock-model
providers:
  mock:
    base_url: "{provider_base}"
    api_key_env: KIAN_E2E_API_KEY
drain:
  max_iterations: 8
{instructions_block}{memory_block}recovery:
  budget:
    tokens: 64
    wall_clock_ms: 300000
    retry_cost_tokens: 1
  rules:
    - class: unknown
      action: fail
"#,
        sqlite.display(),
    );
    let path = dir.join(name);
    std::fs::write(&path, yaml).expect("write config");
    path
}

async fn open_seed_store(sqlite: &Path) -> EventStore {
    EventStore::open(sqlite).await.expect("open seed store")
}

/// A terminal memory session carrying one verified note (the injection
/// source), appended directly through the store.
async fn seeded_memory_anchor(sqlite: &Path) -> SessionId {
    let store = open_seed_store(sqlite).await;
    let session = SessionId::new();
    let event = |seq: u64, kind: EventKind, bytes: serde_json::Value| Event {
        seq,
        session,
        epoch: Epoch(1),
        ts: 1_761_900_000_000 + seq,
        kind,
        bytes,
        version: SCHEMA_VERSION,
    };
    let guard = |seq: u64| AppendGuard {
        epoch: Epoch(1),
        expected_seq: seq,
    };
    store
        .append(
            session,
            event(1, EventKind::SessionCreated, json!({})),
            guard(1),
        )
        .await
        .expect("seed created");
    store
        .append(
            session,
            event(2, EventKind::DrainClaimed, json!({"holder": "seed"})),
            guard(2),
        )
        .await
        .expect("seed claim");
    store
        .append(
            session,
            event(
                3,
                EventKind::MemoryNote,
                json!({
                    "subject": "deploys",
                    "text": "Deploys go through the dsh bridge.",
                    "status": "verified",
                    "derived_from": [{"session": session.0.to_string(), "start_seq": 1, "end_seq": 2}],
                    "verified_by": {"method": "transcript", "ref": "1"},
                }),
            ),
            guard(3),
        )
        .await
        .expect("seed note");
    store
        .append_end(
            session,
            event(
                4,
                EventKind::SessionEnded {
                    reason: EndReason::Completed,
                },
                json!({}),
            ),
            guard(4),
        )
        .await
        .expect("seed end");
    store.close().await;
    session
}

/// A fresh session carrying only its creation event: the shape the internal
/// creators (worker spawn, cron target) bootstrap.
async fn fresh_session(sqlite: &Path) -> SessionId {
    let store = open_seed_store(sqlite).await;
    let session = SessionId::new();
    store
        .append(
            session,
            Event {
                seq: 1,
                session,
                epoch: Epoch(1),
                ts: 1_761_900_000_000,
                kind: EventKind::SessionCreated,
                bytes: json!({}),
                version: SCHEMA_VERSION,
            },
            AppendGuard {
                epoch: Epoch(1),
                expected_seq: 1,
            },
        )
        .await
        .expect("seed created");
    store.close().await;
    session
}

async fn admitted_of(control: &Arc<dyn ControlPlane>, session: SessionId) -> Vec<Event> {
    control
        .session_events(session)
        .await
        .expect("events")
        .into_iter()
        .filter(|event| event.kind == EventKind::InputAdmitted)
        .collect()
}

/// Submits one turn and returns the session's `input/admitted` events in
/// stream order once it settles.
async fn first_turn_admitted(control: &Arc<dyn ControlPlane>, session: SessionId) -> Vec<Event> {
    control
        .submit(session, json!("hello"), None)
        .await
        .expect("submit");
    assert!(
        wait_for_async(10_000, || {
            let result = control.projection(session);
            async move { matches!(result.await, Ok(kian_core::state::SessionState::Completed)) }
        })
        .await,
        "the session must settle"
    );
    let admitted = admitted_of(control, session).await;
    assert!(admitted.windows(2).all(|w| w[0].seq < w[1].seq));
    admitted
}

fn assert_instructions_row(event: &Event, root: &Path) {
    assert_eq!(event.bytes["role"], json!("system"));
    assert_eq!(event.bytes["synthetic"], json!(true));
    let text = event.bytes["content"].as_str().expect("instructions text");
    assert!(
        text.starts_with(&format!(
            "[kian-instructions: root=\"{}\"]\n",
            root.display()
        )),
        "{text}"
    );
    assert!(text.contains("Run cargo test before pushing."));
    assert!(
        text.contains("<skill name=\"deploy\" path=")
            && text.contains("Deploy via the dsh bridge.")
    );
    assert!(
        !text.contains("OUTSIDE"),
        "the walk stops at the repository boundary"
    );
    let marker = &event.bytes["instructions"];
    assert_eq!(
        marker["entries"],
        json!([
            {"path": root.join("AGENTS.md").to_string_lossy(), "kind": "agents"},
            {"path": root.join(".agents/skills/deploy/SKILL.md").to_string_lossy(), "kind": "skill", "name": "deploy"},
        ])
    );
    assert_eq!(marker["root"], json!(root.to_string_lossy()));
    assert_eq!(marker["truncated"], json!(false));
    assert!(
        marker["digest"]
            .as_str()
            .is_some_and(|d| d.starts_with("sha256:") && d.len() == 7 + 64),
        "sha256:<hex>"
    );
    assert_eq!(marker["redactions"], json!([]));
    for key in ["omitted", "skipped", "shadowed"] {
        assert!(
            marker.get(key).is_none(),
            "{key} appears only when non-empty"
        );
    }
}

/// `create_session` admits the instructions row first and the memory index
/// second; the triggering input lands after both and the drain consumes them
/// in that order. Two more bootstraps before the first turn (the retry and
/// the race) add no second row.
#[tokio::test]
async fn create_session_admits_instructions_before_memory_then_the_input() {
    common::force_no_proxy();
    let dir = common::temp_dir("instructions-order");
    let sqlite = dir.join("kian.sqlite");
    let root = project_tree(&dir);
    let anchor = seeded_memory_anchor(&sqlite).await;
    let provider_base = scripted_provider().await;
    let config_path = write_config(
        &dir,
        "kian.yaml",
        &sqlite,
        &provider_base,
        &instructions_block(&root, true),
        &memory_block(Some(anchor)),
    );
    let server = Arc::new(
        Server::from_config_file(&config_path)
            .await
            .expect("server")
            .0,
    );
    let control: Arc<dyn ControlPlane> = server.clone();

    let session = control.create_session().await.expect("session");
    assert!(
        admitted_of(&control, session).await.is_empty(),
        "a quiet admit is a row, not an event, until the first drain"
    );
    let bootstrap = server
        .session_bootstrap()
        .expect("memory + instructions install the bootstrap");
    bootstrap
        .bootstrap(session)
        .await
        .expect("bootstrap never fails");
    bootstrap
        .bootstrap(session)
        .await
        .expect("bootstrap never fails");

    let admitted = first_turn_admitted(&control, session).await;
    assert_eq!(
        admitted.len(),
        3,
        "instructions, memory, the input — one row each"
    );
    assert_instructions_row(&admitted[0], &root);
    assert_eq!(admitted[1].bytes["role"], json!("system"));
    assert!(
        admitted[1].bytes.get("instructions").is_none()
            && admitted[1].bytes.get("memory").is_some()
    );
    assert_eq!(admitted[2].bytes["role"], json!("user"));
    assert_eq!(admitted[2].bytes["content"], json!("hello"));

    bootstrap
        .bootstrap(session)
        .await
        .expect("bootstrap never fails");
    assert_eq!(
        admitted_of(&control, session).await.len(),
        3,
        "a non-fresh session is left untouched"
    );
}

/// The session bootstrap (the internal creators' path) admits the
/// instructions row on a session that predates the server — the wider
/// freshness rule: `session/created` precedes the bootstrap for an eagerly
/// created worker, and a session whose only event is its creation is still
/// fresh — exactly once across a retry. The memory index keeps its own
/// narrower `version == 0` guard and is not admitted there.
#[tokio::test]
async fn bootstrap_admits_instructions_on_a_pre_created_session_once() {
    common::force_no_proxy();
    let dir = common::temp_dir("instructions-bootstrap");
    let sqlite = dir.join("kian.sqlite");
    let root = project_tree(&dir);
    let anchor = seeded_memory_anchor(&sqlite).await;
    // The worker/cron shape: the session exists (created directly, no
    // injection yet) before the server assembles; the creator bootstraps it.
    let session = fresh_session(&sqlite).await;
    let provider_base = scripted_provider().await;
    let config_path = write_config(
        &dir,
        "kian.yaml",
        &sqlite,
        &provider_base,
        &instructions_block(&root, true),
        &memory_block(Some(anchor)),
    );
    let server = Arc::new(
        Server::from_config_file(&config_path)
            .await
            .expect("server")
            .0,
    );
    let control: Arc<dyn ControlPlane> = server.clone();

    let bootstrap = server.session_bootstrap().expect("bootstrap installed");
    bootstrap
        .bootstrap(session)
        .await
        .expect("bootstrap never fails");
    bootstrap
        .bootstrap(session)
        .await
        .expect("bootstrap never fails");

    let admitted = first_turn_admitted(&control, session).await;
    assert_eq!(
        admitted.len(),
        2,
        "one instructions row (the retry dedupes), then the input"
    );
    assert_instructions_row(&admitted[0], &root);
    assert_eq!(admitted[1].bytes["content"], json!("hello"));
    assert!(
        admitted.iter().all(|e| e.bytes.get("memory").is_none()),
        "the memory index keeps its narrower version == 0 freshness"
    );
}

/// The configured `memory.session` never receives instructions, even when
/// its stream is fresh (the identity exclusion is what keeps it out); an
/// ordinary session still does, with no memory index (the source has no
/// note to render).
#[tokio::test]
async fn the_memory_session_never_receives_instructions() {
    common::force_no_proxy();
    let dir = common::temp_dir("instructions-excluded");
    let sqlite = dir.join("kian.sqlite");
    let root = project_tree(&dir);
    let memory_session = fresh_session(&sqlite).await;
    let provider_base = scripted_provider().await;
    let config_path = write_config(
        &dir,
        "kian.yaml",
        &sqlite,
        &provider_base,
        &instructions_block(&root, true),
        &memory_block(Some(memory_session)),
    );
    let server = Arc::new(
        Server::from_config_file(&config_path)
            .await
            .expect("server")
            .0,
    );
    let control: Arc<dyn ControlPlane> = server.clone();

    server
        .session_bootstrap()
        .expect("bootstrap installed")
        .bootstrap(memory_session)
        .await
        .expect("bootstrap never fails");
    let admitted = first_turn_admitted(&control, memory_session).await;
    assert_eq!(
        admitted.len(),
        1,
        "a memory session is a note stream, not a working session"
    );
    assert_eq!(admitted[0].bytes["content"], json!("hello"));

    let worker = control.create_session().await.expect("session");
    let admitted = first_turn_admitted(&control, worker).await;
    assert_eq!(admitted.len(), 2, "instructions, then the input");
    assert_instructions_row(&admitted[0], &root);
    assert_eq!(admitted[1].bytes["content"], json!("hello"));
}

/// `enabled: false` admits no instructions row even with a populated root;
/// with no `memory:` section either, no bootstrap is installed — a new
/// session carries only its own input, byte-identical to a server without
/// the section. Enabled with a populated root and no memory section, the
/// bootstrap is installed and injects the instructions alone.
#[tokio::test]
async fn disabled_admits_nothing_and_installs_no_bootstrap() {
    common::force_no_proxy();
    let dir = common::temp_dir("instructions-off");
    let root = project_tree(&dir);
    let provider_base = scripted_provider().await;

    let sqlite_off = dir.join("off.sqlite");
    let config_off = write_config(
        &dir,
        "kian-off.yaml",
        &sqlite_off,
        &provider_base,
        &instructions_block(&root, false),
        "",
    );
    let server = Arc::new(
        Server::from_config_file(&config_off)
            .await
            .expect("server")
            .0,
    );
    let control: Arc<dyn ControlPlane> = server.clone();
    assert!(
        server.session_bootstrap().is_none(),
        "nothing to inject: no bootstrap"
    );
    let session = control.create_session().await.expect("session");
    let events = control.session_events(session).await.expect("events");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, EventKind::SessionCreated);
    let admitted = first_turn_admitted(&control, session).await;
    assert_eq!(admitted.len(), 1);
    assert_eq!(admitted[0].bytes["content"], json!("hello"));

    let sqlite_on = dir.join("on.sqlite");
    let config_on = write_config(
        &dir,
        "kian-on.yaml",
        &sqlite_on,
        &provider_base,
        &instructions_block(&root, true),
        "",
    );
    let server = Arc::new(
        Server::from_config_file(&config_on)
            .await
            .expect("server")
            .0,
    );
    let control: Arc<dyn ControlPlane> = server.clone();
    assert!(
        server.session_bootstrap().is_some(),
        "instructions alone install the bootstrap"
    );
    let session = control.create_session().await.expect("session");
    let admitted = first_turn_admitted(&control, session).await;
    assert_eq!(admitted.len(), 2);
    assert_instructions_row(&admitted[0], &root);
    assert_eq!(admitted[1].bytes["content"], json!("hello"));
}

/// Containment at the public surface (unix: symlinks and FIFOs): a skills
/// directory symlinked out of the root is `escapes_root` and nothing of it
/// is injected, and a FIFO in place of an ancestor's skills directory is no
/// skills at all — session creation never blocks on it. The walk runs on a
/// runtime thread, so the runtime gets a second worker for the timeout to
/// fire on should the open ever block again.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_escaping_skills_directory_is_skipped_and_a_fifo_never_blocks_creation() {
    use std::os::unix::ffi::OsStrExt;

    common::force_no_proxy();
    let dir = common::temp_dir("instructions-containment");
    let sqlite = dir.join("kian.sqlite");
    let root = project_tree(&dir);
    let outside = dir.join("outside/skills");
    std::fs::create_dir_all(outside.join("secret")).unwrap();
    std::fs::write(outside.join("secret/SKILL.md"), "SWAPPED SECRET").unwrap();
    let escaping = root.join(".pi/skills");
    std::fs::create_dir_all(escaping.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&outside, &escaping).unwrap();
    let fifo = dir.join("repo/.pi/skills");
    std::fs::create_dir_all(fifo.parent().unwrap()).unwrap();
    let path = std::ffi::CString::new(fifo.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o644) }, 0);
    let provider_base = scripted_provider().await;
    let config_path = write_config(
        &dir,
        "kian.yaml",
        &sqlite,
        &provider_base,
        &instructions_block(&root, true),
        "",
    );
    let server = Arc::new(
        Server::from_config_file(&config_path)
            .await
            .expect("server")
            .0,
    );
    let control: Arc<dyn ControlPlane> = server.clone();

    let session =
        tokio::time::timeout(std::time::Duration::from_secs(20), control.create_session())
            .await
            .expect("a FIFO must not block session creation")
            .expect("session");
    let admitted = first_turn_admitted(&control, session).await;
    assert_eq!(admitted.len(), 2, "instructions, then the input");
    let text = admitted[0].bytes["content"]
        .as_str()
        .expect("instructions text");
    assert!(
        text.contains("Run cargo test before pushing.")
            && text.contains("Deploy via the dsh bridge."),
        "{text}"
    );
    assert!(!text.contains("SWAPPED SECRET"), "{text}");
    assert!(text.contains("(escapes_root)"), "{text}");
    let marker = &admitted[0].bytes["instructions"];
    assert_eq!(marker["truncated"], json!(false));
    assert_eq!(marker["counts"]["skipped"], json!(1));
    assert_eq!(
        marker["entries"].as_array().map(Vec::len),
        Some(2),
        "the instruction file and the one real skill: {}",
        marker["entries"]
    );
    assert_eq!(
        marker["skipped"],
        json!([{"path": escaping.to_string_lossy(), "reason": "escapes_root"}])
    );
}

// ---------------------------------------------------------------------------
// Discovery budgets (ADR-137 D2): the walk the server runs, driven directly.
// ---------------------------------------------------------------------------

#[cfg(unix)]
use kian_cli::instructions::{
    Discovered, EntryKind, MARKER_LIST_MAX, MAX_ENTRIES, MAX_READ_BYTES, MAX_SKILL_CANDIDATES,
    MAX_SKILL_SCAN, SkipReason, Skipped,
};
#[cfg(unix)]
use std::collections::BTreeMap;

/// The discovery over a canonical root, with the default caps and the
/// pattern-only redactor — the walk the server runs, without the server.
#[cfg(unix)]
fn discover(root: &Path) -> Discovered {
    kian_cli::instructions::discover(&kian_cli::instructions::InstructionsPlan::new(
        Some(std::fs::canonicalize(root).unwrap()),
        None,
        kian_cli::instructions::Caps::default(),
        kian_core::secrets::SecretRedactor::patterns_only(),
    ))
    .unwrap()
}

/// An empty project root under a repository boundary: the walk reads the
/// root's `AGENTS.md` and its two skills directories (absent until the test
/// writes them) and stops at the `.git` directory. Returns the canonical
/// root.
#[cfg(unix)]
fn empty_project(base: &Path) -> PathBuf {
    let root = base.join("repo/app");
    std::fs::create_dir_all(root.join(".agents/skills")).unwrap();
    std::fs::create_dir_all(base.join("repo/.git")).unwrap();
    std::fs::canonicalize(&root).unwrap()
}

/// Writes `<name>/SKILL.md` under the root's `.agents/skills` (or
/// `.pi/skills`), creating the skill directory.
#[cfg(unix)]
fn write_skill(root: &Path, pi: bool, name: &str, bytes: &[u8]) {
    let dir = if pi { ".pi" } else { ".agents" };
    let path = root.join(dir).join("skills").join(name).join("SKILL.md");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, bytes).unwrap();
}

/// The names of the injected skills, in discovery order.
#[cfg(unix)]
fn skill_names(found: &Discovered) -> Vec<String> {
    found
        .entries
        .iter()
        .filter(|e| e.kind == EntryKind::Skill)
        .map(|e| e.name.clone().expect("a skill has a name"))
        .collect()
}

#[cfg(unix)]
fn reasons(pairs: &[(SkipReason, usize)]) -> BTreeMap<SkipReason, usize> {
    pairs.iter().copied().collect()
}

/// The entry ceiling counts the candidates the walk reaches, not the entries
/// it injects: a candidate confirmed a regular file spends the ceiling
/// whatever becomes of it. Three skills that fail on read — not UTF-8, over
/// the whole-read bound, empty — come first in byte order, so only
/// `MAX_ENTRIES - 3` of the seventy real ones are injected and the other
/// nine are `entry_ceiling` — named, never opened. A tree of failing
/// candidates cannot have more than `MAX_ENTRIES` files read.
#[cfg(unix)]
#[test]
fn the_entry_ceiling_counts_candidates_reached_not_entries_injected() {
    let dir = common::temp_dir("instructions-ceiling-reached");
    let root = empty_project(&dir);
    write_skill(&root, false, "a00", &[0xff]);
    let huge = vec![b'x'; MAX_READ_BYTES as usize + 1];
    write_skill(&root, false, "a01", &huge);
    write_skill(&root, false, "a02", b"");
    let real = 70;
    for i in 0..real {
        write_skill(
            &root,
            false,
            &format!("s{i:03}"),
            format!("s{i:03}").as_bytes(),
        );
    }
    let found = discover(&root);
    let injected: Vec<String> = (0..MAX_ENTRIES - 3).map(|i| format!("s{i:03}")).collect();
    assert_eq!(
        skill_names(&found),
        injected,
        "the three failures spend the ceiling"
    );
    let ceiling = real - (MAX_ENTRIES - 3);
    assert_eq!(
        found.skipped_by_reason,
        reasons(&[
            (SkipReason::NotUtf8, 1),
            (SkipReason::TooLarge, 1),
            (SkipReason::Empty, 1),
            (SkipReason::EntryCeiling, ceiling),
        ])
    );
    assert_eq!(
        found.skipped_total,
        found.skipped_by_reason.values().sum::<usize>(),
        "the total is the sum of the reasons"
    );
    let named: Vec<String> = found
        .skipped
        .iter()
        .filter(|s| s.reason == SkipReason::EntryCeiling)
        .map(|s| {
            s.path
                .parent()
                .and_then(|p| p.file_name())
                .and_then(|n| n.to_str())
                .unwrap()
                .to_string()
        })
        .collect();
    let next: Vec<String> = (MAX_ENTRIES - 3..real)
        .map(|i| format!("s{i:03}"))
        .collect();
    assert_eq!(
        named, next,
        "the ceiling names exactly the real files past it, in byte order"
    );
    let rendered =
        kian_cli::instructions::render(&found, kian_cli::instructions::Caps::default()).unwrap();
    assert!(rendered.truncated);
    assert_eq!(rendered.marker["counts"]["skipped"], json!(3 + ceiling));
}

/// A skills directory of exactly `MAX_SKILL_SCAN` children is complete, not
/// cut: the budget's last allowed child is followed by one probe of the
/// directory's end. The byte-order-smallest `MAX_SKILL_CANDIDATES` are
/// retained, the first `MAX_ENTRIES` are injected, the rest of the retained
/// names and every dropped name are `entry_ceiling` — and no skip names the
/// directory as a whole-directory cut that discarded everything.
#[cfg(unix)]
#[test]
fn a_skills_directory_of_exactly_the_scan_budget_is_complete() {
    let dir = common::temp_dir("instructions-scan-exact");
    let root = empty_project(&dir);
    let skills_dir = root.join(".agents/skills");
    for i in 0..MAX_SKILL_SCAN {
        let path = skills_dir.join(format!("s{i:05}")).join("SKILL.md");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "x").unwrap();
    }
    let found = discover(&root);
    let first: Vec<String> = (0..MAX_ENTRIES).map(|i| format!("s{i:05}")).collect();
    assert_eq!(
        skill_names(&found),
        first,
        "the directory is complete, not cut"
    );
    let dropped = MAX_SKILL_SCAN - MAX_SKILL_CANDIDATES;
    assert_eq!(
        found.skipped_by_reason,
        reasons(&[(
            SkipReason::EntryCeiling,
            dropped + MAX_SKILL_CANDIDATES - MAX_ENTRIES,
        )])
    );
    assert_eq!(
        found.skipped_total,
        found.skipped_by_reason.values().sum::<usize>()
    );
    assert_eq!(found.skipped.len(), MARKER_LIST_MAX);
    assert!(
        found.skipped.iter().all(|s| s.path != skills_dir),
        "no whole-directory cut: {:?}",
        found.skipped
    );
}

/// One child over the scan budget and the directory is cut: it contributes
/// no candidate, exactly `MAX_SKILL_SCAN` children read are one
/// `entry_ceiling` skip naming the directory (never the 4097th), and the
/// spent budget leaves the next skills directory unlisted — one skip naming
/// it, however few children it holds.
#[cfg(unix)]
#[test]
fn a_skills_directory_one_over_the_scan_budget_is_cut() {
    let dir = common::temp_dir("instructions-scan-over");
    let root = empty_project(&dir);
    let skills_dir = root.join(".agents/skills");
    for i in 0..(MAX_SKILL_SCAN + 1) {
        std::fs::create_dir_all(skills_dir.join(format!("s{i:05}"))).unwrap();
    }
    write_skill(&root, true, "p", b"p");
    let found = discover(&root);
    assert!(
        found.entries.is_empty(),
        "nothing of the cut directory: {:?}",
        found.entries
    );
    assert_eq!(
        found.skipped,
        vec![
            Skipped {
                path: skills_dir.clone(),
                reason: SkipReason::EntryCeiling,
            },
            Skipped {
                path: root.join(".pi/skills"),
                reason: SkipReason::EntryCeiling,
            },
        ],
        "one record naming the cut directory, one for the directory never listed"
    );
    assert_eq!(
        found.skipped_by_reason,
        reasons(&[(SkipReason::EntryCeiling, MAX_SKILL_SCAN + 1)]),
        "exactly the children read plus the directory never listed"
    );
}

/// A skill directory whose name is not UTF-8 cannot be a skill's name: it
/// is one `not_utf8` skip naming the directory — counted like every skip,
/// its `SKILL.md` never read — and it spends no candidate budget, so a
/// later skills directory keeps the slot it would have taken. The root's
/// `.agents/skills` holds `MAX_SKILL_CANDIDATES` children, one of them the
/// misnamed directory; the other 1023 empty ones spend all of the candidate
/// budget but one, and `.pi/skills` — one skill — keeps that one and is
/// injected rather than cut.
#[cfg(unix)]
#[test]
fn a_non_utf8_skill_name_is_a_skip_and_spends_no_candidate_budget() {
    use std::os::unix::ffi::OsStringExt;

    let dir = common::temp_dir("instructions-non-utf8-name");
    let root = empty_project(&dir);
    let skills_dir = root.join(".agents/skills");
    for i in 0..(MAX_SKILL_CANDIDATES - 1) {
        std::fs::create_dir_all(skills_dir.join(format!("s{i:04}"))).unwrap();
    }
    let misnamed = skills_dir.join(std::ffi::OsString::from_vec(vec![0xff]));
    std::fs::create_dir_all(&misnamed).unwrap();
    std::fs::write(misnamed.join("SKILL.md"), "LEAKED").unwrap();
    write_skill(&root, true, "p", b"p");
    let found = discover(&root);
    assert_eq!(
        skill_names(&found),
        ["p"],
        "the misnamed name spent no candidate budget: {:?}",
        found.skipped
    );
    assert_eq!(
        found.skipped,
        vec![Skipped {
            path: misnamed.clone(),
            reason: SkipReason::NotUtf8,
        }],
        "named and counted, never silently dropped"
    );
    assert_eq!(
        found.skipped_by_reason,
        reasons(&[(SkipReason::NotUtf8, 1)])
    );
    assert_eq!(found.skipped_total, 1);
    let rendered =
        kian_cli::instructions::render(&found, kian_cli::instructions::Caps::default()).unwrap();
    assert!(
        !rendered.text.contains("LEAKED") && rendered.text.contains("(not_utf8)"),
        "{}",
        rendered.text
    );
    assert!(!rendered.truncated, "a non-UTF-8 name is a skip, not a cut");
}
