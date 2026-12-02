use std::path::{Path, PathBuf};
use std::sync::{Arc, Once};

use axum::serve::Listener;
use kian_bundle::job_cli::{self, JobCommand};
use kian_cli::server::Server;
use kian_core::events::{EndReason, Event, EventKind, SCHEMA_VERSION};
use kian_core::model::{Epoch, InputRow, SessionId};
use kian_store::{AppendGuard, EventStore};
use kian_superagent::job::{plan, status};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::mpsc;
use uuid::Uuid;

static ENV: Once = Once::new();

struct Temp(PathBuf);

impl Temp {
    fn new(name: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("kian-api-job-status-{name}-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).expect("temp dir");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn write_config(dir: &Path) -> (PathBuf, PathBuf) {
    let sqlite = dir.join("events.sqlite");
    let yaml = format!(
        r#"listen: "127.0.0.1:0"
storage:
  sqlite: "{sqlite}"
agent:
  id: status-agent
  model_slots:
    main:
      provider: mock
      model: mock-model
  tools: []
providers:
  mock:
    base_url: "http://127.0.0.1:9"
    api_key_env: KIAN_API_JOB_STATUS_KEY
pricing:
  currency: USD
  models:
    "mock/mock-model": {{ cache_hit: 0.003, cache_miss: 0.15, output: 0.6 }}
drain:
  max_iterations: 8
recovery:
  budget:
    tokens: 16
    wall_clock_ms: 300000
    retry_cost_tokens: 1
  rules:
    - class: unknown
      action: fail
"#,
        sqlite = sqlite.display(),
    );
    let config = dir.join("kian.yaml");
    std::fs::write(&config, yaml).expect("write config");
    (config, sqlite)
}

async fn boot(dir: &Path) -> (PathBuf, PathBuf, Arc<Server>) {
    ENV.call_once(|| unsafe {
        std::env::set_var("KIAN_API_JOB_STATUS_KEY", "test-key");
    });
    let (config, sqlite) = write_config(dir);
    let (server, _) = kian_testkit::assemble_file(&config)
        .await
        .expect("assemble server");
    (config, sqlite, Arc::new(server))
}

struct MemoryListener {
    connections: mpsc::Receiver<DuplexStream>,
}

impl Listener for MemoryListener {
    type Io = DuplexStream;
    type Addr = ();

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        (
            self.connections
                .recv()
                .await
                .expect("memory listener connection"),
            (),
        )
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        Ok(())
    }
}

struct MemoryApp {
    connections: mpsc::Sender<DuplexStream>,
}

impl MemoryApp {
    fn new(server: Arc<Server>) -> Self {
        let (connections, receiver) = mpsc::channel(8);
        let listener = MemoryListener {
            connections: receiver,
        };
        tokio::spawn(async move {
            axum::serve(listener, server.router())
                .await
                .expect("serve memory app");
        });
        Self { connections }
    }

    async fn get(&self, path: &str) -> (u16, String) {
        self.request(
            "GET",
            path,
            None,
            &[("accept", "application/json, text/event-stream")],
        )
        .await
    }

    async fn post_json(&self, path: &str, body: &Value) -> (u16, String) {
        let body = serde_json::to_vec(body).expect("request json");
        self.request(
            "POST",
            path,
            Some(&body),
            &[("content-type", "application/json")],
        )
        .await
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<&[u8]>,
        headers: &[(&str, &str)],
    ) -> (u16, String) {
        let (server, mut client) = tokio::io::duplex(64 * 1024);
        self.connections
            .send(server)
            .await
            .expect("accept memory connection");
        let mut request =
            format!("{method} {path} HTTP/1.1\r\nhost: memory\r\nconnection: close\r\n");
        for (name, value) in headers {
            request.push_str(name);
            request.push_str(": ");
            request.push_str(value);
            request.push_str("\r\n");
        }
        if let Some(body) = body {
            request.push_str(&format!("content-length: {}\r\n", body.len()));
        }
        request.push_str("\r\n");
        client
            .write_all(request.as_bytes())
            .await
            .expect("write request head");
        if let Some(body) = body {
            client.write_all(body).await.expect("write request body");
        }
        let mut response = Vec::new();
        client
            .read_to_end(&mut response)
            .await
            .expect("read response");
        parse_http_response(&response)
    }
}

fn parse_http_response(response: &[u8]) -> (u16, String) {
    let split = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("HTTP response head");
    let head = String::from_utf8(response[..split].to_vec()).expect("response head utf8");
    let mut lines = head.lines();
    let status = lines
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .expect("HTTP status");
    let chunked = lines.any(|line| {
        line.split_once(':').is_some_and(|(name, value)| {
            name.eq_ignore_ascii_case("transfer-encoding")
                && value.to_ascii_lowercase().contains("chunked")
        })
    });
    let mut body = response[split + 4..].to_vec();
    if chunked {
        body = decode_chunked(&body);
    }
    (status, String::from_utf8(body).expect("response body utf8"))
}

fn decode_chunked(mut input: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let end = input
            .windows(2)
            .position(|window| window == b"\r\n")
            .expect("chunk size terminator");
        let size_text = std::str::from_utf8(&input[..end]).expect("chunk size utf8");
        let size = usize::from_str_radix(
            size_text
                .split_once(';')
                .map_or(size_text, |(size, _)| size),
            16,
        )
        .expect("chunk size");
        input = &input[end + 2..];
        if size == 0 {
            return out;
        }
        out.extend_from_slice(&input[..size]);
        input = &input[size + 2..];
    }
}

fn job_plan() -> plan::JobPlan {
    serde_json::from_value(json!({
        "id": "digest",
        "steps": [{
            "id": "fetch",
            "prompt": "fetch the news",
            "verify": [{"check": "final_message_present"}]
        }]
    }))
    .expect("job plan")
}

fn event(session: SessionId, seq: u64, ts: u64, kind: EventKind, bytes: Value) -> Event {
    Event {
        seq,
        session,
        epoch: Epoch(1),
        ts,
        kind,
        bytes,
        version: SCHEMA_VERSION,
    }
}

async fn append(store: &EventStore, events: &[Event]) {
    for event in events {
        store
            .append(
                event.session,
                event.clone(),
                AppendGuard {
                    epoch: Epoch(1),
                    expected_seq: event.seq,
                },
            )
            .await
            .expect("append event");
    }
}

async fn seed_completed(store: &EventStore, slot: &str) -> SessionId {
    let session = plan::run_session("digest", slot);
    let run = plan::run_id("digest", slot);
    let child = SessionId(Uuid::from_u128(201));
    let input = event(
        session,
        1,
        10,
        EventKind::InputAdmitted,
        json!({
            "role": "user",
            "content": format!("[kian-job] run={run}"),
            "job": status::marker_payload("digest", slot, "manual", &job_plan()),
        }),
    );
    let dispatch = event(
        session,
        2,
        20,
        EventKind::ThreadStarted,
        json!({
            "thread_id": Uuid::from_u128(101).to_string(),
            "parent": session.0.to_string(),
            "worker": child.0.to_string(),
            "pinned_version": 1,
            "task": {"role": "user", "content": "fetch"},
            "exec_worker": "vps",
            "job": {"step": "fetch", "attempt": 1},
        }),
    );
    let step_verdict = event(
        session,
        3,
        40,
        EventKind::EvidenceVerdict,
        json!({
            "gate": "step:fetch",
            "passed": true,
            "checks": [{"check": "final_message_present", "passed": true}],
            "attempt": 0,
            "job": {
                "run": run,
                "step": "fetch",
                "attempt": 1,
                "outcome": "succeeded"
            }
        }),
    );
    let run_verdict = event(
        session,
        4,
        50,
        EventKind::EvidenceVerdict,
        json!({
            "gate": "run",
            "passed": true,
            "checks": [{"name": "fetch", "passed": true, "detail": "succeeded"}],
            "attempt": 0,
            "job": {
                "run": run,
                "outcome": "succeeded",
                "plan_digest": job_plan().digest(),
                "steps": [{"step": "fetch", "outcome": "succeeded"}]
            }
        }),
    );
    let ended = event(
        session,
        5,
        60,
        EventKind::SessionEnded {
            reason: EndReason::Completed,
        },
        json!({}),
    );
    append(store, &[input, dispatch]).await;
    append(
        store,
        &[
            event(child, 1, 25, EventKind::SessionCreated, json!({})),
            event(
                child,
                2,
                30,
                EventKind::StepRequest,
                json!({"provider": "mock", "model": "mock-model", "body": {}}),
            ),
            event(
                child,
                3,
                35,
                EventKind::TurnEnd,
                json!({
                    "iteration": 0,
                    "outcome": "final_answer",
                    "usage": {"prompt_tokens": 10, "completion_tokens": 1}
                }),
            ),
        ],
    )
    .await;
    append(store, &[step_verdict, run_verdict, ended]).await;
    session
}

async fn seed_pending(store: &EventStore, slot: &str) -> SessionId {
    let session = plan::run_session("digest", slot);
    let run = plan::run_id("digest", slot);
    store
        .admit(InputRow {
            id: Uuid::new_v4(),
            session,
            payload: json!({
                "content": format!("[kian-job] run={run}"),
                "job": status::marker_payload("digest", slot, "manual", &job_plan()),
            }),
            admitted_at: 123,
            eligible_at: 123,
            idempotency_key: Some(plan::run_input_key(&run)),
        })
        .await
        .expect("admit pending run");
    session
}

async fn seed_claimed(store: &EventStore, slot: &str) -> SessionId {
    let session = plan::run_session("digest", slot);
    let run = plan::run_id("digest", slot);
    append(
        store,
        &[
            event(
                session,
                1,
                10,
                EventKind::InputAdmitted,
                json!({
                    "role": "user",
                    "content": format!("[kian-job] run={run}"),
                    "job": status::marker_payload("digest", slot, "manual", &job_plan()),
                }),
            ),
            event(
                session,
                2,
                20,
                EventKind::DrainClaimed,
                json!({"holder": "stream-peer", "epoch": 1}),
            ),
        ],
    )
    .await;
    session
}

async fn seed_malformed(store: &EventStore, slot: &str) -> SessionId {
    let session = plan::run_session("digest", slot);
    let run = plan::run_id("digest", slot);
    append(
        store,
        &[event(
            session,
            1,
            1,
            EventKind::InputAdmitted,
            json!({
                "role": "user",
                "content": "[kian-job] malformed",
                "job": {"run_id": run, "job_id": "digest"}
            }),
        )],
    )
    .await;
    session
}

async fn mark_archived(sqlite: &Path, session: SessionId) {
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(sqlite);
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await
        .expect("archive marker db");
    sqlx::query(
        "INSERT INTO archived_sessions \
         (session, last_seq, event_count, input_count, package_path, events_sha256, \
          inputs_sha256, manifest_sha256, archived_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
    )
    .bind(session.0.to_string())
    .bind(5_i64)
    .bind(5_i64)
    .bind(1_i64)
    .bind("/archive/digest")
    .bind("sha256:events")
    .bind("sha256:inputs")
    .bind("sha256:manifest")
    .bind(99_i64)
    .execute(&pool)
    .await
    .expect("insert archive marker");
    pool.close().await;
}

#[tokio::test]
async fn server_status_uses_the_same_versioned_cli_view_and_cost() {
    let temp = Temp::new("success");
    let (config, sqlite, server) = boot(temp.path()).await;
    let store = EventStore::open(&sqlite).await.expect("writer");
    seed_completed(&store, "manual:ONE").await;
    seed_claimed(&store, "manual:CLAIMED").await;
    store.close().await;
    let app = MemoryApp::new(server);

    let (status, body) = app.get("/jobs/digest%40manual%3AONE").await;
    assert_eq!(status, 200);
    let http: Value = serde_json::from_str(&body).expect("HTTP status JSON");
    assert_eq!(http["version"], 5);
    assert_eq!(http["view"]["run_id"], "digest@manual:ONE");
    assert_eq!(http["view"]["status"], "succeeded");
    assert_eq!(http["view"]["status_basis"], "stream_only");
    assert_eq!(http["view"]["steps"][0]["attempts"][0]["worker"], "vps");
    assert_eq!(http["view"]["cost"]["basis"], "estimate");
    assert_eq!(http["view"]["cost"]["estimated_cost_micros"], 2);

    let (status, body) = app
        .post_json(
            "/rpc",
            &json!({
                "jsonrpc": "2.0",
                "id": "status",
                "method": "job_status",
                "params": {"run": "digest@manual:ONE"}
            }),
        )
        .await;
    assert_eq!(status, 200);
    let rpc: Value = serde_json::from_str(&body).expect("RPC JSON");
    assert_eq!(rpc["result"], http);

    let (status, sse) = app.get("/jobs/digest%40manual%3AONE/events").await;
    assert_eq!(status, 200);
    assert_eq!(sse.matches("event: status").count(), 1);
    assert_eq!(sse.matches("event: done").count(), 1);
    assert!(!sse.contains("event: kian"));
    assert!(sse.find("event: status").unwrap() < sse.find("event: done").unwrap());
    assert!(sse.contains(r#""version":5"#));

    let (status, body) = app.get("/jobs/digest%40manual%3ACLAIMED").await;
    assert_eq!(status, 200);
    let claimed: Value = serde_json::from_str(&body).expect("claimed JSON");
    assert_eq!(claimed["version"], 2);
    assert_eq!(claimed["view"]["status"], "running");
    assert_eq!(claimed["view"]["status_basis"], "stream_only");
    assert!(claimed["view"]["steps"][0]["next_due_ms"].is_null());

    let cli = job_cli::execute(&JobCommand::Status {
        target: "digest@manual:ONE".into(),
        config,
        json: true,
    })
    .await
    .expect("CLI status");
    let cli: Value = serde_json::from_str(&cli).expect("CLI json");
    assert_eq!(http["view"], cli);
}

#[tokio::test]
async fn pending_unknown_archived_and_malformed_are_distinct() {
    let temp = Temp::new("errors");
    let (_config, sqlite, server) = boot(temp.path()).await;
    let store = EventStore::open(&sqlite).await.expect("writer");
    seed_pending(&store, "manual:PENDING").await;
    let archived = seed_completed(&store, "manual:ARCHIVE").await;
    seed_malformed(&store, "manual:BAD").await;
    store.close().await;
    mark_archived(&sqlite, archived).await;
    let app = MemoryApp::new(server);

    let (status, body) = app.get("/jobs/digest%40manual%3APENDING").await;
    assert_eq!(status, 200);
    let pending: Value = serde_json::from_str(&body).expect("pending JSON");
    assert_eq!(pending["version"], 0);
    assert_eq!(pending["view"]["status"], "pending");
    assert_eq!(pending["view"]["cost"]["basis"], "estimate");
    assert_eq!(pending["view"]["steps"][0]["state"], "pending");

    let (status, body) = app.get("/jobs/digest%40manual%3AMISSING").await;
    assert_eq!(status, 404);
    let unknown: Value = serde_json::from_str(&body).expect("unknown JSON");
    assert_eq!(unknown["error"]["code"], -32009);
    assert_eq!(unknown["error"]["message"], "unknown_job_run");

    let (status, body) = app.get("/jobs/digest%40manual%3AARCHIVE").await;
    assert_eq!(status, 410);
    let archived: Value = serde_json::from_str(&body).expect("archived JSON");
    assert_eq!(archived["error"]["code"], -32007);
    assert_eq!(archived["error"]["message"], "archived");

    let (status, body) = app.get("/jobs/digest%40manual%3ABAD").await;
    assert_eq!(status, 500);
    let malformed: Value = serde_json::from_str(&body).expect("malformed JSON");
    assert_eq!(malformed["error"]["code"], -32000);
    assert_eq!(malformed["error"]["message"], "internal");

    for (run, code) in [
        ("digest@manual:MISSING", -32009),
        ("digest@manual:ARCHIVE", -32007),
        ("digest@manual:BAD", -32000),
    ] {
        let (status, body) = app
            .post_json(
                "/rpc",
                &json!({
                    "jsonrpc": "2.0",
                    "id": "status",
                    "method": "job_status",
                    "params": {"run": run}
                }),
            )
            .await;
        assert_eq!(status, 200);
        let body: Value = serde_json::from_str(&body).expect("RPC error JSON");
        assert_eq!(body["error"]["code"], code);
    }

    let (status, sse) = app.get("/jobs/digest%40manual%3AARCHIVE/events").await;
    assert_eq!(status, 200);
    assert_eq!(sse.matches("event: error").count(), 1);
    assert!(!sse.contains("event: status"));
    assert!(!sse.contains("event: done"));
    assert!(sse.contains(r#""code":-32007"#));
}

#[tokio::test]
async fn malformed_run_params_are_refused_without_panicking() {
    let temp = Temp::new("params");
    let (_config, _sqlite, server) = boot(temp.path()).await;
    let app = MemoryApp::new(server);
    for run in ["", "not-a-run", "@slot", "job@"] {
        let path = format!("/jobs/{}", run.replace('@', "%40"));
        let (status, body) = app.get(&path).await;
        assert_eq!(status, 400, "{path}");
        let body: Value = serde_json::from_str(&body).expect("invalid JSON");
        assert_eq!(body["error"]["code"], -32602, "{path}");
        assert_eq!(body["error"]["message"], "invalid_params", "{path}");
    }

    for params in [
        Value::Null,
        json!({}),
        json!({"run": 7}),
        json!({"run": ""}),
        json!({"run": "job@"}),
    ] {
        let (status, body) = app
            .post_json(
                "/rpc",
                &json!({
                    "jsonrpc": "2.0",
                    "id": "status",
                    "method": "job_status",
                    "params": params
                }),
            )
            .await;
        assert_eq!(status, 200);
        let body: Value = serde_json::from_str(&body).expect("RPC invalid JSON");
        assert_eq!(body["error"]["code"], -32602, "{params}");
    }

    let (status, sse) = app.get("/jobs/not-a-run/events").await;
    assert_eq!(status, 200);
    assert_eq!(sse.matches("event: error").count(), 1);
    assert!(sse.contains(r#""code":-32602"#));
}
