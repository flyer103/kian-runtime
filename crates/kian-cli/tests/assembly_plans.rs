//! L2: the assembled maintenance plans (R15 C6, R17 C4).
//!
//! Assembly derives two plans from config: the child-inactivity ticker and the
//! read-model views maintenance plan (READ-MODEL sections 6 and 9). Both are
//! observed through the assembled server, so a config switch that is off must
//! arm nothing. Runs with NO_PROXY=127.0.0.1,localhost (AGENTS.md gotcha).
//!
//! The suite lives here (not in the server unit tests) because booting a
//! superagent config needs the reference bundle host, and only a caller outside
//! the kernel crate can link it (ADR-113).

use uuid::Uuid;

use kian_cli::server::Server;

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("kian-server-c6-{tag}-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A minimal bootable config (the archive_e2e base shape — the
/// provider points at a dead localhost port; no server is ever
/// contacted) with `extra` appended. No `superagent:` section.
fn write_config(
    dir: &std::path::Path,
    sqlite: &std::path::Path,
    extra: &str,
) -> std::path::PathBuf {
    let yaml = format!(
        r#"listen: "127.0.0.1:0"
storage:
  sqlite: "{}"
agent:
  id: arch-agent
  model_slots:
    main:
      provider: mock
      model: mock-model
providers:
  mock:
    base_url: "http://127.0.0.1:9"
    api_key_env: KIAN_E2E_UNUSED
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
{extra}
"#,
        sqlite.display(),
    );
    let path = dir.join("kian.yaml");
    std::fs::write(&path, yaml).expect("write kian.yaml");
    path
}

#[tokio::test]
async fn feature_off_arms_no_ticker() {
    // The provider's api_key_env must merely exist (assembly is
    // fail-closed on missing credentials; no server is contacted).
    // SAFETY: process-global test env, set before any parallel
    // assertion can read it; archive_e2e uses the same variable.
    unsafe { std::env::set_var("KIAN_E2E_UNUSED", "unused") };
    let dir = temp_dir("feature-off");
    let sqlite = dir.join("kian.sqlite");
    let config = write_config(&dir, &sqlite, "");
    let (server, _cfg) = kian_testkit::assemble_file(&config)
        .await
        .expect("assemble");

    // No superagent (and no multiagent limits): the plan is the
    // spawn block's only input, so serve() arms no timer task —
    // no interrupt, no store access.
    assert!(
        !server.child_inactivity_ticker_armed(),
        "feature-off must arm no child inactivity ticker"
    );
}

/// A bootable super-agent config (dead localhost providers, the
/// `superagent_serve.rs` base shape) with `superagent_extra`
/// appended inside the `superagent:` section and `read_model_extra`
/// appended at the top level.
fn write_superagent_config(
    dir: &std::path::Path,
    superagent_extra: &str,
    read_model_extra: &str,
) -> std::path::PathBuf {
    let sqlite = dir.join("kian.sqlite");
    let yaml = format!(
        r#"listen: "127.0.0.1:0"
storage:
  sqlite: "{sqlite}"
agent:
  id: default
  model_slots:
    main:
      provider: mock
      model: mock-model
agents:
  router:
    id: router
    version: 3
    model_slots:
      router:
        provider: mock
        model: mock-router
    tools: ["spawn_worker", "reply", "deliver_structured"]
  worker:
    id: worker
    version: 7
    model_slots:
      main:
        provider: mock
        model: mock-worker
    tools: ["fs_read", "fs_write", "exec"]
superagent:
  router:
    session_id: "11111111-2222-3333-4444-555555555555"
    agent: router
    slot: router
  worker:
    agent: worker
  subscriptions:
    - channel: mock-im
      match: always
      route: router
  channels:
    mock-im:
      type: mock-im
{superagent_extra}{read_model_extra}providers:
  mock:
    base_url: "http://127.0.0.1:9"
    api_key_env: KIAN_E2E_UNUSED
plugins: ["openai-compat", "local-tools", "superagent"]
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
        superagent_extra = superagent_extra,
        read_model_extra = read_model_extra,
    );
    let path = dir.join("kian.yaml");
    std::fs::write(&path, yaml).expect("write kian.yaml");
    path
}

/// R17 C4 acceptance `board_on_with_views_off_publishes_nothing`
/// (pin P3-1, §7.1:741-742): BOTH switches are required. With
/// `read_model.views.enabled: false` the whole maintenance plan is
/// absent — no ticker exists, so nothing (the four views or the
/// task board) can be published, however the board block is set.
#[tokio::test]
async fn board_on_with_views_off_arms_no_view_publication() {
    unsafe { std::env::set_var("KIAN_E2E_UNUSED", "unused") };
    let dir = temp_dir("board-views-off");
    let config = write_superagent_config(
        &dir,
        "  board:\n    enabled: true\n",
        "read_model:\n  views:\n    enabled: false\n",
    );
    let (server, _cfg) = kian_testkit::assemble_file(&config)
        .await
        .expect("assemble");
    assert!(
        !server.views_maintenance_armed(),
        "views off ⇒ no maintenance ticker at all ⇒ nothing publishes"
    );
}

/// The composition the other way (R17 C4, pin P3-1): views on +
/// board on ⇒ the plan carries `board_enabled: true`; board off
/// (the absent-block default) ⇒ the plan still exists for the four
/// views with `board_enabled: false`.
#[tokio::test]
async fn board_switch_composes_into_the_views_plan() {
    unsafe { std::env::set_var("KIAN_E2E_UNUSED", "unused") };
    let dir = temp_dir("board-on");
    let config = write_superagent_config(&dir, "  board:\n    enabled: true\n", "");
    let (server, _cfg) = kian_testkit::assemble_file(&config)
        .await
        .expect("assemble");
    let board_enabled = server.views_plan_board_enabled().expect("views on ⇒ plan");
    assert!(board_enabled, "board on + views on ⇒ board_enabled");

    let dir = temp_dir("board-default");
    let config = write_superagent_config(&dir, "", "");
    let (server, _cfg) = kian_testkit::assemble_file(&config)
        .await
        .expect("assemble");
    let board_enabled = server
        .views_plan_board_enabled()
        .expect("views on ⇒ plan even with the board off");
    assert!(
        !board_enabled,
        "absent board block (the default) ⇒ board off, four views only"
    );
}

/// A superagent config booted through the kernel host has no bundle
/// assembly to run: assembly refuses rather than serve a half-assembled
/// runtime (ADR-113).
#[tokio::test]
async fn a_superagent_config_without_a_bundle_host_is_refused() {
    unsafe { std::env::set_var("KIAN_E2E_UNUSED", "unused") };
    let dir = temp_dir("bundle-refused");
    let path = write_superagent_config(&dir, "", "");
    let config = kian_cli::config::ServeConfig::load(&path).expect("config loads");
    let err = match Server::from_config(config).await {
        Ok(_) => panic!("the kernel host must refuse a superagent config"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("no bundle assembly"),
        "unexpected assembly error: {err}"
    );
}
