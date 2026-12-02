use std::path::{Path, PathBuf};

use kian_bundle::job_cli::{JobCliError, JobCommand};
use kian_store::EventStore;
use kian_superagent::job::plan;
use serde_json::Value;

struct Temp(PathBuf);

impl Temp {
    fn new(name: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("kian-inline-{name}-{}", uuid::Uuid::new_v4()));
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

fn write_config(dir: &Path) -> PathBuf {
    let sqlite = dir.join("events.sqlite");
    let yaml = format!(
        r#"listen: "127.0.0.1:0"
storage:
  sqlite: "{}"
agent:
  id: inline-agent
  model_slots:
    main: {{provider: mock, model: mock-model}}
  tools: []
providers:
  mock:
    base_url: "http://127.0.0.1:1"
    api_key_env: KIAN_INLINE_KEY
tools:
  root: "{}"
  exec_timeout_ms: 30000
recovery:
  budget:
    tokens: 16
    wall_clock_ms: 300000
    retry_cost_tokens: 1
  rules:
    - class: unknown
      action: fail
"#,
        sqlite.display(),
        dir.display(),
    );
    let path = dir.join("kian.yaml");
    std::fs::write(&path, yaml).expect("write config");
    path
}

fn run_command(job: &str, plan: &Path, slot: &str, config: &Path) -> JobCommand {
    JobCommand::RunInline {
        job: job.to_string(),
        plan: plan.to_path_buf(),
        slot: Some(slot.to_string()),
        pack: None,
        base: None,
        force: false,
        config: config.to_path_buf(),
        json: true,
    }
}

#[tokio::test]
async fn inline_plan_admits_one_durable_row_and_conflicts_on_a_different_frozen_plan() {
    let temp = Temp::new("admission");
    let config = write_config(temp.path());
    let plan_file = temp.path().join("plan.yaml");
    std::fs::write(
        &plan_file,
        r#"id: adhoc
steps:
  - id: gather
    prompt: gather the facts
"#,
    )
    .expect("write inline plan");
    let slot = "manual:INLINE";
    let output = kian_bundle::job_cli::execute(&run_command("adhoc", &plan_file, slot, &config))
        .await
        .expect("inline admission");
    let output: Value = serde_json::from_str(&output).expect("JSON output");
    assert_eq!(output["run_id"], format!("adhoc@{slot}"));
    assert_eq!(output["state"], "admitted");
    assert_eq!(output["deduplicated"], false);

    let store = EventStore::open_read_only(temp.path().join("events.sqlite"))
        .await
        .expect("open store");
    let rows = store
        .input_rows(plan::run_session("adhoc", slot))
        .await
        .expect("input rows");
    assert_eq!(rows.len(), 1);
    let marker = &rows[0].payload["job"];
    assert_eq!(marker["plan_source"], "inline");
    assert_eq!(marker["plan_author"], "operator");
    assert_eq!(marker["trigger"], "manual");
    assert_eq!(marker["plan"]["id"], "adhoc");
    assert_eq!(
        marker["plan_digest"],
        kian_superagent::job::plan::digest_json(&marker["plan"])
    );

    let replay = kian_bundle::job_cli::execute(&run_command("adhoc", &plan_file, slot, &config))
        .await
        .expect("idempotent replay");
    let replay: Value = serde_json::from_str(&replay).expect("JSON output");
    assert_eq!(replay["deduplicated"], true);

    std::fs::write(
        &plan_file,
        r#"id: adhoc
steps:
  - id: gather
    prompt: gather different facts
"#,
    )
    .expect("rewrite inline plan");
    let conflict = kian_bundle::job_cli::execute(&run_command("adhoc", &plan_file, slot, &config))
        .await
        .expect_err("the same slot cannot change its frozen identity");
    assert!(matches!(conflict, JobCliError::Refused(_)), "{conflict:?}");
    assert!(
        conflict.message().contains("run_identity_conflict"),
        "{conflict:?}"
    );
    assert_eq!(
        store
            .input_rows(plan::run_session("adhoc", slot))
            .await
            .expect("input rows")
            .len(),
        1
    );
}

#[tokio::test]
async fn inline_refusals_precede_storage_writes() {
    let temp = Temp::new("refusal");
    let config = write_config(temp.path());
    for (name, body, expected) in [
        (
            "mismatch.yaml",
            "id: other\nsteps: [{id: gather, prompt: gather}]\n",
            "byte-for-byte",
        ),
        (
            "trigger.yml",
            "id: adhoc\ntriggers: [{kind: cron}]\nsteps: [{id: gather, prompt: gather}]\n",
            ".triggers",
        ),
        (
            "secret.yml",
            "id: adhoc\nsteps: [{id: gather, prompt: 'ghp_abcdefghijklmnopqrstu'}]\n",
            "secret-shaped literal",
        ),
        (
            "multiple.yml",
            "id: adhoc\nsteps: [{id: gather, prompt: gather}]\n---\nid: adhoc\nsteps: [{id: other, prompt: other}]\n",
            "exactly one YAML document",
        ),
    ] {
        let plan_file = temp.path().join(name);
        std::fs::write(&plan_file, body).expect("write refusal plan");
        let error = kian_bundle::job_cli::execute(&run_command(
            "adhoc",
            &plan_file,
            "manual:REFUSED",
            &config,
        ))
        .await
        .expect_err("the plan is refused");
        assert!(error.message().contains(expected), "{name}: {error:?}");
        assert!(
            !temp.path().join("events.sqlite").exists(),
            "{name} opened storage before refusing"
        );
    }
}
