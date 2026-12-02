use std::collections::BTreeMap;
use std::sync::Arc;

use futures::future::BoxFuture;
use kian_bundle::job_runtime::JobTriggerAssembly;
use kian_cli::config::ChannelConfig;
use kian_cli::job_config::JobsSection;
use kian_core::events::{Event, EventKind, SCHEMA_VERSION};
use kian_core::model::{Epoch, InputRow, SessionId};
use kian_core::seams::ChannelEvent;
use kian_orchestrator::WakeOutcome;
use kian_store::EventStore;
use kian_store::event_store::AppendGuard;
use kian_superagent::job::outcome::{AttemptOutcome, RunOutcome};
use kian_superagent::job::plan;
use kian_superagent::job::status;
use kian_superagent::job::trigger::{TriggerOccurrence, TriggerSource};
use kian_superagent::provenance::wrap_channel_event;
use kian_superagent::{AdmitReceipt, InboxWriteError, InboxWriter};
use serde_json::{Value, json};
use uuid::Uuid;

struct NoopInbox;

impl InboxWriter for NoopInbox {
    fn admit(
        &self,
        _session: SessionId,
        _payload: Value,
        _idempotency_key: Option<String>,
    ) -> BoxFuture<'static, Result<AdmitReceipt, InboxWriteError>> {
        Box::pin(async { Err(InboxWriteError::Write("unexpected inbox write".into())) })
    }

    fn wake(&self, _session: SessionId) -> WakeOutcome {
        WakeOutcome::Folded
    }
}

fn channels(channel: &str) -> BTreeMap<String, ChannelConfig> {
    let config: ChannelConfig =
        serde_yaml::from_str("type: timer\ntimer:\n  interval_ms: 60000\n").expect("channel");
    BTreeMap::from([(channel.to_string(), config)])
}

fn resolve(yaml: &str, channel: &str) -> kian_cli::job_config::ResolvedJobs {
    let section: JobsSection = serde_yaml::from_str(yaml).expect("jobs parse");
    section
        .resolve(
            &channels(channel),
            &std::collections::BTreeSet::new(),
            chrono::Utc::now(),
        )
        .expect("jobs resolve")
}

async fn append(
    store: &EventStore,
    session: SessionId,
    seq: u64,
    ts: u64,
    kind: EventKind,
    bytes: Value,
) {
    store
        .append(
            session,
            Event {
                seq,
                session,
                epoch: Epoch(1),
                ts,
                kind,
                bytes,
                version: SCHEMA_VERSION,
            },
            AppendGuard {
                epoch: Epoch(1),
                expected_seq: seq,
            },
        )
        .await
        .expect("append");
}

async fn settle_job_run(
    store: &EventStore,
    plan: &kian_superagent::job::plan::JobPlan,
    slot: &str,
    outcome: RunOutcome,
    ts: u64,
) {
    let session = plan::run_session(&plan.id, slot);
    let marker = status::marker_payload(&plan.id, slot, "manual", plan);
    append(store, session, 1, ts, EventKind::SessionCreated, json!({})).await;
    append(
        store,
        session,
        2,
        ts + 1,
        EventKind::InputAdmitted,
        json!({"content": "run", "job": marker}),
    )
    .await;
    let verdict = status::run_verdict_payload(
        Some(&plan::run_id(&plan.id, slot)),
        outcome,
        &plan.digest(),
        &[("run".to_string(), AttemptOutcome::Succeeded)],
        None,
        None,
    );
    append(
        store,
        session,
        3,
        ts + 2,
        EventKind::EvidenceVerdict,
        verdict,
    )
    .await;
}

async fn target_inputs(store: &EventStore, job: &str) -> Vec<status::JobMarker> {
    store
        .input_rows_across_sessions(100)
        .await
        .expect("inputs")
        .into_iter()
        .filter_map(|row| {
            let marker = row.payload.get(status::JOB_KEY)?;
            let marker = status::parse_marker(marker).ok()?;
            (marker.job_id == job).then_some(marker)
        })
        .collect()
}

async fn store() -> (EventStore, std::path::PathBuf) {
    let path = std::env::temp_dir().join(format!("kian-trigger-{}.sqlite", Uuid::new_v4()));
    let store = EventStore::open(&path).await.expect("open store");
    (store, path)
}

fn cleanup(path: &std::path::Path) {
    let _ = std::fs::remove_file(path);
    let _ = std::fs::remove_file(format!("{}-wal", path.display()));
    let _ = std::fs::remove_file(format!("{}-shm", path.display()));
}

#[tokio::test]
async fn parent_trigger_starts_at_settled_head_and_admits_the_next_verdict() {
    let (store, path) = store().await;
    let resolved = resolve(
        r#"
jobs:
  - id: digest
    plan: [{id: fetch, prompt: gather}]
  - id: follow
    plan: [{id: observe, prompt: follow}]
triggers:
  - id: after-digest
    job: follow
    kind: parent
    parent: {job: digest, outcomes: [succeeded]}
"#,
        "mail",
    );
    let source_plan = resolved.catalog.job("digest").unwrap().plan.clone();
    settle_job_run(
        &store,
        &source_plan,
        "manual:BEFORE",
        RunOutcome::Succeeded,
        100,
    )
    .await;
    let catalog = Arc::new(resolved.catalog);
    let runtime = JobTriggerAssembly::new(store.clone(), Arc::new(NoopInbox), channels("mail"));
    assert!(runtime.install(catalog));
    runtime
        .coordinator()
        .initialize()
        .await
        .expect("initialize");
    runtime.coordinator().pass().await;
    assert!(
        target_inputs(&store, "follow").await.is_empty(),
        "a trigger enabled after settlement must not backfill"
    );

    settle_job_run(
        &store,
        &source_plan,
        "manual:AFTER",
        RunOutcome::Succeeded,
        200,
    )
    .await;
    runtime.coordinator().pass().await;
    let admitted = target_inputs(&store, "follow").await;
    assert_eq!(admitted.len(), 1);
    assert_eq!(admitted[0].trigger, "parent");
    let trigger_ref = admitted[0]
        .trigger_ref
        .as_ref()
        .expect("parent trigger_ref");
    assert_eq!(trigger_ref.id, "after-digest");
    assert_eq!(trigger_ref.source, TriggerSource::Parent);
    assert!(matches!(
        &trigger_ref.occurrence,
        TriggerOccurrence::Parent { source_run, verdict_seq: 3 }
            if source_run == "digest@manual:AFTER"
    ));
    cleanup(&path);
}

#[tokio::test]
async fn session_trigger_advances_only_after_the_committed_batch() {
    let (store, path) = store().await;
    let source = SessionId(Uuid::parse_str("99be60b5-c4d7-52ec-8563-6de7b8697856").unwrap());
    let yaml = r#"
jobs:
  - id: follow
    plan: [{id: observe, prompt: follow}]
triggers:
  - id: follow-source
    job: follow
    kind: event
    event:
      source: session
      session: "99be60b5-c4d7-52ec-8563-6de7b8697856"
      kinds: [turn/start]
"#;
    let resolved = resolve(yaml, "mail");
    append(&store, source, 1, 10, EventKind::SessionCreated, json!({})).await;
    let runtime = JobTriggerAssembly::new(store.clone(), Arc::new(NoopInbox), channels("mail"));
    assert!(runtime.install(Arc::new(resolved.catalog)));
    runtime
        .coordinator()
        .initialize()
        .await
        .expect("initialize");
    append(
        &store,
        source,
        2,
        20,
        EventKind::TurnStart,
        json!({"iteration": 1}),
    )
    .await;
    runtime.coordinator().pass().await;
    let admitted = target_inputs(&store, "follow").await;
    assert_eq!(admitted.len(), 1);
    let trigger_ref = admitted[0].trigger_ref.as_ref().unwrap();
    assert_eq!(trigger_ref.source, TriggerSource::Session);
    assert!(matches!(
        &trigger_ref.occurrence,
        TriggerOccurrence::Session { session, seq: 2 } if *session == source
    ));
    runtime.coordinator().pass().await;
    assert_eq!(target_inputs(&store, "follow").await.len(), 1);
    cleanup(&path);
}

#[tokio::test]
async fn channel_trigger_observes_durable_subscription_occurrence_once() {
    let (store, path) = store().await;
    let resolved = resolve(
        r#"
jobs:
  - id: follow
    plan: [{id: observe, prompt: follow}]
triggers:
  - id: follow-main
    job: follow
    kind: event
    event:
      source: channel
      channel: mail
      match: {topic: main}
"#,
        "mail",
    );
    let runtime = JobTriggerAssembly::new(store.clone(), Arc::new(NoopInbox), channels("mail"));
    assert!(runtime.install(Arc::new(resolved.catalog)));
    runtime
        .coordinator()
        .initialize()
        .await
        .expect("initialize");
    let event = ChannelEvent {
        channel: "mail".to_string(),
        event_id: "evt-1".to_string(),
        topic: Some("main".to_string()),
        sender: None,
        group: None,
        payload: json!({"text": "hello"}),
        ts_ms: 10,
    };
    runtime.coordinator().observe_channel(&event).await;
    assert_eq!(target_inputs(&store, "follow").await.len(), 1);
    let inbox = SessionId::new();
    let row = InputRow {
        id: Uuid::new_v4(),
        session: inbox,
        payload: wrap_channel_event(&event),
        admitted_at: 10,
        eligible_at: 10,
        idempotency_key: Some("chan:mail:evt-1".to_string()),
    };
    store.admit(row.clone()).await.expect("channel admit");
    store.admit(row).await.expect("channel redelivery");
    runtime.coordinator().pass().await;
    runtime.coordinator().pass().await;
    let admitted = target_inputs(&store, "follow").await;
    assert_eq!(admitted.len(), 1);
    let trigger_ref = admitted[0].trigger_ref.as_ref().unwrap();
    assert_eq!(trigger_ref.source, TriggerSource::Channel);
    assert!(matches!(
        &trigger_ref.occurrence,
        TriggerOccurrence::Channel { channel, event_id }
            if channel == "mail" && event_id == "evt-1"
    ));

    let empty_event = ChannelEvent {
        event_id: String::new(),
        ..event
    };
    store
        .admit(InputRow {
            id: Uuid::new_v4(),
            session: SessionId::new(),
            payload: wrap_channel_event(&empty_event),
            admitted_at: 20,
            eligible_at: 20,
            idempotency_key: Some("chan:mail:".to_string()),
        })
        .await
        .expect("empty-id channel row");
    let report = runtime.coordinator().pass().await;
    assert!(
        report
            .audits
            .iter()
            .any(|audit| audit.outcome == "invalid_occurrence")
    );
    assert_eq!(target_inputs(&store, "follow").await.len(), 1);
    cleanup(&path);
}

#[tokio::test]
async fn session_cycle_refusal_is_audited_and_does_not_wedge_the_cursor() {
    let (store, path) = store().await;
    let source_session = plan::run_session("self-trigger", "manual:SOURCE");
    let yaml = format!(
        r#"
jobs:
  - id: self-trigger
    plan: [{{id: observe, prompt: observe}}]
triggers:
  - id: from-self
    job: self-trigger
    kind: event
    event:
      source: session
      session: "{}"
      kinds: [turn/start]
"#,
        source_session.0
    );
    let resolved = resolve(&yaml, "mail");
    let source_plan = resolved.catalog.job("self-trigger").unwrap().plan.clone();
    settle_job_run(
        &store,
        &source_plan,
        "manual:SOURCE",
        RunOutcome::Succeeded,
        10,
    )
    .await;
    let runtime = JobTriggerAssembly::new(store.clone(), Arc::new(NoopInbox), channels("mail"));
    assert!(runtime.install(Arc::new(resolved.catalog)));
    runtime
        .coordinator()
        .initialize()
        .await
        .expect("initialize");
    append(
        &store,
        source_session,
        4,
        20,
        EventKind::TurnStart,
        json!({"iteration": 2}),
    )
    .await;
    let report = runtime.coordinator().pass().await;
    assert!(
        report
            .audits
            .iter()
            .any(|audit| audit.outcome == "event_trigger_cycle")
    );
    let triggered = target_inputs(&store, "self-trigger")
        .await
        .into_iter()
        .filter(|marker| marker.trigger == "event")
        .count();
    assert_eq!(triggered, 0);
    runtime.coordinator().pass().await;
    assert_eq!(
        target_inputs(&store, "self-trigger")
            .await
            .into_iter()
            .filter(|marker| marker.trigger == "event")
            .count(),
        0
    );
    cleanup(&path);
}
