//! The `jobs:` section (JOB-MODEL §7): declaration, validation and
//! lowering.
//!
//! Three lists, three authorities:
//!
//! - `jobs.jobs` declares a **plan** (a frozen `JobPlan`,
//!   `crates/kian-superagent/src/job/plan.rs`) and its limits. A job
//!   carries no trigger and holds no state.
//! - `jobs.triggers` names a job and a wall-clock expression. Each one
//!   is **lowered at load** into the existing cron runtime vector as a
//!   `CronRuntimeSchedule` whose target is the runtime-only
//!   `CronTarget::Job { job }` (§7.1a): one scheduler, one cursor, one
//!   claim table, no second timer.
//! - `jobs.alerts` names a job and an independent channel. Each entry
//!   becomes a synthetic deliver-only job `alert:<id>` (§13.3), admitted
//!   by the failing conductor, never by a timer.
//!
//! Everything here is load-time: parsing, the config-context half of the
//! V-rules (§7.4), and the frozen value a trigger embeds in its input row
//! (§5.2). The conductor never consults this module's config types; it reads
//! the frozen plan back out of its own stream.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use futures::future::BoxFuture;
use kian_core::model::{InputRow, SessionId};
use kian_store::EventStore;
use kian_superagent::job::plan::{
    JobCheck, JobLimits, JobPlan, StepAction, StepPlan, declared_run_dependency_cycle,
    validate_plan,
};
use kian_superagent::job::trigger::{
    EventTriggerDef, JobTrigger, ParentTrigger, ParentTriggerDef, TriggerReference,
    valid_session_kind,
};
use kian_superagent::router::{
    JobPlanAdmissionRequest, JobPlanAdmissionStore, JobPlanContextCheck, JobPlanContextIssue,
    JobPlanInboxReceipt, JobPlanSource, RouterJobPlanAdmitter, RouterJobPlanReceipt,
    RouterJobPlanRequest, admit_job_plan, prepare_job_plan_admission,
    prepare_job_plan_admission_with_trigger_ref,
};
use kian_superagent::rules::RuleMatcher;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::config::{
    ChannelConfig, ConfigError, CronCatchUpDef, CronOverlap, CronRuntimeSchedule, CronTarget,
    DEFAULT_CRON_COALESCE_MS, DEFAULT_CRON_MAX_CONCURRENT, DEFAULT_CRON_TIMEOUT_MS,
};

/// The longest job or trigger id (§7.4 V1: the worker-capability shape).
pub const JOB_ID_MAX_LEN: usize = 64;

/// The trigger kind recorded in a run's marker (§6) for a wall-clock firing.
pub const TRIGGER_CRON: &str = "cron";
/// A run admitted by `kian job run`.
pub const TRIGGER_MANUAL: &str = "manual";
/// A run admitted by a failing conductor (§13.3).
pub const TRIGGER_ALERT: &str = "alert";

/// The `jobs:` section (§7.1).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobsSection {
    /// Declared plans, in declaration order.
    #[serde(default)]
    pub jobs: Vec<JobDef>,
    /// Wall-clock triggers, lowered into the cron runtime vector.
    #[serde(default)]
    pub triggers: Vec<JobTriggerDef>,
    /// Failure alerts, one synthetic deliver-only job each.
    #[serde(default)]
    pub alerts: Vec<JobAlertDef>,
}

impl JobsSection {
    /// Whether the section declares nothing at all (feature-off: no catalog
    /// is mounted and no cron schedule is lowered).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.jobs.is_empty() && self.triggers.is_empty() && self.alerts.is_empty()
    }
}

/// One declared job (§7.1): a plan plus its limits, and nothing else.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobDef {
    /// The job id (§7.4 V1).
    pub id: String,
    /// Run-wide limits and defaults (§7.1).
    #[serde(default)]
    pub limits: JobLimits,
    /// The steps, in declaration order (the dispatch order, §8.2).
    pub plan: Vec<StepPlan>,
}

/// One configured trigger (§7.1a).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobTriggerDef {
    /// The schedule id — the durable cursor key. Defaults to the job id, so
    /// v1's one allowed trigger needs no extra key unless the job id also
    /// needs a schedule-shaped alias (§7.4 V2/V15).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// The job this trigger fires.
    pub job: String,
    /// The trigger kind; absent means `cron`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// The cron expression (§7.4 V13: the cron contract's grammar).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expr: Option<String>,
    /// A channel or session event trigger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<EventTriggerDef>,
    /// A committed source-run verdict trigger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<ParentTriggerDef>,
    /// The IANA timezone; absent = the host timezone frozen at load.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tz: Option<String>,
    /// Whether the trigger is armed; absent = true.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    /// Misfire policy; the cron contract's values only (§7.4 V13).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catch_up: Option<CronCatchUpDef>,
    /// Overlap policy; v1 accepts `skip` only (§7.4 V15).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlap: Option<CronOverlap>,
    /// Lateness honored by `catch_up: latest`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coalesce_ms: Option<u64>,
    /// Firings of this trigger allowed in flight at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent: Option<u32>,
}

/// One failure alert (§13.3).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobAlertDef {
    /// The alert id; the synthetic job is `alert:<id>`.
    pub id: String,
    /// The job whose failure triggers this alert (§7.4 V12/V20).
    pub on_failure_of: String,
    /// The delivery channel; must differ from every deliver channel of the
    /// alerted job (§7.4 V12).
    pub channel: String,
    /// The adapter-specific target, exactly as the adapter receives it.
    #[serde(default)]
    pub target: Value,
}

/// One resolved job: the frozen plan, its digest, and the trigger ids that
/// fire it (§7.3).
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedJob {
    /// The job id.
    pub id: String,
    /// The plan, exactly as declared (frozen per run at admit, §5.2).
    pub plan: JobPlan,
    /// `sha256:` + hex of the plan's canonical bytes (§6).
    pub digest: String,
    /// The ids of this job's triggers, in declaration order.
    pub triggers: Vec<String>,
}

/// One resolved alert (§13.3): a synthetic deliver-only job.
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedAlert {
    /// The alert id; the synthetic job is `alert:<id>`.
    pub id: String,
    /// The job whose failure admits this alert.
    pub on_failure_of: String,
    /// The delivery channel.
    pub channel: String,
    /// The adapter-specific target.
    pub target: Value,
}

impl ResolvedAlert {
    /// The synthetic job id a failing run of `on_failure_of` admits
    /// (§13.3).
    #[must_use]
    pub fn job_id(&self) -> String {
        format!("alert:{}", self.id)
    }
}

/// One run admission: everything a trigger needs to write the run's first
/// input row (§5.2) without consulting the config again.
#[derive(Debug, Clone, PartialEq)]
pub struct JobAdmission {
    /// `{job_id}@{slot_token}` (§3, §6).
    pub run_id: String,
    /// The run's session, derived from the job id and the slot (§6).
    pub session: kian_core::model::SessionId,
    /// The slot token this run occupies.
    pub slot: String,
    /// `cron` | `manual` | `alert` | `parent` | `event`.
    pub trigger: String,
    /// The inbox idempotency key (`kian:job:run:{run_id}`).
    pub key: String,
    /// The human-readable content line. Never authority (§5.2).
    pub content: String,
    /// The additive `job` payload: the frozen plan and its digest.
    pub marker: Value,
}

/// The jobs a server can admit and the alerts it can fire (§7.1).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct JobCatalog {
    jobs: BTreeMap<String, ResolvedJob>,
    alerts: BTreeMap<String, Vec<ResolvedAlert>>,
    triggers: Vec<JobTrigger>,
}

impl JobCatalog {
    /// Build a catalog from already-resolved parts.
    #[must_use]
    pub fn new(
        jobs: BTreeMap<String, ResolvedJob>,
        alerts: BTreeMap<String, Vec<ResolvedAlert>>,
    ) -> Self {
        Self {
            jobs,
            alerts,
            triggers: Vec::new(),
        }
    }

    /// Attach the configured parent/event triggers.
    #[must_use]
    pub fn with_triggers(mut self, triggers: Vec<JobTrigger>) -> Self {
        self.triggers = triggers;
        self
    }

    /// Whether the catalog declares no job (feature-off).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.jobs.is_empty()
    }

    /// How many jobs are declared.
    #[must_use]
    pub fn len(&self) -> usize {
        self.jobs.len()
    }

    /// The job with this id.
    #[must_use]
    pub fn job(&self, id: &str) -> Option<&ResolvedJob> {
        self.jobs.get(id)
    }

    /// Every job, in id order.
    pub fn iter(&self) -> impl Iterator<Item = &ResolvedJob> {
        self.jobs.values()
    }

    /// The alerts armed for a job, in declaration order.
    #[must_use]
    pub fn alerts_for(&self, job: &str) -> &[ResolvedAlert] {
        self.alerts.get(job).map_or(&[], Vec::as_slice)
    }

    /// Every alert, flattened, in declaration order per job.
    pub fn alerts(&self) -> impl Iterator<Item = &ResolvedAlert> {
        self.alerts.values().flatten()
    }

    /// Every configured parent/event trigger, in declaration order.
    pub fn triggers(&self) -> &[JobTrigger] {
        &self.triggers
    }

    /// Everything a trigger needs to admit one run of `job` in
    /// `slot` (§5.2).
    ///
    /// `None` when the job is not declared: a scheduler holding a
    /// stale in-memory catalog must refuse the firing, not invent a plan.
    #[must_use]
    pub fn admission(&self, job: &str, slot: &str, trigger: &str) -> Option<JobAdmission> {
        self.admission_inner(job, slot, trigger, None)
    }

    /// The event/parent-triggered admission through the same plan primitive.
    #[must_use]
    pub fn admission_with_trigger_ref(
        &self,
        job: &str,
        trigger: &str,
        trigger_ref: &TriggerReference,
    ) -> Option<JobAdmission> {
        self.admission_inner(job, &trigger_ref.slot(), trigger, Some(trigger_ref))
    }

    fn admission_inner(
        &self,
        job: &str,
        slot: &str,
        trigger: &str,
        trigger_ref: Option<&TriggerReference>,
    ) -> Option<JobAdmission> {
        let resolved = self.jobs.get(job)?;
        let no_context = |_: &JobPlan| Vec::<JobPlanContextIssue>::new();
        let request = JobPlanAdmissionRequest {
            candidate: resolved.plan.frozen_json(),
            requested_job: job.to_string(),
            slot: slot.to_string(),
            trigger: trigger.to_string(),
            source: JobPlanSource::Config,
            selfdev: None,
            path: "superagent.jobs".to_string(),
        };
        let prepared = match trigger_ref {
            Some(trigger_ref) => {
                prepare_job_plan_admission_with_trigger_ref(&request, &no_context, trigger_ref)
            }
            None => prepare_job_plan_admission(&request, &no_context),
        }
        .ok()?;
        Some(JobAdmission {
            session: prepared.session,
            key: prepared.key,
            content: admission_content(job, slot, trigger),
            marker: prepared.marker,
            run_id: prepared.run_id,
            slot: slot.to_string(),
            trigger: trigger.to_string(),
        })
    }

    /// The synthetic deliver-only plan for one alert (§13.3).
    #[must_use]
    pub fn alert_plan(&self, alert: &ResolvedAlert, facts: &AlertFacts<'_>) -> JobPlan {
        alert_plan(alert, facts)
    }
}

/// The run's content line (§5.2). Informational only: the conductor derives
/// everything from the `job` marker, never from this text.
#[must_use]
pub fn admission_content(job: &str, slot: &str, trigger: &str) -> String {
    format!("Run job \"{job}\" for slot {slot} ({trigger}).")
}

/// What an alert tells the operator (§13.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AlertFacts<'a> {
    /// The failed run id.
    pub failed_run: &'a str,
    /// The run outcome (`failed` | `unverified` | `cancelled`).
    pub outcome: &'a str,
    /// The step that failed, when one did.
    pub failed_step: Option<&'a str>,
    /// The reason, when one is known.
    pub detail: Option<&'a str>,
}

/// The alert body. Deterministic: the same facts produce the same bytes, so
/// a re-admitted alert (same idempotency key) is the same message.
#[must_use]
pub fn alert_content(facts: &AlertFacts<'_>) -> String {
    let mut lines = vec![format!(
        "[kian-alert] run {} ended {}.",
        facts.failed_run, facts.outcome
    )];
    if let Some(step) = facts.failed_step {
        lines.push(format!("step: {step}"));
    }
    if let Some(detail) = facts.detail {
        lines.push(format!("reason: {detail}"));
    }
    lines.push(format!("inspect: kian job status {}", facts.failed_run));
    lines.join("\n")
}

/// The synthetic deliver-only plan of one alert (§13.3): one `deliver`
/// step named `notify`, whose only evidence is the delivery receipt.
#[must_use]
pub fn alert_plan(alert: &ResolvedAlert, facts: &AlertFacts<'_>) -> JobPlan {
    let step = StepPlan {
        id: "notify".to_string(),
        action: StepAction::Deliver,
        prompt: None,
        requires: Vec::new(),
        pin: None,
        allow_offline: false,
        prefer: Vec::new(),
        depends_on: Vec::new(),
        depends_on_runs: Vec::new(),
        inputs: Vec::new(),
        produces: None,
        output_schema: None,
        timeout_ms: kian_superagent::job::plan::DEFAULT_STEP_TIMEOUT_MS,
        retries: 0,
        effect: kian_superagent::job::plan::Effect::Write,
        idempotent: false,
        verify: vec![JobCheck::DeliveryReceipt {
            channel: alert.channel.clone(),
            target: alert.target.clone(),
        }],
        on_failure: kian_superagent::job::plan::OnFailure::Halt,
        optional: false,
        channel: Some(alert.channel.clone()),
        target: Some(alert.target.clone()),
        content: Some(kian_superagent::job::plan::DeliverContent {
            text: Some(alert_content(facts)),
            from_artifact: None,
        }),
        publish: None,
    };
    let plan = JobPlan {
        id: alert.job_id(),
        limits: JobLimits::default(),
        steps: vec![step],
    };
    debug_assert!(
        validate_plan(&plan).is_empty(),
        "the synthetic alert plan must satisfy the plan rules: {:?}",
        validate_plan(&plan)
    );
    plan
}

/// A resolved `jobs:` section: the cron schedules its triggers lowered
/// into, plus the catalog the dispatcher and the manual CLI admit from.
#[derive(Debug, Clone, Default)]
pub struct ResolvedJobs {
    /// The lowered triggers, in declaration order. Merged into the cron
    /// runtime vector by the assembly (one scheduler, §7.1a).
    pub schedules: Vec<CronRuntimeSchedule>,
    /// The plans and alerts a run can be admitted from.
    pub catalog: JobCatalog,
}

impl ResolvedJobs {
    /// An empty result: no jobs, no lowered schedules (feature-off).
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    /// Whether the section resolved to nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.schedules.is_empty() && self.catalog.is_empty()
    }
}

/// Is `id` a legal schedule id, i.e. can it key a durable cursor
/// (§7.4 V1/V2: the lowered trigger id must be a cron schedule id)?
fn is_cron_shaped(id: &str) -> bool {
    let mut chars = id.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    // Mirrors crate::config::is_valid_cron_id: the trigger id keys the
    // durable cursor, so it must satisfy the cron schedule-id grammar.
    (first.is_ascii_lowercase() || first.is_ascii_digit())
        && id.len() <= 64
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '-')
}

fn parent_job_cycle(triggers: &[JobTrigger], declared: &BTreeSet<&str>) -> Option<Vec<String>> {
    let mut edges: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for trigger in triggers {
        let JobTrigger::Parent { job, parent, .. } = trigger else {
            continue;
        };
        if declared.contains(job.as_str()) && declared.contains(parent.job.as_str()) {
            edges.entry(job).or_default().push(&parent.job);
        }
    }
    fn visit<'a>(
        node: &'a str,
        edges: &BTreeMap<&'a str, Vec<&'a str>>,
        visiting: &mut Vec<&'a str>,
        done: &mut BTreeSet<&'a str>,
    ) -> Option<Vec<String>> {
        if let Some(start) = visiting.iter().position(|candidate| *candidate == node) {
            let mut cycle: Vec<String> = visiting[start..]
                .iter()
                .map(|node| (*node).to_string())
                .collect();
            cycle.push(node.to_string());
            return Some(cycle);
        }
        if done.contains(node) {
            return None;
        }
        visiting.push(node);
        if let Some(next) = edges.get(node) {
            for child in next {
                if let Some(cycle) = visit(child, edges, visiting, done) {
                    return Some(cycle);
                }
            }
        }
        visiting.pop();
        done.insert(node);
        None
    }

    let mut visiting = Vec::new();
    let mut done = BTreeSet::new();
    for node in edges.keys().copied() {
        if let Some(cycle) = visit(node, &edges, &mut visiting, &mut done) {
            return Some(cycle);
        }
    }
    None
}

/// Is `target` a shape a channel adapter accepts (§13.2: an object or a
/// string, never null/empty)?
fn is_deliver_target(target: &Value) -> bool {
    match target {
        Value::Object(map) => !map.is_empty(),
        Value::String(text) => !text.trim().is_empty(),
        _ => false,
    }
}

fn validate_channel_target(channel: &ChannelConfig, target: &Value) -> Result<(), String> {
    match channel.channel_type.as_str() {
        kian_superagent::IMESSAGE_CHANNEL_TYPE => nonempty_string_field(target, "handle")
            .map(|_| ())
            .ok_or_else(|| "imessage requires {\"handle\": \"<recipient>\"}".to_string()),
        kian_superagent::WECHAT_CHANNEL_TYPE => nonempty_string_field(target, "user_id")
            .map(|_| ())
            .ok_or_else(|| "wechat requires {\"user_id\": \"<recipient>\"}".to_string()),
        kian_superagent::LARK_CHANNEL_TYPE => {
            let object = target
                .as_object()
                .ok_or_else(|| "lark requires an object target".to_string())?;
            let ids = ["chat_id", "open_id", "union_id", "user_id", "email"]
                .into_iter()
                .filter(|key| {
                    object
                        .get(*key)
                        .and_then(Value::as_str)
                        .is_some_and(|value| !value.trim().is_empty())
                })
                .count();
            if ids == 1 {
                Ok(())
            } else {
                Err(
                    "lark requires exactly one non-empty receive id: chat_id | open_id | union_id | user_id | email"
                        .to_string(),
                )
            }
        }
        _ if is_deliver_target(target) => Ok(()),
        _ => Err("target must be a non-empty object or string".to_string()),
    }
}

fn nonempty_string_field<'a>(target: &'a Value, key: &str) -> Option<&'a str> {
    target
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
}

/// The config-context half of V16: every deliver target must resolve through
/// the declared channel registry. The shared admission primitive owns this
/// callback for config, inline and Router plans.
#[must_use]
pub fn job_plan_context_check(
    channels: BTreeMap<String, ChannelConfig>,
) -> Arc<JobPlanContextCheck> {
    Arc::new(move |plan| {
        let mut issues = Vec::new();
        for (index, step) in plan.steps.iter().enumerate() {
            let Some(spec) = step.deliver() else {
                continue;
            };
            if let Some(channel) = channels.get(spec.channel) {
                if let Err(detail) = validate_channel_target(channel, spec.target) {
                    issues.push(JobPlanContextIssue {
                        path: format!("steps[{index}]"),
                        message: format!(
                            "target is invalid for channel `{}`: {detail} (V16)",
                            spec.channel
                        ),
                    });
                }
            } else {
                issues.push(JobPlanContextIssue {
                    path: format!("steps[{index}]"),
                    message: format!(
                        "channel `{}` is not declared in superagent.channels (V16)",
                        spec.channel
                    ),
                });
            }
        }
        issues
    })
}

/// The real event-store adapter behind the shared admission primitive.
pub struct StoreJobAdmission {
    store: EventStore,
    wake: Option<Arc<dyn Fn(SessionId) + Send + Sync>>,
}

impl StoreJobAdmission {
    /// Wraps the store. `wake` is advisory and runs only after a fresh row.
    #[must_use]
    pub fn new(store: EventStore, wake: Option<Arc<dyn Fn(SessionId) + Send + Sync>>) -> Arc<Self> {
        Arc::new(Self { store, wake })
    }
}

impl JobPlanAdmissionStore for StoreJobAdmission {
    fn read_stream(
        &self,
        session: SessionId,
    ) -> BoxFuture<'static, Result<Vec<kian_core::events::Event>, String>> {
        let store = self.store.clone();
        Box::pin(async move {
            store
                .rebuild(session)
                .await
                .map_err(|error| error.to_string())
        })
    }

    fn read_inputs(&self, session: SessionId) -> BoxFuture<'static, Result<Vec<Value>, String>> {
        let store = self.store.clone();
        Box::pin(async move {
            store
                .input_rows(session)
                .await
                .map(|rows| rows.into_iter().map(|row| row.payload).collect())
                .map_err(|error| error.to_string())
        })
    }

    fn admit(
        &self,
        session: SessionId,
        payload: Value,
        idempotency_key: String,
    ) -> BoxFuture<'static, Result<JobPlanInboxReceipt, String>> {
        let store = self.store.clone();
        Box::pin(async move {
            let now = u64::try_from(chrono::Utc::now().timestamp_millis()).unwrap_or(0);
            let admitted = store
                .admit(InputRow {
                    id: uuid::Uuid::new_v4(),
                    session,
                    payload,
                    admitted_at: now,
                    eligible_at: now,
                    idempotency_key: Some(idempotency_key),
                })
                .await
                .map_err(|error| error.to_string())?;
            Ok(JobPlanInboxReceipt {
                deduplicated: admitted.deduplicated,
                payload: admitted.input.payload,
            })
        })
    }

    fn wake(&self, session: SessionId) {
        if let Some(wake) = &self.wake {
            wake(session);
        }
    }
}

/// Assembly's Router adapter over the one shared admission primitive.
pub struct StoreJobAdmitter {
    store: Arc<dyn JobPlanAdmissionStore>,
    context_check: Arc<JobPlanContextCheck>,
}

impl StoreJobAdmitter {
    /// Builds the adapter used by the Router's `run_job` tool.
    #[must_use]
    pub fn new(
        store: Arc<dyn JobPlanAdmissionStore>,
        context_check: Arc<JobPlanContextCheck>,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            context_check,
        })
    }
}

impl RouterJobPlanAdmitter for StoreJobAdmitter {
    fn admit(
        &self,
        request: RouterJobPlanRequest,
    ) -> BoxFuture<'static, Result<RouterJobPlanReceipt, String>> {
        let store = Arc::clone(&self.store);
        let context_check = Arc::clone(&self.context_check);
        Box::pin(async move {
            let receipt = admit_job_plan(
                store.as_ref(),
                JobPlanAdmissionRequest {
                    candidate: request.plan,
                    requested_job: request.job,
                    slot: request.slot,
                    trigger: TRIGGER_MANUAL.to_string(),
                    source: JobPlanSource::Router(request.router_session),
                    selfdev: None,
                    path: "run_job.plan".to_string(),
                },
                context_check.as_ref(),
            )
            .await
            .map_err(|error| error.to_string())?;
            Ok(RouterJobPlanReceipt {
                run_id: receipt.run_id,
                session: receipt.session,
                plan_digest: receipt.plan_digest,
                deduplicated: receipt.deduplicated,
            })
        })
    }
}

/// Read one inline YAML document. JSON is accepted because it is a YAML
/// subset. The file is read exactly once and never consulted after admission.
pub fn read_inline_plan(path: &Path) -> Result<Value, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| format!("--plan {}: read failed: {error}", path.display()))?;
    let mut documents = serde_yaml::Deserializer::from_str(&text);
    let Some(document) = documents.next() else {
        return Err(format!(
            "--plan {}: an inline plan must contain exactly one YAML document",
            path.display()
        ));
    };
    let value = serde_yaml::Value::deserialize(document)
        .map_err(|error| format!("--plan {}: invalid YAML: {error}", path.display()))?;
    if documents.next().is_some() {
        return Err(format!(
            "--plan {}: an inline plan must contain exactly one YAML document",
            path.display()
        ));
    }
    serde_json::to_value(value).map_err(|error| {
        format!(
            "--plan {}: YAML-to-JSON conversion failed: {error}",
            path.display()
        )
    })
}

impl JobsSection {
    /// Resolves the section: validates every declaration and lowers each
    /// trigger into the cron runtime vector (§7.1a), fail-closed on every
    /// degenerate field.
    ///
    /// `taken` is the set of schedule ids already claimed by
    /// `superagent.cron.schedules`, so a trigger can never shadow an
    /// operator's cron schedule (§7.4 V2). `channels` is the declared
    /// channel registry: a deliver step or an alert naming an undeclared
    /// channel refuses at load (§7.4 V12/V16).
    ///
    /// All declaration errors are collected and reported together, each
    /// naming its path and id, exactly like
    /// [`CronSection::to_runtime`](crate::config::CronSection::to_runtime).
    pub fn resolve(
        &self,
        channels: &BTreeMap<String, ChannelConfig>,
        taken: &BTreeSet<String>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<ResolvedJobs, ConfigError> {
        let (host_tz, host_name) = crate::config::host_timezone();
        let mut errors: Vec<String> = Vec::new();

        // ---- jobs (§7.2, plan-local rules + the config half) ----
        let mut jobs: BTreeMap<String, ResolvedJob> = BTreeMap::new();
        let context_check = job_plan_context_check(channels.clone());
        for (i, def) in self.jobs.iter().enumerate() {
            let mut messages: Vec<String> = Vec::new();
            if !kian_core::worker::valid_capability_name(&def.id) {
                messages.push(
                    "id must match [a-z0-9][a-z0-9._-]{0,63} (V1: the capability-name shape)"
                        .to_string(),
                );
            } else if def.id.starts_with("alert.") {
                messages.push(
                    "job ids may not use the `alert.` prefix, which is reserved for synthetic alert jobs (V31)"
                        .to_string(),
                );
            } else if jobs.contains_key(&def.id) {
                messages.push("duplicate job id (V2: a job id is unique)".to_string());
            }
            let candidate = serde_json::json!({
                "id": def.id,
                "limits": def.limits,
                "steps": def.plan,
            });
            let prepared = prepare_job_plan_admission(
                &JobPlanAdmissionRequest {
                    candidate,
                    requested_job: def.id.clone(),
                    slot: "<slot>".to_string(),
                    trigger: TRIGGER_CRON.to_string(),
                    source: JobPlanSource::Config,
                    selfdev: None,
                    path: "plan".to_string(),
                },
                context_check.as_ref(),
            );
            let prepared = match prepared {
                Ok(prepared) => Some(prepared),
                Err(error) => {
                    messages.push(error.to_string());
                    None
                }
            };
            let before = errors.len();
            errors.extend(
                messages
                    .into_iter()
                    .map(|m| format!("superagent.jobs.jobs[{i}] `{}`: {m}", def.id)),
            );
            if errors.len() == before
                && let Some(prepared) = prepared
            {
                jobs.insert(
                    def.id.clone(),
                    ResolvedJob {
                        id: def.id.clone(),
                        digest: prepared.plan_digest,
                        plan: prepared.plan,
                        triggers: Vec::new(),
                    },
                );
            }
        }
        if errors.is_empty()
            && let Some(cycle) = declared_run_dependency_cycle(
                jobs.iter()
                    .map(|(job, resolved)| (job.as_str(), &resolved.plan)),
            )
        {
            errors.push(format!(
                "superagent.jobs.jobs: run-dependency cycle {} (V38)",
                cycle.join(" -> ")
            ));
        }

        // ---- triggers (§7.1a: cron lowered; parent/event coordinated) ----
        let mut schedules: Vec<CronRuntimeSchedule> = Vec::new();
        let mut seen: BTreeSet<String> = taken.clone();
        let mut job_triggers: Vec<JobTrigger> = Vec::new();
        let mut cron_jobs: BTreeSet<&str> = BTreeSet::new();
        for (i, def) in self.triggers.iter().enumerate() {
            let mut messages: Vec<String> = Vec::new();
            if !jobs.contains_key(&def.job) {
                messages.push(format!(
                    "job `{}` is not declared in superagent.jobs.jobs (V13)",
                    def.job
                ));
            }
            let trigger_id = def.id.clone().unwrap_or_else(|| def.job.clone());
            let duplicate = !seen.insert(trigger_id.clone());
            if !is_cron_shaped(&trigger_id) {
                messages.push(format!(
                    "id `{trigger_id}` must match [a-z0-9][a-z0-9_-]{{0,63}} and key the durable cursor (V1) — set an explicit `id:` when the job id itself is not schedule-shaped"
                ));
            } else if duplicate {
                messages.push(format!(
                    "duplicate trigger id `{trigger_id}` (V37); a trigger id is unique across superagent.jobs.triggers and superagent.cron.schedules"
                ));
            } else if channels.contains_key(&trigger_id) {
                messages.push(format!(
                    "id `{trigger_id}` collides with a declared channel name (V2)"
                ));
            }
            let kind = def.kind.as_deref().map(str::trim).unwrap_or(TRIGGER_CRON);
            let enabled = def.enabled.unwrap_or(true);
            let mut resolved_trigger = None;
            match kind {
                TRIGGER_CRON => {
                    if !cron_jobs.insert(def.job.as_str()) {
                        messages.push(
                            "a job declares at most one cron trigger (V15)".to_string(),
                        );
                    }
                    if def.event.is_some() {
                        messages.push(
                            "event is refused on a cron trigger (V13: source-discriminated trigger)"
                                .to_string(),
                        );
                    }
                    if def.parent.is_some() {
                        messages.push(
                            "parent is refused on a cron trigger (V13: source-discriminated trigger)"
                                .to_string(),
                        );
                    }
                    let (tz, tz_name) = match def.tz.as_deref() {
                        None => (host_tz, host_name.clone()),
                        Some(raw) => {
                            let name = raw.trim();
                            if name.is_empty() {
                                messages.push(
                                    "tz must be non-empty when set (omit the key to freeze the host timezone)"
                                        .to_string(),
                                );
                                (host_tz, host_name.clone())
                            } else {
                                match kian_cron::parse_timezone(name) {
                                    Ok(tz) => (tz, name.to_string()),
                                    Err(e) => {
                                        messages.push(format!("tz `{name}` does not resolve: {e}"));
                                        (host_tz, host_name.clone())
                                    }
                                }
                            }
                        }
                    };
                    let expr = match def.expr.as_deref() {
                        None => {
                            messages.push("cron trigger requires expr (V13)".to_string());
                            None
                        }
                        Some(raw_expr) => match kian_cron::CronExpr::parse(raw_expr) {
                            Ok(expr) => match expr.next_fire_after(&tz, now) {
                                Ok(_) => Some(expr),
                                Err(e) => {
                                    messages.push(format!(
                                        "expr `{}` yields no fire time within the {} day horizon: {e}",
                                        raw_expr.trim(),
                                        kian_cron::MAX_SCAN_DAYS
                                    ));
                                    None
                                }
                            },
                            Err(e) => {
                                messages.push(format!(
                                    "expr `{}` is invalid: {e}",
                                    raw_expr.trim()
                                ));
                                None
                            }
                        },
                    };
                    let overlap = def.overlap.unwrap_or_default();
                    if overlap != CronOverlap::Skip {
                        messages.push(
                            "overlap: only `skip` is implemented in v1; one run per slot (V15)"
                                .to_string(),
                        );
                    }
                    let catch_up = match def.catch_up.unwrap_or_default() {
                        CronCatchUpDef::Latest => kian_cron::CatchUp::Latest,
                        CronCatchUpDef::Skip => kian_cron::CatchUp::Skip,
                    };
                    let coalesce_ms = def.coalesce_ms.unwrap_or(DEFAULT_CRON_COALESCE_MS);
                    if coalesce_ms == 0 {
                        messages.push("coalesce_ms must be > 0".to_string());
                    }
                    let max_concurrent =
                        def.max_concurrent.unwrap_or(DEFAULT_CRON_MAX_CONCURRENT);
                    if max_concurrent != 1 {
                        messages.push(format!(
                            "max_concurrent must be 1 in v1; found {max_concurrent} (V15)"
                        ));
                    }
                    if let Some(expr) = expr {
                        resolved_trigger = Some((
                            Some(CronRuntimeSchedule {
                                id: trigger_id.clone(),
                                expr,
                                tz,
                                tz_name,
                                enabled,
                                target: CronTarget::Job {
                                    job: def.job.clone(),
                                },
                                prompt: admission_content(
                                    &def.job,
                                    "<slot>",
                                    TRIGGER_CRON,
                                ),
                                overlap,
                                catch_up,
                                coalesce_ms,
                                max_concurrent,
                                timeout_ms: DEFAULT_CRON_TIMEOUT_MS,
                                worktree: None,
                                defer: crate::defer::DeferPolicy::Immediate,
                            }),
                            None,
                        ));
                    }
                }
                "parent" => {
                    for (present, field) in [
                        (def.expr.is_some(), "expr"),
                        (def.tz.is_some(), "tz"),
                        (def.catch_up.is_some(), "catch_up"),
                        (def.overlap.is_some(), "overlap"),
                        (def.coalesce_ms.is_some(), "coalesce_ms"),
                        (def.max_concurrent.is_some(), "max_concurrent"),
                        (def.event.is_some(), "event"),
                    ] {
                        if present {
                            messages.push(format!(
                                "{field} is cron/source-exclusive and is refused on a parent trigger (V37)"
                            ));
                        }
                    }
                    match &def.parent {
                        None => messages
                            .push("parent trigger requires parent {job, outcomes} (V37)".to_string()),
                        Some(parent) => {
                            if !jobs.contains_key(&parent.job) {
                                messages.push(format!(
                                    "parent.job `{}` is not declared in superagent.jobs.jobs (V37)",
                                    parent.job
                                ));
                            }
                            if parent.job == def.job {
                                messages.push(
                                    "parent.job may not equal the target job (V37)".to_string(),
                                );
                            }
                            if parent.job.starts_with("alert.") {
                                messages.push(
                                    "parent.job may not use the reserved `alert.` prefix (V37)"
                                        .to_string(),
                                );
                            }
                            if parent.outcomes.is_empty() {
                                messages.push(
                                    "parent.outcomes must be non-empty (V37)".to_string(),
                                );
                            }
                            let mut outcomes = BTreeSet::new();
                            for outcome in &parent.outcomes {
                                if !outcomes.insert(*outcome) {
                                    messages.push(format!(
                                        "parent.outcomes contains duplicate `{}` (V37)",
                                        outcome.as_str()
                                    ));
                                }
                            }
                            resolved_trigger = Some((
                                None,
                                Some(JobTrigger::Parent {
                                    id: trigger_id.clone(),
                                    job: def.job.clone(),
                                    parent: ParentTrigger {
                                        job: parent.job.clone(),
                                        outcomes: parent.outcomes.clone(),
                                    },
                                    enabled,
                                }),
                            ));
                        }
                    }
                }
                "event" => {
                    for (present, field) in [
                        (def.expr.is_some(), "expr"),
                        (def.tz.is_some(), "tz"),
                        (def.catch_up.is_some(), "catch_up"),
                        (def.overlap.is_some(), "overlap"),
                        (def.coalesce_ms.is_some(), "coalesce_ms"),
                        (def.max_concurrent.is_some(), "max_concurrent"),
                        (def.parent.is_some(), "parent"),
                    ] {
                        if present {
                            messages.push(format!(
                                "{field} is cron/source-exclusive and is refused on an event trigger (V37)"
                            ));
                        }
                    }
                    match &def.event {
                        None => {
                            messages.push("event trigger requires event {source} (V37)".to_string())
                        }
                        Some(EventTriggerDef::Channel {
                            channel,
                            matcher,
                        }) => {
                            if channel.trim().is_empty() || !channels.contains_key(channel) {
                                messages.push(format!(
                                    "event.channel `{channel}` is not declared in superagent.channels (V37)"
                                ));
                            }
                            match matcher {
                                RuleMatcher::Mentions(token) if token.trim().is_empty() => messages
                                    .push(
                                        "event.match.mentions must be non-empty (V37)".to_string(),
                                    ),
                                RuleMatcher::Topic(topic) if topic.trim().is_empty() => messages
                                    .push("event.match.topic must be non-empty (V37)".to_string()),
                                _ => {}
                            }
                            resolved_trigger = Some((
                                None,
                                Some(JobTrigger::Channel {
                                    id: trigger_id.clone(),
                                    job: def.job.clone(),
                                    channel: channel.clone(),
                                    matcher: matcher.clone(),
                                    enabled,
                                }),
                            ));
                        }
                        Some(EventTriggerDef::Session { session, kinds }) => {
                            let parsed = uuid::Uuid::parse_str(session);
                            if parsed.is_err() {
                                messages.push(format!(
                                    "event.session `{session}` is not an exact session UUID (V37)"
                                ));
                            }
                            if kinds.is_empty() {
                                messages.push(
                                    "event.kinds must be non-empty (V37)".to_string(),
                                );
                            }
                            let mut seen_kinds = BTreeSet::new();
                            for kind in kinds {
                                if !valid_session_kind(kind) {
                                    messages.push(format!(
                                        "event.kind `{kind}` is not an existing durable event kind (V37)"
                                    ));
                                }
                                if !seen_kinds.insert(kind) {
                                    messages.push(format!(
                                        "event.kinds contains duplicate `{kind}` (V37)"
                                    ));
                                }
                            }
                            if let Ok(session) = parsed {
                                resolved_trigger = Some((
                                    None,
                                    Some(JobTrigger::Session {
                                        id: trigger_id.clone(),
                                        job: def.job.clone(),
                                        session: SessionId(session),
                                        kinds: kinds.clone(),
                                        enabled,
                                    }),
                                ));
                            }
                        }
                    }
                }
                other => messages.push(format!(
                    "trigger kind `{other}` is not recognized; configured kinds are cron, parent and event (V13/V37)"
                )),
            }
            let before = errors.len();
            errors.extend(
                messages
                    .into_iter()
                    .map(|m| format!("superagent.jobs.triggers[{i}] `{}`: {m}", def.job)),
            );
            if errors.len() == before
                && let Some((schedule, trigger)) = resolved_trigger
            {
                if let Some(schedule) = schedule {
                    schedules.push(schedule);
                }
                if let Some(trigger) = trigger {
                    job_triggers.push(trigger);
                }
                if let Some(job) = jobs.get_mut(&def.job) {
                    job.triggers.push(trigger_id);
                }
            }
        }

        let declared = self.jobs.iter().map(|job| job.id.as_str()).collect();
        if let Some(cycle) = parent_job_cycle(&job_triggers, &declared) {
            errors.push(format!(
                "superagent.jobs.triggers: parent-job cycle {} (V37)",
                cycle.join(" -> ")
            ));
        }

        // ---- alerts (§13.3: an independent channel, never a chain) ----
        let mut alerts: BTreeMap<String, Vec<ResolvedAlert>> = BTreeMap::new();
        let mut alert_ids = BTreeSet::new();
        let mut alerted_jobs = BTreeSet::new();
        for (i, def) in self.alerts.iter().enumerate() {
            let mut messages: Vec<String> = Vec::new();
            if !kian_core::worker::valid_capability_name(&def.id) {
                messages.push("id must match [a-z0-9][a-z0-9._-]{0,63} (V1)".to_string());
            }
            if def.id.len() > 58 {
                messages.push(
                    "alert id must be at most 58 bytes so `alert.` plus the id fits the job-id shape (V31)"
                        .to_string(),
                );
            }
            if !alert_ids.insert(def.id.clone()) {
                messages.push(format!("duplicate alert id `{}` (V31)", def.id));
            }
            if !alerted_jobs.insert(def.on_failure_of.clone()) {
                messages.push(format!(
                    "job `{}` already has an alert declaration; v1 allows at most one (V31)",
                    def.on_failure_of
                ));
            }
            if !declared.contains(def.on_failure_of.as_str()) {
                messages.push(format!(
                    "on_failure_of `{}` is not declared in superagent.jobs.jobs (V20)",
                    def.on_failure_of
                ));
            }
            if !channels.contains_key(&def.channel) {
                messages.push(format!(
                    "channel `{}` is not declared in superagent.channels (V31)",
                    def.channel
                ));
            } else if let Some(channel) = channels.get(&def.channel)
                && let Err(detail) = validate_channel_target(channel, &def.target)
            {
                messages.push(format!(
                    "target is invalid for channel `{}`: {detail} (V31)",
                    def.channel
                ));
            }
            if let Some(job) = jobs.get(&def.on_failure_of) {
                let collides = job
                    .plan
                    .steps
                    .iter()
                    .filter_map(|s| s.channel.as_deref())
                    .any(|c| c == def.channel);
                if collides {
                    messages.push(format!(
                        "channel `{}` is also a deliver channel of job `{}` (V12: an alert must not share the delivery path whose failure it reports)",
                        def.channel, def.on_failure_of
                    ));
                }
            }
            let before = errors.len();
            errors.extend(
                messages
                    .into_iter()
                    .map(|m| format!("superagent.jobs.alerts[{i}] `{}`: {m}", def.id)),
            );
            if errors.len() == before {
                alerts
                    .entry(def.on_failure_of.clone())
                    .or_default()
                    .push(ResolvedAlert {
                        id: def.id.clone(),
                        on_failure_of: def.on_failure_of.clone(),
                        channel: def.channel.clone(),
                        target: def.target.clone(),
                    });
            }
        }

        if !errors.is_empty() {
            return Err(ConfigError::Invalid(errors.join("; ")));
        }
        Ok(ResolvedJobs {
            schedules,
            catalog: JobCatalog::new(jobs, alerts).with_triggers(job_triggers),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn channels(names: &[&str]) -> BTreeMap<String, ChannelConfig> {
        let mut map = BTreeMap::new();
        for name in names {
            let cfg: ChannelConfig =
                serde_yaml::from_str("type: timer\ntimer:\n  interval_ms: 60000\n")
                    .expect("the test channel parses");
            map.insert((*name).to_string(), cfg);
        }
        map
    }

    fn typed_channels() -> BTreeMap<String, ChannelConfig> {
        serde_yaml::from_str(
            r#"
imessage:
  type: imessage
  imessage:
    bridge_url: http://127.0.0.1:7420
    topics:
      "+1": imessage
lark:
  type: lark
  lark:
    topics:
      chat-1: lark
wechat:
  type: wechat
  wechat:
    credentials_file: ./wechat.json
    topics:
      user-1: wechat
mail:
  type: timer
  timer:
    interval_ms: 60000
"#,
        )
        .expect("typed channel fixtures parse")
    }

    fn resolve_with(
        yaml: &str,
        channels: &BTreeMap<String, ChannelConfig>,
    ) -> Result<ResolvedJobs, ConfigError> {
        let section: JobsSection = serde_yaml::from_str(yaml).expect("the jobs fixture parses");
        section.resolve(channels, &BTreeSet::new(), Utc::now())
    }

    fn resolve(yaml: &str) -> Result<ResolvedJobs, ConfigError> {
        resolve_with(yaml, &channels(&["imessage", "mail"]))
    }

    fn error_text(result: Result<ResolvedJobs, ConfigError>) -> String {
        match result {
            Ok(_) => panic!("expected a config error"),
            Err(ConfigError::Invalid(text)) => text,
            Err(other) => panic!("expected ConfigError::Invalid, got {other:?}"),
        }
    }

    const DIGEST: &str = r#"
jobs:
  - id: digest
    plan:
      - id: fetch
        prompt: gather the news
        requires: [net.unrestricted]
        verify:
          - check: min_tool_results
            n: 1
      - id: notify
        action: deliver
        channel: imessage
        target: { handle: owner }
        content: { text: done }
        depends_on: [fetch]
        verify:
          - check: delivery_receipt
            channel: imessage
            target: { handle: owner }
triggers:
  - job: digest
    expr: "0 9 * * *"
    tz: Asia/Shanghai
"#;

    #[test]
    fn lowering_produces_one_job_targeted_schedule() {
        let resolved = resolve(DIGEST).expect("the digest job resolves");
        assert_eq!(resolved.schedules.len(), 1);
        let schedule = &resolved.schedules[0];
        assert_eq!(schedule.id, "digest");
        assert_eq!(
            schedule.target,
            CronTarget::Job {
                job: "digest".to_string()
            }
        );
        assert!(!schedule.prompt.trim().is_empty());
        assert_eq!(schedule.tz_name, "Asia/Shanghai");
        let job = resolved.catalog.job("digest").expect("the job resolved");
        assert_eq!(job.triggers, vec!["digest".to_string()]);
        assert_eq!(job.digest, job.plan.digest());
        assert_eq!(resolved.catalog.len(), 1);
    }

    #[test]
    fn a_second_trigger_for_one_job_needs_its_own_id() {
        let yaml = r#"
jobs:
  - id: digest
    plan:
      - id: fetch
        prompt: gather
        verify:
          - check: final_message_present
triggers:
  - job: digest
    expr: "0 9 * * *"
  - job: digest
    expr: "0 18 * * *"
"#;
        let text = error_text(resolve(yaml));
        assert!(text.contains("duplicate trigger id"), "{text}");
        assert!(text.contains("(V37)"), "{text}");
        assert!(text.contains("superagent.jobs.triggers[1]"), "{text}");
    }

    #[test]
    fn one_trigger_per_job_is_enforced_at_load() {
        let yaml = r#"
jobs:
  - id: digest
    plan:
      - id: fetch
        prompt: gather
        verify:
          - check: final_message_present
triggers:
  - job: digest
    expr: "0 9 * * *"
  - id: digest-evening
    job: digest
    expr: "0 18 * * *"
"#;
        let text = error_text(resolve(yaml));
        assert!(text.contains("(V15)"), "{text}");
    }

    #[test]
    fn a_dotted_job_id_needs_an_explicit_trigger_id() {
        let yaml = r#"
jobs:
  - id: digest.v2
    plan:
      - id: fetch
        prompt: gather
        verify:
          - check: final_message_present
triggers:
  - job: digest.v2
    expr: "0 9 * * *"
"#;
        let text = error_text(resolve(yaml));
        assert!(
            text.contains("must match [a-z0-9][a-z0-9_-]{0,63}"),
            "{text}"
        );
        assert!(text.contains("explicit"), "{text}");
    }

    #[test]
    fn a_trigger_id_already_taken_by_cron_is_refused() {
        let yaml = r#"
jobs:
  - id: digest
    plan:
      - id: fetch
        prompt: gather
        verify:
          - check: final_message_present
triggers:
  - job: digest
    expr: "0 9 * * *"
"#;
        let section: JobsSection = serde_yaml::from_str(yaml).expect("parses");
        let mut taken = BTreeSet::new();
        taken.insert("digest".to_string());
        let text = match section.resolve(&channels(&["imessage"]), &taken, Utc::now()) {
            Ok(_) => panic!("expected a conflict"),
            Err(ConfigError::Invalid(text)) => text,
            Err(other) => panic!("{other:?}"),
        };
        assert!(text.contains("duplicate trigger id"), "{text}");
        assert!(text.contains("superagent.cron.schedules"), "{text}");
    }

    #[test]
    fn admission_carries_the_frozen_plan_under_the_job_key() {
        let resolved = resolve(DIGEST).expect("resolves");
        let slot = "2026-11-23T09:00:00+08:00";
        let admission = resolved
            .catalog
            .admission("digest", slot, TRIGGER_CRON)
            .expect("the job admits");
        assert_eq!(admission.run_id, "digest@2026-11-23T09:00:00+08:00");
        assert_eq!(
            admission.key,
            "kian:job:run:digest@2026-11-23T09:00:00+08:00"
        );
        assert!(admission.content.contains(slot));
        assert_eq!(admission.trigger, TRIGGER_CRON);
        let job = resolved.catalog.job("digest").unwrap();
        assert_eq!(
            admission.session,
            kian_superagent::job::plan::run_session("digest", slot)
        );
        // The marker is the frozen plan plus its digest: a later config edit
        // cannot change what this run executes (§5.2, §4 J2).
        let marker = &admission.marker;
        assert_eq!(marker["plan_digest"], serde_json::json!(job.digest));
        assert_eq!(marker["plan"], job.plan.frozen_json());
        assert_eq!(marker["run_id"], serde_json::json!(admission.run_id));
        assert_eq!(marker["slot"], serde_json::json!(slot));
        assert_eq!(marker["trigger"], serde_json::json!(TRIGGER_CRON));
    }

    #[test]
    fn an_undeclared_job_never_admits() {
        let resolved = resolve(DIGEST).expect("resolves");
        assert!(
            resolved
                .catalog
                .admission("nope", "slot", TRIGGER_CRON)
                .is_none()
        );
    }

    #[test]
    fn an_undeclared_deliver_channel_is_refused() {
        let yaml = r#"
jobs:
  - id: digest
    plan:
      - id: notify
        action: deliver
        channel: carrier-pigeon
        target: { handle: owner }
        content: { text: hi }
"#;
        let text = error_text(resolve(yaml));
        assert!(text.contains("carrier-pigeon"), "{text}");
        assert!(text.contains("(V16)"), "{text}");
    }

    #[test]
    fn a_trigger_naming_an_undeclared_job_is_refused() {
        let yaml = r#"
jobs:
  - id: digest
    plan:
      - id: fetch
        prompt: gather
        verify:
          - check: final_message_present
triggers:
  - job: ghost
    expr: "0 9 * * *"
"#;
        let text = error_text(resolve(yaml));
        assert!(text.contains("(V13)"), "{text}");
        assert!(text.contains("ghost"), "{text}");
    }

    #[test]
    fn a_plan_violation_is_reported_with_its_path() {
        let yaml = r#"
jobs:
  - id: digest
    plan:
      - id: publish
        prompt: publish
        depends_on: [missing]
        verify:
          - check: final_message_present
"#;
        let text = error_text(resolve(yaml));
        assert!(text.contains("superagent.jobs.jobs[0]"), "{text}");
        assert!(text.contains("(V4)"), "{text}");
        assert!(text.contains("missing"), "{text}");
    }

    #[test]
    fn a_secret_shaped_prompt_is_refused() {
        let yaml = r#"
jobs:
  - id: leaky
    plan:
      - id: fetch
        prompt: "curl -H X-Auth: ghp_abcdefghijklmnopqrstu"
        verify:
          - check: final_message_present
"#;
        let text = error_text(resolve(yaml));
        assert!(text.contains("secret-shaped literal"), "{text}");
        assert!(text.contains("(V18)"), "{text}");
    }

    #[test]
    fn an_alert_plan_is_one_deliver_step_with_a_receipt_check() {
        let yaml = r#"
jobs:
  - id: digest
    plan:
      - id: fetch
        prompt: gather
        verify:
          - check: final_message_present
alerts:
  - id: ops
    on_failure_of: digest
    channel: mail
    target: { to: owner@example.com }
"#;
        let resolved = resolve(yaml).expect("resolves");
        let alerts = resolved.catalog.alerts_for("digest");
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].job_id(), "alert:ops");
        let facts = AlertFacts {
            failed_run: "digest@2026-11-23T09:00:00+08:00",
            outcome: "failed",
            failed_step: Some("fetch"),
            detail: Some("timed out"),
        };
        let plan = resolved.catalog.alert_plan(&alerts[0], &facts);
        assert_eq!(plan.id, "alert:ops");
        assert_eq!(plan.steps.len(), 1);
        let step = &plan.steps[0];
        assert!(step.is_deliver());
        assert_eq!(step.id, "notify");
        assert_eq!(step.channel.as_deref(), Some("mail"));
        assert_eq!(step.effect, kian_superagent::job::plan::Effect::Write);
        assert!(matches!(
            step.verify.as_slice(),
            [JobCheck::DeliveryReceipt { .. }]
        ));
        let text = step
            .content
            .as_ref()
            .and_then(|c| c.text.clone())
            .expect("the alert carries literal text");
        assert!(text.contains("digest@2026-11-23T09:00:00+08:00"), "{text}");
        assert!(text.contains("kian job status"), "{text}");
    }

    #[test]
    fn an_alert_on_the_delivery_path_it_reports_is_refused() {
        let yaml = r#"
jobs:
  - id: digest
    plan:
      - id: notify
        action: deliver
        channel: imessage
        target: { handle: owner }
        content: { text: hi }
alerts:
  - id: ops
    on_failure_of: digest
    channel: imessage
    target: { handle: owner }
"#;
        let text = error_text(resolve(yaml));
        assert!(text.contains("V12"), "{text}");
    }

    #[test]
    fn an_alert_on_an_undeclared_job_is_refused() {
        let yaml = r#"
jobs:
  - id: digest
    plan:
      - id: fetch
        prompt: gather
        verify:
          - check: final_message_present
alerts:
  - id: ops
    on_failure_of: ghost
    channel: mail
    target: { to: owner@example.com }
"#;
        let text = error_text(resolve(yaml));
        assert!(text.contains("(V20)"), "{text}");
    }

    #[test]
    fn a_manual_only_job_is_valid_and_lowers_no_schedule() {
        let yaml = r#"
jobs:
  - id: digest
    plan:
      - id: fetch
        prompt: gather
        verify:
          - check: final_message_present
"#;
        let resolved = resolve(yaml).expect("a triggerless job resolves (V19)");
        assert!(resolved.schedules.is_empty());
        assert_eq!(resolved.catalog.len(), 1);
        assert!(
            resolved
                .catalog
                .admission("digest", "manual:01J", TRIGGER_MANUAL)
                .is_some()
        );
    }

    #[test]
    fn an_unknown_key_is_refused() {
        let yaml = r#"
jobs:
  - id: digest
    plan: []
    retries: 3
"#;
        assert!(serde_yaml::from_str::<JobsSection>(yaml).is_err());
    }

    #[test]
    fn the_normative_limit_surface_parses_and_resolves() {
        let yaml = r#"
jobs:
  - id: digest
    limits:
      deadline_ms: 900000
      max_parallel: 1
      prefer: [mac]
      accept_unverified: []
      defer_budget_ms: 300000
      inline_max_bytes: 65536
      max_plan_bytes: 1048576
      max_prompt_bytes: 65536
    plan:
      - id: gather
        prompt: gather
        produces: {name: sources, media: text, max_bytes: 24576}
      - id: compose
        depends_on: [gather]
        inputs: [{step: gather, name: sources}]
        prompt: compose
        verify:
          - {check: artifact_within_cap, name: sources}
      - id: send
        action: deliver
        depends_on: [compose]
        channel: imessage
        target: {handle: owner}
        content: {text: done}
        verify:
          - {check: delivery_receipt, channel: imessage, target: {handle: owner}}
triggers:
  - id: digest-morning
    job: digest
    kind: cron
    expr: "0 9 * * *"
    overlap: skip
    max_concurrent: 1
alerts:
  - id: digest-failed
    on_failure_of: digest
    channel: mail
    target: {to: owner@example.com}
"#;
        let resolved = resolve(yaml).expect("the normative surface resolves");
        let job = resolved.catalog.job("digest").expect("digest");
        assert_eq!(job.plan.limits.max_plan_bytes, 1_048_576);
        assert_eq!(job.plan.limits.max_prompt_bytes, 65_536);
        assert_eq!(job.plan.limits.inline_max_bytes, 65_536);
        assert_eq!(job.plan.limits.prefer, vec!["mac"]);
        assert_eq!(resolved.schedules.len(), 1);
        assert_eq!(resolved.schedules[0].max_concurrent, 1);
        assert_eq!(resolved.catalog.alerts_for("digest").len(), 1);
    }

    #[test]
    fn v15_requires_one_trigger_and_max_concurrency_one() {
        let one = r#"
jobs:
  - id: digest
    plan:
      - id: fetch
        prompt: gather
triggers:
  - id: digest-morning
    job: digest
    expr: "0 9 * * *"
    overlap: skip
    max_concurrent: 1
"#;
        assert!(resolve(one).is_ok());

        let two = r#"
jobs:
  - id: digest
    plan:
      - id: fetch
        prompt: gather
triggers:
  - id: digest-morning
    job: digest
    expr: "0 9 * * *"
  - id: digest-evening
    job: digest
    expr: "0 18 * * *"
"#;
        let text = error_text(resolve(two));
        assert!(text.contains("(V15)"), "{text}");

        let parallel = one.replace("max_concurrent: 1", "max_concurrent: 2");
        let text = error_text(resolve(&parallel));
        assert!(text.contains("(V15)"), "{text}");

        let queue = one.replace("overlap: skip", "overlap: queue");
        let text = error_text(resolve(&queue));
        assert!(text.contains("(V15)"), "{text}");
    }

    #[test]
    fn v37_resolves_parent_channel_and_session_triggers() {
        let yaml = r#"
jobs:
  - id: digest
    plan: [{id: fetch, prompt: gather}]
  - id: notify
    plan: [{id: send, prompt: notify}]
  - id: review
    plan: [{id: inspect, prompt: review}]
  - id: follow
    plan: [{id: observe, prompt: follow}]
triggers:
  - id: digest-morning
    job: digest
    kind: cron
    expr: "0 9 * * *"
  - id: notify-parent
    job: notify
    kind: parent
    parent:
      job: digest
      outcomes: [succeeded, failed]
  - id: review-main
    job: review
    kind: event
    event:
      source: channel
      channel: mail
      match: {topic: main}
  - id: follow-digest
    job: follow
    kind: event
    enabled: false
    event:
      source: session
      session: "99be60b5-c4d7-52ec-8563-6de7b8697856"
      kinds: [evidence/verdict, session/ended]
"#;
        let resolved = resolve(yaml).expect("all trigger sources resolve");
        assert_eq!(resolved.schedules.len(), 1);
        assert_eq!(resolved.catalog.triggers().len(), 3);
        assert!(matches!(
            &resolved.catalog.triggers()[0],
            JobTrigger::Parent { id, enabled: true, .. } if id == "notify-parent"
        ));
        assert!(matches!(
            &resolved.catalog.triggers()[1],
            JobTrigger::Channel { id, .. } if id == "review-main"
        ));
        assert!(matches!(
            &resolved.catalog.triggers()[2],
            JobTrigger::Session { id, enabled: false, .. } if id == "follow-digest"
        ));
        assert_eq!(
            resolved.catalog.job("digest").unwrap().triggers,
            vec!["digest-morning".to_string()]
        );
    }

    #[test]
    fn v37_refuses_cron_fields_on_parent_and_event_triggers() {
        for field in [
            "expr: \"0 9 * * *\"",
            "tz: UTC",
            "catch_up: latest",
            "overlap: skip",
            "coalesce_ms: 1000",
            "max_concurrent: 1",
        ] {
            let yaml = format!(
                r#"
jobs:
  - id: digest
    plan: [{{id: fetch, prompt: gather}}]
  - id: notify
    plan: [{{id: send, prompt: notify}}]
triggers:
  - id: notify-parent
    job: notify
    kind: parent
    {field}
    parent: {{job: digest, outcomes: [succeeded]}}
"#
            );
            let text = error_text(resolve(&yaml));
            assert!(text.contains("cron/source-exclusive"), "{text}");
            assert!(text.contains("(V37)"), "{text}");
        }
    }

    #[test]
    fn v37_refuses_invalid_sources_and_parent_cycles() {
        let self_parent = r#"
jobs:
  - id: digest
    plan: [{id: fetch, prompt: gather}]
triggers:
  - id: self
    job: digest
    kind: parent
    parent: {job: digest, outcomes: [succeeded]}
"#;
        assert!(error_text(resolve(self_parent)).contains("(V37)"));

        let cycle = r#"
jobs:
  - id: one
    plan: [{id: run, prompt: one}]
  - id: two
    plan: [{id: run, prompt: two}]
triggers:
  - id: one-parent
    job: one
    kind: parent
    parent: {job: two, outcomes: [succeeded]}
  - id: two-parent
    job: two
    kind: parent
    parent: {job: one, outcomes: [succeeded]}
"#;
        let text = error_text(resolve(cycle));
        assert!(text.contains("parent-job cycle"), "{text}");

        let bad_session = r#"
jobs:
  - id: follow
    plan: [{id: observe, prompt: follow}]
triggers:
  - id: follow-one
    job: follow
    kind: event
    event:
      source: session
      session: not-a-uuid
      kinds: [evidence/verdict, evidence/verdict, future/kind]
"#;
        let text = error_text(resolve(bad_session));
        assert!(text.contains("exact session UUID"), "{text}");
        assert!(text.contains("duplicate"), "{text}");
        assert!(
            text.contains("not an existing durable event kind"),
            "{text}"
        );
    }

    #[test]
    fn v38_refuses_declared_run_dependency_cycles() {
        let cycle = r#"
jobs:
  - id: one
    plan:
      - id: run
        prompt: one
        depends_on_runs:
          - {job: two, slot: manual:T1, step: run}
  - id: two
    plan:
      - id: run
        prompt: two
        depends_on_runs:
          - {job: one, slot: manual:T1, step: run}
"#;
        let text = error_text(resolve(cycle));
        assert!(text.contains("run-dependency cycle"), "{text}");
        assert!(text.contains("(V38)"), "{text}");

        let historical = r#"
jobs:
  - id: consumer
    plan:
      - id: run
        prompt: consume
        depends_on_runs:
          - {job: past-job, slot: manual:T0, step: run}
"#;
        assert!(resolve(historical).is_ok());
    }

    #[test]
    fn v37_trigger_ids_are_unique_across_schedules_and_sources() {
        let yaml = r#"
jobs:
  - id: digest
    plan: [{id: fetch, prompt: gather}]
  - id: notify
    plan: [{id: send, prompt: notify}]
triggers:
  - id: shared
    job: digest
    expr: "0 9 * * *"
  - id: shared
    job: notify
    kind: parent
    parent: {job: digest, outcomes: [failed]}
"#;
        assert!(error_text(resolve(yaml)).contains("duplicate trigger id"));
    }

    #[test]
    fn parent_outcomes_and_event_shapes_are_closed() {
        let empty = r#"
jobs:
  - id: digest
    plan: [{id: fetch, prompt: gather}]
  - id: notify
    plan: [{id: send, prompt: notify}]
triggers:
  - id: notify-parent
    job: notify
    kind: parent
    parent: {job: digest, outcomes: []}
"#;
        assert!(error_text(resolve(empty)).contains("non-empty"));

        let duplicate = empty.replace("outcomes: []", "outcomes: [failed, failed]");
        assert!(error_text(resolve(&duplicate)).contains("duplicate"));

        let unknown_matcher = r#"
jobs:
  - id: review
    plan: [{id: inspect, prompt: review}]
triggers:
  - id: review-main
    job: review
    kind: event
    event:
      source: channel
      channel: mail
      match: {contains: main}
"#;
        assert!(serde_yaml::from_str::<JobsSection>(unknown_matcher).is_err());
    }

    #[test]
    fn output_schema_is_accepted_at_config_load() {
        let report = r#"
jobs:
  - id: digest
    plan:
      - id: fetch
        prompt: gather
        output_schema:
          type: object
          properties:
            answer: {type: string}
"#;
        let resolved = resolve(report).expect("structured output is available");
        let job = resolved.catalog.job("digest").expect("the resolved job");
        assert_eq!(
            job.plan.steps[0]
                .verify
                .iter()
                .map(kian_superagent::job::plan::JobCheck::name)
                .collect::<Vec<_>>(),
            vec!["final_message_present", "report_matches_schema"]
        );
    }

    #[test]
    fn publish_is_refused_as_an_action_at_config_load() {
        let yaml = r#"
jobs:
  - id: self-dev
    plan:
      - id: patch
        prompt: patch
        produces: {name: patch}
      - id: publish
        action: publish
        depends_on: [patch]
        inputs: [{step: patch, name: patch}]
        publish: {base: main}
        effect: write
        verify: [{check: publish_ok}]
"#;
        let text = error_text(resolve(yaml));
        assert!(text.contains("invalid action"), "{text}");
        assert!(text.contains("(V32)"), "{text}");
    }

    #[test]
    fn v31_validates_alert_namespace_uniqueness_and_channel_target_shape() {
        let typed = typed_channels();
        let resolve_typed = |yaml: &str| resolve_with(yaml, &typed);

        let valid = r#"
jobs:
  - id: digest
    plan:
      - id: fetch
        prompt: gather
alerts:
  - id: digest-failed
    on_failure_of: digest
    channel: imessage
    target: {handle: "+1"}
"#;
        assert!(resolve_typed(valid).is_ok());

        let long_ok = valid.replace("digest-failed", &"x".repeat(58));
        assert!(resolve_typed(&long_ok).is_ok());
        let long_bad = valid.replace("digest-failed", &"x".repeat(59));
        assert!(error_text(resolve_typed(&long_bad)).contains("(V31)"));

        let invalid_id = valid.replace("digest-failed", "Digest_failed");
        assert!(
            error_text(resolve_typed(&invalid_id)).contains("id must match"),
            "the alert id uses the job-id shape"
        );

        let reserved = valid
            .replace("- id: digest\n", "- id: alert.digest\n")
            .replace("on_failure_of: digest", "on_failure_of: alert.digest");
        let text = error_text(resolve_typed(&reserved));
        assert!(text.contains("reserved"), "{text}");
        assert!(text.contains("(V31)"), "{text}");

        let duplicate_id = r#"
jobs:
  - id: digest
    plan: [{id: fetch, prompt: gather}]
  - id: other
    plan: [{id: fetch, prompt: gather}]
alerts:
  - {id: same, on_failure_of: digest, channel: imessage, target: {handle: "+1"}}
  - {id: same, on_failure_of: other, channel: imessage, target: {handle: "+1"}}
"#;
        assert!(error_text(resolve_typed(duplicate_id)).contains("duplicate alert id"));

        let two_for_one = r#"
jobs:
  - id: digest
    plan: [{id: fetch, prompt: gather}]
alerts:
  - {id: first, on_failure_of: digest, channel: imessage, target: {handle: "+1"}}
  - {id: second, on_failure_of: digest, channel: mail, target: {to: owner}}
"#;
        assert!(error_text(resolve_typed(two_for_one)).contains("at most one"));

        let unknown_channel = r#"
jobs:
  - id: digest
    plan: [{id: fetch, prompt: gather}]
alerts:
  - {id: failed, on_failure_of: digest, channel: ghost, target: {to: owner}}
"#;
        assert!(error_text(resolve_typed(unknown_channel)).contains("(V31)"));

        for (channel, target) in [
            ("imessage", "{user_id: user-1}"),
            ("wechat", "{handle: \"+1\"}"),
            ("lark", "{topic: ops}"),
        ] {
            let yaml = format!(
                r#"
jobs:
  - id: digest
    plan: [{{id: fetch, prompt: gather}}]
alerts:
  - {{id: failed, on_failure_of: digest, channel: {channel}, target: {target}}}
"#
            );
            let text = error_text(resolve_typed(&yaml));
            assert!(text.contains("target is invalid for channel"), "{text}");
            assert!(text.contains("(V31)"), "{text}");
        }
    }

    #[test]
    fn the_default_section_resolves_to_nothing() {
        let section = JobsSection::default();
        assert!(section.is_empty());
        let resolved = section
            .resolve(&channels(&[]), &BTreeSet::new(), Utc::now())
            .expect("an empty section resolves");
        assert!(resolved.is_empty());
    }
}
