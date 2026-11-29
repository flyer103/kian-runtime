//! Event and parent trigger identity, source ports and the bounded
//! coordinator (ADR-094).

use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

use futures::future::BoxFuture;
use kian_core::events::Event;
use kian_core::model::SessionId;
use kian_core::seams::ChannelEvent;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::rules::{RuleMatcher, SubscriptionRule};

pub const TRIGGER_PARENT: &str = "parent";
pub const TRIGGER_EVENT: &str = "event";
pub const EVENT_SOURCE_CHANNEL: &str = "channel";
pub const EVENT_SOURCE_SESSION: &str = "session";
pub const TRIGGER_BATCH_LIMIT: usize = 64;
pub const JOB_TRIGGER_TICK_MS: u64 = 1_000;

pub const DURABLE_EVENT_KINDS: &[&str] = &[
    "session/created",
    "input/admitted",
    "drain/claimed",
    "turn/start",
    "turn/end",
    "step/request",
    "assistant/message",
    "tool/call",
    "tool/result",
    "compact",
    "slot/binding",
    "slot/fallback",
    "slot/migration",
    "recovery/budget-reset",
    "thread/started",
    "thread/completed",
    "evidence/verdict",
    "channel/delivered",
    "input/spilled",
    "control/interrupt",
    "memory/note",
    "control/confirm",
    "budget/raised",
    "session/ended",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TriggerOutcome {
    Succeeded,
    Unverified,
    Failed,
    Cancelled,
}

impl TriggerOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Unverified => "unverified",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParentTrigger {
    pub job: String,
    pub outcomes: Vec<TriggerOutcome>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParentTriggerDef {
    pub job: String,
    pub outcomes: Vec<TriggerOutcome>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "lowercase", deny_unknown_fields)]
pub enum EventTriggerDef {
    Channel {
        channel: String,
        #[serde(rename = "match")]
        matcher: RuleMatcher,
    },
    Session {
        session: String,
        kinds: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobTrigger {
    Parent {
        id: String,
        job: String,
        parent: ParentTrigger,
        enabled: bool,
    },
    Channel {
        id: String,
        job: String,
        channel: String,
        matcher: RuleMatcher,
        enabled: bool,
    },
    Session {
        id: String,
        job: String,
        session: SessionId,
        kinds: Vec<String>,
        enabled: bool,
    },
}

impl JobTrigger {
    pub fn id(&self) -> &str {
        match self {
            Self::Parent { id, .. } | Self::Channel { id, .. } | Self::Session { id, .. } => id,
        }
    }

    pub fn job(&self) -> &str {
        match self {
            Self::Parent { job, .. } | Self::Channel { job, .. } | Self::Session { job, .. } => job,
        }
    }

    pub fn enabled(&self) -> bool {
        match self {
            Self::Parent { enabled, .. }
            | Self::Channel { enabled, .. }
            | Self::Session { enabled, .. } => *enabled,
        }
    }

    pub fn source(&self) -> &'static str {
        match self {
            Self::Parent { .. } => TRIGGER_PARENT,
            Self::Channel { .. } => EVENT_SOURCE_CHANNEL,
            Self::Session { .. } => EVENT_SOURCE_SESSION,
        }
    }

    pub fn declaration_digest(&self) -> String {
        crate::job::plan::digest_json(
            &serde_json::to_value(self).expect("a trigger declaration is serializable"),
        )
    }

    pub fn cursor_position(&self) -> String {
        match self {
            Self::Parent { parent, .. } => format!("parent:{}", parent.job),
            Self::Channel { channel, .. } => format!("channel:{channel}"),
            Self::Session { session, .. } => format!("session:{}", session.0),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TriggerSource {
    Parent,
    Channel,
    Session,
}

impl TriggerSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Parent => "parent",
            Self::Channel => "channel",
            Self::Session => "session",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
pub enum TriggerOccurrence {
    Parent {
        source_run: String,
        verdict_seq: u64,
    },
    Channel {
        channel: String,
        event_id: String,
    },
    Session {
        session: SessionId,
        seq: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TriggerReference {
    pub id: String,
    pub source: TriggerSource,
    pub occurrence: TriggerOccurrence,
    pub ancestry: Vec<String>,
}

impl TriggerReference {
    pub fn to_value(&self) -> Value {
        serde_json::to_value(self).expect("a trigger reference is serializable")
    }

    pub fn occurrence_id(&self) -> Uuid {
        occurrence_id(&self.id, &self.occurrence)
    }

    pub fn source_matches_occurrence(&self) -> bool {
        matches!(
            (&self.source, &self.occurrence),
            (TriggerSource::Parent, TriggerOccurrence::Parent { .. })
                | (TriggerSource::Channel, TriggerOccurrence::Channel { .. })
                | (TriggerSource::Session, TriggerOccurrence::Session { .. })
        )
    }

    pub fn slot(&self) -> String {
        let prefix = if self.source == TriggerSource::Parent {
            "parent"
        } else {
            "event"
        };
        format!("{prefix}:{}:{}", self.id, self.occurrence_id())
    }
}

pub fn occurrence_id(trigger_id: &str, occurrence: &TriggerOccurrence) -> Uuid {
    let occurrence = serde_json::to_value(occurrence).expect("an occurrence is serializable");
    let name = format!(
        "kian:job:trigger:{trigger_id}:{}",
        crate::job::plan::canonical_json(&occurrence)
    );
    Uuid::new_v5(&Uuid::from_u128(crate::job::plan::KIAN_NS), name.as_bytes())
}

pub fn ancestry_contains_job(ancestry: &[String], job_id: &str) -> bool {
    ancestry
        .iter()
        .filter_map(|run| run.split_once('@').map(|(job, _)| job))
        .any(|ancestor| ancestor == job_id)
}

pub fn channel_rule(channel: &str, matcher: RuleMatcher) -> SubscriptionRule {
    SubscriptionRule {
        channel: channel.to_string(),
        matcher,
        route: crate::rules::Route::Router,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParentWatermark {
    pub ts: u64,
    pub session: Option<SessionId>,
    pub seq: u64,
}

impl ParentWatermark {
    pub const INITIAL: Self = Self {
        ts: 0,
        session: None,
        seq: 0,
    };
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParentVerdict {
    pub source_run: String,
    pub source_session: SessionId,
    pub verdict_seq: u64,
    pub verdict_ts: u64,
    pub outcome: TriggerOutcome,
    pub ancestry: Vec<String>,
}

pub trait ParentVerdictPort: Send + Sync {
    fn settled_head(
        &self,
        source_job: String,
    ) -> BoxFuture<'static, Result<Option<ParentWatermark>, String>>;

    fn verdicts_after(
        &self,
        source_job: String,
        after: ParentWatermark,
        limit: usize,
    ) -> BoxFuture<'static, Result<Vec<ParentVerdict>, String>>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChannelOccurrence {
    pub admitted_seq: u64,
    pub channel: String,
    pub event_id: String,
    pub topic: Option<String>,
    pub payload: Value,
    pub ancestry: Vec<String>,
}

pub trait ChannelOccurrencePort: Send + Sync {
    fn head(&self, channel: String) -> BoxFuture<'static, Result<u64, String>>;

    fn occurrences_after(
        &self,
        channel: String,
        after_admitted_seq: u64,
        limit: usize,
    ) -> BoxFuture<'static, Result<Vec<ChannelOccurrence>, String>>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct EventTail {
    pub version: u64,
    pub events: Vec<Event>,
    pub terminal: bool,
}

pub trait EventSourcePort: Send + Sync {
    fn tail(
        &self,
        session: SessionId,
        after_seq: u64,
        limit: usize,
    ) -> BoxFuture<'static, Result<EventTail, String>>;

    fn ancestry(&self, session: SessionId) -> BoxFuture<'static, Result<Vec<String>, String>>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerCursor {
    pub declaration_digest: String,
    pub after_ts: u64,
    pub after_session: Option<SessionId>,
    pub after_seq: u64,
}

impl TriggerCursor {
    pub fn initial(declaration_digest: String) -> Self {
        Self {
            declaration_digest,
            after_ts: 0,
            after_session: None,
            after_seq: 0,
        }
    }

    pub fn parent(declaration_digest: String, head: Option<&ParentWatermark>) -> Self {
        Self {
            declaration_digest,
            after_ts: head.map_or(0, |head| head.ts),
            after_session: head.and_then(|head| head.session),
            after_seq: head.map_or(0, |head| head.seq),
        }
    }

    pub fn seq(declaration_digest: String, seq: u64) -> Self {
        Self {
            declaration_digest,
            after_ts: 0,
            after_session: None,
            after_seq: seq,
        }
    }

    pub fn watermark(&self) -> ParentWatermark {
        ParentWatermark {
            ts: self.after_ts,
            session: self.after_session,
            seq: self.after_seq,
        }
    }
}

pub trait TriggerCursorPort: Send + Sync {
    fn load(
        &self,
        trigger_id: String,
        position: String,
    ) -> BoxFuture<'static, Result<Option<TriggerCursor>, String>>;

    fn store(
        &self,
        trigger_id: String,
        position: String,
        cursor: TriggerCursor,
    ) -> BoxFuture<'static, Result<TriggerCursor, String>>;

    fn advance(
        &self,
        trigger_id: String,
        position: String,
        expected_digest: String,
        cursor: TriggerCursor,
    ) -> BoxFuture<'static, Result<(), String>>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerRunRequest {
    pub job_id: String,
    pub trigger: &'static str,
    pub trigger_ref: TriggerReference,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerAdmissionOutcome {
    Admitted { run_id: String, session: SessionId },
    Deduplicated { run_id: String, session: SessionId },
    Refused { code: String, detail: String },
}

pub trait TriggerRunPort: Send + Sync {
    fn admit(
        &self,
        request: TriggerRunRequest,
    ) -> BoxFuture<'static, Result<TriggerAdmissionOutcome, String>>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerAudit {
    pub trigger_id: String,
    pub source: &'static str,
    pub occurrence: Value,
    pub outcome: String,
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TriggerPassReport {
    pub audits: Vec<TriggerAudit>,
}

pub struct JobTriggerCoordinator {
    triggers: OnceLock<Arc<Vec<JobTrigger>>>,
    parent_verdicts: Arc<dyn ParentVerdictPort>,
    channel_occurrences: Arc<dyn ChannelOccurrencePort>,
    event_source: Arc<dyn EventSourcePort>,
    cursors: Arc<dyn TriggerCursorPort>,
    runs: Arc<dyn TriggerRunPort>,
    batch_limit: usize,
}

impl JobTriggerCoordinator {
    pub fn new(
        parent_verdicts: Arc<dyn ParentVerdictPort>,
        channel_occurrences: Arc<dyn ChannelOccurrencePort>,
        event_source: Arc<dyn EventSourcePort>,
        cursors: Arc<dyn TriggerCursorPort>,
        runs: Arc<dyn TriggerRunPort>,
    ) -> Arc<Self> {
        Arc::new(Self {
            triggers: OnceLock::new(),
            parent_verdicts,
            channel_occurrences,
            event_source,
            cursors,
            runs,
            batch_limit: TRIGGER_BATCH_LIMIT,
        })
    }

    pub fn install(&self, triggers: Vec<JobTrigger>) -> bool {
        self.triggers.set(Arc::new(triggers)).is_ok()
    }

    pub fn mounted(&self) -> bool {
        self.triggers
            .get()
            .is_some_and(|triggers| triggers.iter().any(JobTrigger::enabled))
    }

    pub async fn initialize(&self) -> Result<TriggerPassReport, String> {
        let mut report = TriggerPassReport::default();
        for trigger in self.all_triggers() {
            if !self.ensure_cursor(&trigger).await? {
                report.audits.push(TriggerAudit {
                    trigger_id: trigger.id().to_string(),
                    source: trigger.source(),
                    occurrence: Value::Null,
                    outcome: "observed".to_string(),
                    reason: None,
                });
            }
        }
        for audit in &report.audits {
            log_audit(audit);
        }
        Ok(report)
    }

    pub async fn pass(&self) -> TriggerPassReport {
        let mut report = TriggerPassReport::default();
        let triggers = self.enabled_triggers();
        for trigger in triggers
            .iter()
            .filter(|trigger| matches!(trigger, JobTrigger::Parent { .. }))
        {
            let outcome = self.parent_pass(trigger, &mut report).await;
            if let Err(error) = outcome {
                self.deferred(trigger, error, &mut report);
            }
        }
        for trigger in triggers
            .iter()
            .filter(|trigger| matches!(trigger, JobTrigger::Channel { .. }))
        {
            let outcome = self.channel_pass(trigger, &mut report).await;
            if let Err(error) = outcome {
                self.deferred(trigger, error, &mut report);
            }
        }
        for trigger in triggers
            .iter()
            .filter(|trigger| matches!(trigger, JobTrigger::Session { .. }))
        {
            let outcome = self.session_pass(trigger, &mut report).await;
            if let Err(error) = outcome {
                self.deferred(trigger, error, &mut report);
            }
        }
        report
    }

    pub async fn observe_channel(&self, event: &ChannelEvent) -> TriggerPassReport {
        let mut report = TriggerPassReport::default();
        for trigger in self.enabled_triggers() {
            let JobTrigger::Channel {
                id,
                job,
                channel,
                matcher,
                ..
            } = &trigger
            else {
                continue;
            };
            if channel != &event.channel || !matcher.matches(event) {
                continue;
            }
            if event.event_id.trim().is_empty() {
                audit(
                    &mut report,
                    &trigger,
                    serde_json::json!({
                        "kind": "channel",
                        "channel": event.channel,
                        "event_id": event.event_id,
                    }),
                    "invalid_occurrence",
                    Some("empty channel event_id admits nothing".to_string()),
                );
                continue;
            }
            let trigger_ref = TriggerReference {
                id: id.clone(),
                source: TriggerSource::Channel,
                occurrence: TriggerOccurrence::Channel {
                    channel: event.channel.clone(),
                    event_id: event.event_id.clone(),
                },
                ancestry: event_ancestry(event),
            };
            if ancestry_contains_job(&trigger_ref.ancestry, job) {
                audit(
                    &mut report,
                    &trigger,
                    serde_json::to_value(&trigger_ref.occurrence).unwrap_or(Value::Null),
                    "event_trigger_cycle",
                    Some(format!("target job `{job}` appears in trigger ancestry")),
                );
                continue;
            }
            if let Err(error) = self
                .admit_and_audit(job, &trigger, trigger_ref, &mut report)
                .await
            {
                self.deferred(&trigger, error, &mut report);
            }
        }
        report
    }

    fn deferred(&self, trigger: &JobTrigger, error: String, report: &mut TriggerPassReport) {
        let audit = TriggerAudit {
            trigger_id: trigger.id().to_string(),
            source: trigger.source(),
            occurrence: Value::Null,
            outcome: "deferred".to_string(),
            reason: Some(error),
        };
        log_audit(&audit);
        report.audits.push(audit);
    }

    async fn parent_pass(
        &self,
        trigger: &JobTrigger,
        report: &mut TriggerPassReport,
    ) -> Result<(), String> {
        let JobTrigger::Parent {
            id, job, parent, ..
        } = trigger
        else {
            return Ok(());
        };
        let cursor = match self.ensure_cursor(trigger).await? {
            true => self.load_cursor(trigger).await?,
            false => return Ok(()),
        };
        let head = self
            .parent_verdicts
            .settled_head(parent.job.clone())
            .await?;
        if parent_watermark_after(&cursor.watermark(), head.as_ref()) {
            audit(
                report,
                trigger,
                Value::Null,
                "cursor_ahead",
                Some("parent watermark is ahead of the source settled head".to_string()),
            );
            return Ok(());
        }
        let verdicts = self
            .parent_verdicts
            .verdicts_after(parent.job.clone(), cursor.watermark(), self.batch_limit)
            .await?;
        let Some(last) = verdicts.last() else {
            return Ok(());
        };
        for verdict in &verdicts {
            let occurrence = TriggerOccurrence::Parent {
                source_run: verdict.source_run.clone(),
                verdict_seq: verdict.verdict_seq,
            };
            if !parent.outcomes.contains(&verdict.outcome) {
                continue;
            }
            let trigger_ref = TriggerReference {
                id: id.clone(),
                source: TriggerSource::Parent,
                occurrence: occurrence.clone(),
                ancestry: verdict.ancestry.clone(),
            };
            if ancestry_contains_job(&trigger_ref.ancestry, job) {
                audit(
                    report,
                    trigger,
                    serde_json::to_value(&occurrence).unwrap_or(Value::Null),
                    "event_trigger_cycle",
                    Some(format!("target job `{job}` appears in trigger ancestry")),
                );
                continue;
            }
            self.admit_and_audit(job, trigger, trigger_ref, report)
                .await?;
        }
        let next = TriggerCursor {
            declaration_digest: cursor.declaration_digest.clone(),
            after_ts: last.verdict_ts,
            after_session: Some(last.source_session),
            after_seq: last.verdict_seq,
        };
        self.cursors
            .advance(
                id.clone(),
                trigger.cursor_position(),
                cursor.declaration_digest,
                next,
            )
            .await
    }

    async fn channel_pass(
        &self,
        trigger: &JobTrigger,
        report: &mut TriggerPassReport,
    ) -> Result<(), String> {
        let JobTrigger::Channel {
            id,
            job,
            channel,
            matcher,
            ..
        } = trigger
        else {
            return Ok(());
        };
        let cursor = match self.ensure_cursor(trigger).await? {
            true => self.load_cursor(trigger).await?,
            false => return Ok(()),
        };
        let head = self.channel_occurrences.head(channel.clone()).await?;
        if cursor.after_seq > head {
            audit(
                report,
                trigger,
                Value::Null,
                "cursor_ahead",
                Some(format!(
                    "channel cursor {} is ahead of durable head {head}",
                    cursor.after_seq
                )),
            );
            return Ok(());
        }
        let occurrences = self
            .channel_occurrences
            .occurrences_after(channel.clone(), cursor.after_seq, self.batch_limit)
            .await?;
        let Some(last) = occurrences.last() else {
            return Ok(());
        };
        for occurrence in &occurrences {
            let event = kian_core::seams::ChannelEvent {
                channel: occurrence.channel.clone(),
                event_id: occurrence.event_id.clone(),
                topic: occurrence.topic.clone(),
                sender: None,
                group: None,
                payload: occurrence.payload.clone(),
                ts_ms: 0,
            };
            if occurrence.event_id.trim().is_empty() {
                audit(
                    report,
                    trigger,
                    serde_json::json!({
                        "kind": "channel",
                        "channel": occurrence.channel,
                        "event_id": occurrence.event_id,
                    }),
                    "invalid_occurrence",
                    Some("empty channel event_id admits nothing".to_string()),
                );
                continue;
            }
            if !matcher.matches(&event) {
                continue;
            }
            let trigger_ref = TriggerReference {
                id: id.clone(),
                source: TriggerSource::Channel,
                occurrence: TriggerOccurrence::Channel {
                    channel: occurrence.channel.clone(),
                    event_id: occurrence.event_id.clone(),
                },
                ancestry: occurrence.ancestry.clone(),
            };
            if ancestry_contains_job(&trigger_ref.ancestry, job) {
                audit(
                    report,
                    trigger,
                    serde_json::to_value(&trigger_ref.occurrence).unwrap_or(Value::Null),
                    "event_trigger_cycle",
                    Some(format!("target job `{job}` appears in trigger ancestry")),
                );
                continue;
            }
            self.admit_and_audit(job, trigger, trigger_ref, report)
                .await?;
        }
        self.cursors
            .advance(
                id.clone(),
                trigger.cursor_position(),
                cursor.declaration_digest.clone(),
                TriggerCursor {
                    declaration_digest: cursor.declaration_digest,
                    after_ts: 0,
                    after_session: None,
                    after_seq: last.admitted_seq,
                },
            )
            .await
    }

    async fn session_pass(
        &self,
        trigger: &JobTrigger,
        report: &mut TriggerPassReport,
    ) -> Result<(), String> {
        let JobTrigger::Session {
            id,
            job,
            session,
            kinds,
            ..
        } = trigger
        else {
            return Ok(());
        };
        let cursor = match self.ensure_cursor(trigger).await? {
            true => self.load_cursor(trigger).await?,
            false => return Ok(()),
        };
        let tail = self
            .event_source
            .tail(*session, cursor.after_seq, self.batch_limit)
            .await?;
        if cursor.after_seq > tail.version {
            audit(
                report,
                trigger,
                Value::Null,
                "cursor_ahead",
                Some(format!(
                    "session cursor {} is ahead of committed head {}",
                    cursor.after_seq, tail.version
                )),
            );
            return Ok(());
        }
        let Some(last) = tail.events.last() else {
            return Ok(());
        };
        let ancestry = self.event_source.ancestry(*session).await?;
        for event in &tail.events {
            if !kinds.iter().any(|kind| kind == event.kind.as_str()) {
                continue;
            }
            let trigger_ref = TriggerReference {
                id: id.clone(),
                source: TriggerSource::Session,
                occurrence: TriggerOccurrence::Session {
                    session: *session,
                    seq: event.seq,
                },
                ancestry: ancestry.clone(),
            };
            if ancestry_contains_job(&trigger_ref.ancestry, job) {
                audit(
                    report,
                    trigger,
                    serde_json::to_value(&trigger_ref.occurrence).unwrap_or(Value::Null),
                    "event_trigger_cycle",
                    Some(format!("target job `{job}` appears in trigger ancestry")),
                );
                continue;
            }
            self.admit_and_audit(job, trigger, trigger_ref, report)
                .await?;
        }
        self.cursors
            .advance(
                id.clone(),
                trigger.cursor_position(),
                cursor.declaration_digest.clone(),
                TriggerCursor::seq(cursor.declaration_digest, last.seq),
            )
            .await
    }

    async fn admit_and_audit(
        &self,
        job: &str,
        trigger: &JobTrigger,
        trigger_ref: TriggerReference,
        report: &mut TriggerPassReport,
    ) -> Result<(), String> {
        let occurrence = serde_json::to_value(&trigger_ref.occurrence).unwrap_or(Value::Null);
        let trigger_kind = if trigger_ref.source == TriggerSource::Parent {
            TRIGGER_PARENT
        } else {
            TRIGGER_EVENT
        };
        let outcome = self
            .runs
            .admit(TriggerRunRequest {
                job_id: job.to_string(),
                trigger: trigger_kind,
                trigger_ref,
            })
            .await?;
        let (label, reason) = match outcome {
            TriggerAdmissionOutcome::Admitted { run_id, session } => (
                "admitted".to_string(),
                Some(format!("run {run_id} session {}", session.0)),
            ),
            TriggerAdmissionOutcome::Deduplicated { run_id, session } => (
                "deduplicated".to_string(),
                Some(format!("run {run_id} session {}", session.0)),
            ),
            TriggerAdmissionOutcome::Refused { code, detail } => (code, Some(detail)),
        };
        audit(report, trigger, occurrence, &label, reason);
        Ok(())
    }

    fn enabled_triggers(&self) -> Vec<JobTrigger> {
        self.triggers
            .get()
            .map(|triggers| {
                triggers
                    .iter()
                    .filter(|trigger| trigger.enabled())
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    }

    fn all_triggers(&self) -> Vec<JobTrigger> {
        self.triggers
            .get()
            .map(|triggers| triggers.as_ref().clone())
            .unwrap_or_default()
    }

    async fn load_cursor(&self, trigger: &JobTrigger) -> Result<TriggerCursor, String> {
        self.cursors
            .load(trigger.id().to_string(), trigger.cursor_position())
            .await?
            .ok_or_else(|| format!("cursor for trigger `{}` disappeared", trigger.id()))
    }

    async fn ensure_cursor(&self, trigger: &JobTrigger) -> Result<bool, String> {
        let digest = trigger.declaration_digest();
        if let Some(cursor) = self
            .cursors
            .load(trigger.id().to_string(), trigger.cursor_position())
            .await?
            && cursor.declaration_digest == digest
        {
            return Ok(true);
        }
        let initial = match trigger {
            JobTrigger::Parent { parent, .. } => TriggerCursor::parent(
                digest,
                self.parent_verdicts
                    .settled_head(parent.job.clone())
                    .await?
                    .as_ref(),
            ),
            JobTrigger::Channel { channel, .. } => {
                let head = self.channel_occurrences.head(channel.clone()).await?;
                TriggerCursor::seq(digest, head)
            }
            JobTrigger::Session { session, .. } => {
                let head = self.event_source.tail(*session, 0, 1).await?.version;
                TriggerCursor::seq(digest, head)
            }
        };
        self.cursors
            .store(trigger.id().to_string(), trigger.cursor_position(), initial)
            .await?;
        Ok(false)
    }
}

fn parent_watermark_after(cursor: &ParentWatermark, head: Option<&ParentWatermark>) -> bool {
    let Some(head) = head else {
        return cursor.ts > 0 || cursor.session.is_some() || cursor.seq > 0;
    };
    (cursor.ts, cursor.session, cursor.seq) > (head.ts, head.session, head.seq)
}

fn event_ancestry(event: &ChannelEvent) -> Vec<String> {
    ["/run_id", "/job/run", "/kian/run_id", "/kian/job/run"]
        .into_iter()
        .find_map(|path| event.payload.pointer(path).and_then(Value::as_str))
        .map(|run| vec![run.to_string()])
        .unwrap_or_default()
}

fn audit(
    report: &mut TriggerPassReport,
    trigger: &JobTrigger,
    occurrence: Value,
    outcome: &str,
    reason: Option<String>,
) {
    let audit = TriggerAudit {
        trigger_id: trigger.id().to_string(),
        source: trigger.source(),
        occurrence,
        outcome: outcome.to_string(),
        reason,
    };
    log_audit(&audit);
    report.audits.push(audit);
}

fn log_audit(audit: &TriggerAudit) {
    tracing::info!(
        target: "kian::job_trigger",
        trigger = %audit.trigger_id,
        source = audit.source,
        occurrence = %audit.occurrence,
        outcome = %audit.outcome,
        reason = audit.reason.as_deref().unwrap_or(""),
        "job trigger audit"
    );
}

pub fn valid_session_kind(kind: &str) -> bool {
    DURABLE_EVENT_KINDS.contains(&kind)
}

pub fn duplicate_trigger_ids(triggers: &[JobTrigger]) -> BTreeSet<String> {
    let mut seen = BTreeSet::new();
    let mut duplicates = BTreeSet::new();
    for trigger in triggers {
        if !seen.insert(trigger.id()) {
            duplicates.insert(trigger.id().to_string());
        }
    }
    duplicates
}

impl crate::subscriptions::ChannelEventObserver for JobTriggerCoordinator {
    fn observe(&self, event: ChannelEvent) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.observe_channel(&event).await;
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::*;

    #[test]
    fn occurrence_identity_is_canonical_and_source_exact() {
        let occurrence = TriggerOccurrence::Channel {
            channel: "github".to_string(),
            event_id: "evt-1".to_string(),
        };
        let reference = TriggerReference {
            id: "review".to_string(),
            source: TriggerSource::Channel,
            occurrence: occurrence.clone(),
            ancestry: Vec::new(),
        };
        assert_eq!(
            reference.slot(),
            format!("event:review:{}", occurrence_id("review", &occurrence))
        );
        assert_eq!(reference.slot(), reference.slot());
        assert_ne!(
            occurrence_id("review", &occurrence),
            occurrence_id("other", &occurrence)
        );
    }

    #[test]
    fn parent_ancestry_uses_the_run_job_prefix() {
        assert!(ancestry_contains_job(
            &["digest@cron:one".to_string(), "notify@event:x".to_string()],
            "digest"
        ));
        assert!(!ancestry_contains_job(
            &["digest@cron:one".to_string()],
            "notify"
        ));
    }

    #[test]
    fn event_kind_vocabulary_is_closed() {
        assert!(valid_session_kind("evidence/verdict"));
        assert!(valid_session_kind("session/ended"));
        assert!(!valid_session_kind("future/kind"));
    }

    #[derive(Default)]
    struct Shared {
        armed: AtomicBool,
        fail_admit: AtomicBool,
        cursors: Mutex<BTreeMap<(String, String), TriggerCursor>>,
        log: Mutex<Vec<&'static str>>,
    }

    fn log(shared: &Shared, entry: &'static str) {
        shared.log.lock().unwrap().push(entry);
    }

    struct Parent(Arc<Shared>);

    impl ParentVerdictPort for Parent {
        fn settled_head(
            &self,
            _source_job: String,
        ) -> BoxFuture<'static, Result<Option<ParentWatermark>, String>> {
            let shared = Arc::clone(&self.0);
            Box::pin(async move {
                log(&shared, "parent-head");
                Ok(None)
            })
        }

        fn verdicts_after(
            &self,
            _source_job: String,
            _after: ParentWatermark,
            _limit: usize,
        ) -> BoxFuture<'static, Result<Vec<ParentVerdict>, String>> {
            let shared = Arc::clone(&self.0);
            Box::pin(async move {
                log(&shared, "parent-read");
                if !shared.armed.load(Ordering::SeqCst) {
                    return Ok(Vec::new());
                }
                Ok(vec![ParentVerdict {
                    source_run: "source@manual:one".to_string(),
                    source_session: SessionId::new(),
                    verdict_seq: 3,
                    verdict_ts: 30,
                    outcome: TriggerOutcome::Succeeded,
                    ancestry: vec!["source@manual:one".to_string()],
                }])
            })
        }
    }

    struct Channels(Arc<Shared>);

    impl ChannelOccurrencePort for Channels {
        fn head(&self, _channel: String) -> BoxFuture<'static, Result<u64, String>> {
            Box::pin(async { Ok(0) })
        }

        fn occurrences_after(
            &self,
            channel: String,
            _after_admitted_seq: u64,
            _limit: usize,
        ) -> BoxFuture<'static, Result<Vec<ChannelOccurrence>, String>> {
            let shared = Arc::clone(&self.0);
            Box::pin(async move {
                log(&shared, "channel-read");
                if !shared.armed.load(Ordering::SeqCst) {
                    return Ok(Vec::new());
                }
                Ok(vec![ChannelOccurrence {
                    admitted_seq: 1,
                    channel,
                    event_id: "evt-1".to_string(),
                    topic: None,
                    payload: serde_json::json!({"text": "go"}),
                    ancestry: Vec::new(),
                }])
            })
        }
    }

    struct Sessions(Arc<Shared>);

    impl EventSourcePort for Sessions {
        fn tail(
            &self,
            session: SessionId,
            _after_seq: u64,
            _limit: usize,
        ) -> BoxFuture<'static, Result<EventTail, String>> {
            let shared = Arc::clone(&self.0);
            Box::pin(async move {
                log(&shared, "session-read");
                if !shared.armed.load(Ordering::SeqCst) {
                    return Ok(EventTail {
                        version: 0,
                        events: Vec::new(),
                        terminal: false,
                    });
                }
                Ok(EventTail {
                    version: 1,
                    events: vec![Event {
                        seq: 1,
                        session,
                        epoch: kian_core::model::Epoch(1),
                        ts: 40,
                        kind: kian_core::events::EventKind::TurnStart,
                        bytes: serde_json::json!({}),
                        version: kian_core::events::SCHEMA_VERSION,
                    }],
                    terminal: false,
                })
            })
        }

        fn ancestry(&self, _session: SessionId) -> BoxFuture<'static, Result<Vec<String>, String>> {
            let shared = Arc::clone(&self.0);
            Box::pin(async move {
                log(&shared, "session-ancestry");
                Ok(Vec::new())
            })
        }
    }

    struct Cursors(Arc<Shared>);

    impl TriggerCursorPort for Cursors {
        fn load(
            &self,
            trigger_id: String,
            position: String,
        ) -> BoxFuture<'static, Result<Option<TriggerCursor>, String>> {
            let shared = Arc::clone(&self.0);
            Box::pin(async move {
                Ok(shared
                    .cursors
                    .lock()
                    .unwrap()
                    .get(&(trigger_id, position))
                    .cloned())
            })
        }

        fn store(
            &self,
            trigger_id: String,
            position: String,
            cursor: TriggerCursor,
        ) -> BoxFuture<'static, Result<TriggerCursor, String>> {
            let shared = Arc::clone(&self.0);
            Box::pin(async move {
                shared
                    .cursors
                    .lock()
                    .unwrap()
                    .insert((trigger_id, position), cursor.clone());
                Ok(cursor)
            })
        }

        fn advance(
            &self,
            trigger_id: String,
            position: String,
            _expected_digest: String,
            cursor: TriggerCursor,
        ) -> BoxFuture<'static, Result<(), String>> {
            let shared = Arc::clone(&self.0);
            Box::pin(async move {
                shared
                    .cursors
                    .lock()
                    .unwrap()
                    .insert((trigger_id, position), cursor);
                Ok(())
            })
        }
    }

    struct Runs(Arc<Shared>);

    impl TriggerRunPort for Runs {
        fn admit(
            &self,
            request: TriggerRunRequest,
        ) -> BoxFuture<'static, Result<TriggerAdmissionOutcome, String>> {
            let shared = Arc::clone(&self.0);
            Box::pin(async move {
                log(
                    &shared,
                    match request.trigger_ref.source {
                        TriggerSource::Parent => "parent-admit",
                        TriggerSource::Channel => "channel-admit",
                        TriggerSource::Session => "session-admit",
                    },
                );
                if shared.fail_admit.load(Ordering::SeqCst) {
                    return Err("inbox unavailable".to_string());
                }
                Ok(TriggerAdmissionOutcome::Admitted {
                    run_id: format!("target@{}", request.trigger_ref.slot()),
                    session: SessionId::new(),
                })
            })
        }
    }

    #[tokio::test]
    async fn a_pass_admits_parent_then_channel_then_session() {
        let shared = Arc::new(Shared::default());
        let coordinator = JobTriggerCoordinator::new(
            Arc::new(Parent(Arc::clone(&shared))),
            Arc::new(Channels(Arc::clone(&shared))),
            Arc::new(Sessions(Arc::clone(&shared))),
            Arc::new(Cursors(Arc::clone(&shared))),
            Arc::new(Runs(Arc::clone(&shared))),
        );
        assert!(coordinator.install(vec![
            JobTrigger::Session {
                id: "session-trigger".to_string(),
                job: "target".to_string(),
                session: SessionId::new(),
                kinds: vec!["turn/start".to_string()],
                enabled: true,
            },
            JobTrigger::Channel {
                id: "channel-trigger".to_string(),
                job: "target".to_string(),
                channel: "mail".to_string(),
                matcher: RuleMatcher::Always,
                enabled: true,
            },
            JobTrigger::Parent {
                id: "parent-trigger".to_string(),
                job: "target".to_string(),
                parent: ParentTrigger {
                    job: "source".to_string(),
                    outcomes: vec![TriggerOutcome::Succeeded],
                },
                enabled: true,
            },
        ]));
        coordinator.initialize().await.unwrap();
        shared.log.lock().unwrap().clear();
        shared.armed.store(true, Ordering::SeqCst);
        coordinator.pass().await;
        let log = shared.log.lock().unwrap().clone();
        let parent = log
            .iter()
            .position(|entry| *entry == "parent-admit")
            .unwrap();
        let channel = log
            .iter()
            .position(|entry| *entry == "channel-admit")
            .unwrap();
        let session = log
            .iter()
            .position(|entry| *entry == "session-admit")
            .unwrap();
        assert!(parent < channel && channel < session, "{log:?}");
    }

    #[tokio::test]
    async fn a_failed_admission_leaves_the_session_cursor_unchanged() {
        let shared = Arc::new(Shared::default());
        let source = SessionId::new();
        let coordinator = JobTriggerCoordinator::new(
            Arc::new(Parent(Arc::clone(&shared))),
            Arc::new(Channels(Arc::clone(&shared))),
            Arc::new(Sessions(Arc::clone(&shared))),
            Arc::new(Cursors(Arc::clone(&shared))),
            Arc::new(Runs(Arc::clone(&shared))),
        );
        assert!(coordinator.install(vec![JobTrigger::Session {
            id: "session-trigger".to_string(),
            job: "target".to_string(),
            session: source,
            kinds: vec!["turn/start".to_string()],
            enabled: true,
        }]));
        coordinator.initialize().await.unwrap();
        shared.armed.store(true, Ordering::SeqCst);
        shared.fail_admit.store(true, Ordering::SeqCst);
        let report = coordinator.pass().await;
        assert!(
            report
                .audits
                .iter()
                .any(|audit| audit.outcome == "deferred")
        );
        let position = format!("session:{}", source.0);
        assert_eq!(
            shared
                .cursors
                .lock()
                .unwrap()
                .get(&("session-trigger".to_string(), position))
                .unwrap()
                .after_seq,
            0
        );
    }
}
