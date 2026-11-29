//! Cost projection — a pure read over the event stream and the config
//! price book (ADR-053, phase 0).
//!
//! Nothing here is stored: a session's cost is derived on read from each
//! usage-bearing turn/end, the step/request (or slot/fallback) that names
//! the provider/model that actually produced it, and the pricing section
//! of the config. Editing a price re-renders history; the event stream
//! never records a price. A turn whose usage is unrecognized, or whose
//! model has no price, is counted as unpriced, never silently priced at
//! zero.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;

use kian_core::events::{Event, EventKind};
use kian_core::model::SessionId;
use kian_store::{EventStore, InboxError};
use kian_superagent::job::plan::StepAction;
use kian_superagent::job::status::{self, RunView};
use serde::Serialize;

use crate::config::ServeConfig;
use crate::pricing::{PriceBook, format_micros};
use crate::usage_metrics::usage_totals;

/// Per-session cost totals derived from the event stream.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct SessionCostReport {
    pub session: SessionId,
    /// The price book's display currency; null when no book is configured.
    pub currency: Option<String>,
    /// True when the config carries at least one model price.
    pub pricing_configured: bool,
    pub requests_with_usage: u64,
    /// Usage-bearing turns priced by the book.
    pub priced_requests: u64,
    /// Usage-bearing turns no price could be attached to.
    pub unpriced_requests: u64,
    /// Usage-bearing turns whose usage spelling is unrecognized.
    pub unknown_usage_requests: u64,
    pub input_tokens: u64,
    pub cache_hit_tokens: u64,
    pub cache_miss_tokens: u64,
    pub cache_creation_tokens: u64,
    pub output_tokens: u64,
    /// Priced subtotal in micro-units of the currency; null when nothing
    /// was priced.
    pub cost_micros: Option<u64>,
    /// Sorted provider/model labels that had no price (or unknown when no
    /// step/request named one).
    pub unpriced_models: Vec<String>,
    pub peak_requests: u64,
    pub off_peak_requests: u64,
    /// Usage-bearing maintenance turns (ADR-058: the turn's purpose is
    /// compact) — priced with the same book, reported apart from turns.
    pub maintenance_requests_with_usage: u64,
    /// Priced subtotal of maintenance turns, in micro-units.
    pub maintenance_cost_micros: Option<u64>,
}

/// Whole-store aggregate (the kian cost default shape).
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct CostStatsReport {
    pub sessions: usize,
    pub currency: Option<String>,
    pub pricing_configured: bool,
    pub requests_with_usage: u64,
    pub priced_requests: u64,
    pub unpriced_requests: u64,
    pub unknown_usage_requests: u64,
    pub input_tokens: u64,
    pub cache_hit_tokens: u64,
    pub cache_miss_tokens: u64,
    pub cache_creation_tokens: u64,
    pub output_tokens: u64,
    pub cost_micros: Option<u64>,
    pub unpriced_models: Vec<String>,
    pub peak_requests: u64,
    pub off_peak_requests: u64,
    pub maintenance_requests_with_usage: u64,
    pub maintenance_cost_micros: Option<u64>,
}

impl CostStatsReport {
    /// Folds one session report into the aggregate.
    pub fn add_session(&mut self, s: &SessionCostReport) {
        self.sessions += 1;
        if self.currency.is_none() {
            self.currency.clone_from(&s.currency);
        }
        self.pricing_configured |= s.pricing_configured;
        self.requests_with_usage += s.requests_with_usage;
        self.priced_requests += s.priced_requests;
        self.unpriced_requests += s.unpriced_requests;
        self.unknown_usage_requests += s.unknown_usage_requests;
        self.input_tokens += s.input_tokens;
        self.cache_hit_tokens += s.cache_hit_tokens;
        self.cache_miss_tokens += s.cache_miss_tokens;
        self.cache_creation_tokens += s.cache_creation_tokens;
        self.output_tokens += s.output_tokens;
        if let Some(cost) = s.cost_micros {
            self.cost_micros = Some(self.cost_micros.unwrap_or(0).saturating_add(cost));
        }
        for model in &s.unpriced_models {
            if !self.unpriced_models.contains(model) {
                self.unpriced_models.push(model.clone());
            }
        }
        self.unpriced_models.sort();
        self.peak_requests += s.peak_requests;
        self.off_peak_requests += s.off_peak_requests;
        self.maintenance_requests_with_usage += s.maintenance_requests_with_usage;
        if let Some(cost) = s.maintenance_cost_micros {
            self.maintenance_cost_micros = Some(
                self.maintenance_cost_micros
                    .unwrap_or(0)
                    .saturating_add(cost),
            );
        }
    }
}

#[derive(Debug, Clone)]
struct Target {
    provider: String,
    model: String,
    /// The attempt's own event timestamp: peak/off-peak is decided when the
    /// request flew, not when the turn happened to settle.
    ts: u64,
}

impl Target {
    fn label(&self) -> String {
        format!("{}/{}", self.provider, self.model)
    }
}

fn target_from(value: &serde_json::Value, ts: u64) -> Option<Target> {
    Some(Target {
        provider: value.get("provider")?.as_str()?.to_string(),
        model: value.get("model")?.as_str()?.to_string(),
        ts,
    })
}

/// Derives one session's cost report from its event stream (pure; events
/// must be in seq order). The quote is evaluated at the attempt's own
/// timestamp, so a replay prices peak/off-peak exactly as it happened.
#[must_use]
pub fn session_cost_report(
    session: SessionId,
    events: &[Event],
    book: Option<&PriceBook>,
) -> SessionCostReport {
    let mut report = SessionCostReport {
        session,
        currency: book.map(|b| b.currency().to_string()),
        pricing_configured: book.is_some_and(PriceBook::has_prices),
        ..SessionCostReport::default()
    };
    let mut target: Option<Target> = None;
    for ev in events {
        match ev.kind {
            EventKind::StepRequest => {
                if let Some(t) = target_from(&ev.bytes, ev.ts) {
                    target = Some(t);
                }
            }
            EventKind::SlotFallback => {
                if let Some(t) = ev.bytes.get("to").and_then(|v| target_from(v, ev.ts)) {
                    target = Some(t);
                }
            }
            EventKind::TurnEnd => {
                let Some(usage) = ev.bytes.get("usage").filter(|u| !u.is_null()) else {
                    continue;
                };
                report.requests_with_usage += 1;
                let totals = usage_totals(usage);
                if !totals.recognized() {
                    report.unknown_usage_requests += 1;
                    continue;
                }
                // ADR-058: maintenance turns are usage-bearing turns of
                // their own; totals include them, the report also names them.
                let maintenance =
                    ev.bytes.get("purpose").and_then(|v| v.as_str()) == Some("compact");
                if maintenance {
                    report.maintenance_requests_with_usage += 1;
                }
                report.input_tokens += totals.input_tokens;
                report.cache_hit_tokens += totals.cache_read_input_tokens;
                report.cache_miss_tokens += totals.cache_miss_input_tokens;
                report.cache_creation_tokens += totals.cache_creation_input_tokens;
                report.output_tokens += totals.output_tokens;

                let Some(t) = target.as_ref() else {
                    report.unpriced_requests += 1;
                    if !report.unpriced_models.iter().any(|m| m == "unknown") {
                        report.unpriced_models.push("unknown".to_string());
                    }
                    continue;
                };
                let Some(quote) = book.and_then(|b| b.quote(&t.provider, &t.model, t.ts)) else {
                    report.unpriced_requests += 1;
                    let label = t.label();
                    if !report.unpriced_models.contains(&label) {
                        report.unpriced_models.push(label);
                    }
                    continue;
                };
                let cost = book.expect("quote implies a book").cost_micros(
                    totals.cache_read_input_tokens,
                    totals.cache_miss_input_tokens,
                    totals.output_tokens,
                    &quote,
                );
                report.cost_micros = Some(report.cost_micros.unwrap_or(0).saturating_add(cost));
                if maintenance {
                    report.maintenance_cost_micros = Some(
                        report
                            .maintenance_cost_micros
                            .unwrap_or(0)
                            .saturating_add(cost),
                    );
                }
                report.priced_requests += 1;
                if quote.peak {
                    report.peak_requests += 1;
                } else {
                    report.off_peak_requests += 1;
                }
            }
            _ => {}
        }
    }
    report.unpriced_models.sort();
    report
}

/// The fixed label on every job-scoped cost projection.
pub const JOB_COST_BASIS: &str = "estimate";

/// Whether a cost scope can still change.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobCostState {
    Open,
    Settled,
}

/// How much of a scope's usage is known.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageCoverage {
    Complete,
    Partial,
    Unknown,
}

/// How much of a scope's known usage could be priced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PricingCoverage {
    Complete,
    Partial,
    Unavailable,
}

/// Known token components accumulated at one job scope.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct JobCostTokens {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_input_tokens: u64,
    pub cache_miss_input_tokens: u64,
    pub cache_creation_input_tokens: u64,
}

/// Request counts accumulated at one job scope.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct JobCostRequests {
    pub total: u64,
    pub with_usage: u64,
    pub usage_unknown: u64,
    pub unpriced: u64,
    pub priced: u64,
}

/// The two independent completeness axes of a job cost estimate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct JobCostCoverage {
    pub usage: UsageCoverage,
    pub pricing: PricingCoverage,
}

/// The frozen additive cost object on a run, step or attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct JobCost {
    pub basis: &'static str,
    pub state: JobCostState,
    pub as_of_ms: u64,
    pub tokens: JobCostTokens,
    pub requests: JobCostRequests,
    pub coverage: JobCostCoverage,
    pub priced_subtotal_micros: u64,
    pub estimated_cost_micros: Option<u64>,
    pub currency: Option<String>,
    pub price_book_available: bool,
    #[serde(skip)]
    source_unknown: bool,
}

/// Cost objects for one run and its view scopes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobCostProjection {
    pub run: JobCost,
    pub steps: BTreeMap<String, JobCost>,
    pub attempts: BTreeMap<(String, u32), JobCost>,
}

/// A read-only source of each dispatched child session's committed stream.
pub trait JobChildStreamReader {
    fn read_committed<'a>(
        &'a self,
        child: SessionId,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Event>, String>> + Send + 'a>>;
}

impl JobChildStreamReader for EventStore {
    fn read_committed<'a>(
        &'a self,
        child: SessionId,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<Event>, String>> + Send + 'a>> {
        Box::pin(async move {
            self.rebuild(child)
                .await
                .map_err(|error| format!("child {}: {error}", child.0))
        })
    }
}

/// Derives a run's job-scoped cost without scanning sessions outside its
/// committed dispatch records.
pub async fn job_cost_report<R: JobChildStreamReader + ?Sized>(
    reader: &R,
    view: &RunView,
    run_events: &[Event],
    book: Option<&PriceBook>,
) -> JobCostProjection {
    let indexed = dispatch_index(run_events);
    let actions: BTreeMap<&str, StepAction> = view
        .steps
        .iter()
        .map(|step| (step.id.as_str(), step.action))
        .collect();
    let mut seen_children = BTreeSet::new();
    let mut children = BTreeMap::new();
    for dispatch in indexed.values() {
        if actions.get(dispatch.step.as_str()) != Some(&StepAction::Agent)
            || !seen_children.insert(dispatch.child)
        {
            continue;
        }
        let events = reader.read_committed(dispatch.child).await;
        children.insert(dispatch.child, events);
    }
    job_cost_from_child_streams(view, run_events, &children, book)
}

/// Folds already-read child streams into the run, step and attempt cost
/// objects. A failed read remains an explicit unknown source.
#[must_use]
pub fn job_cost_from_child_streams(
    view: &RunView,
    run_events: &[Event],
    children: &BTreeMap<SessionId, Result<Vec<Event>, String>>,
    book: Option<&PriceBook>,
) -> JobCostProjection {
    let dispatch_log = dispatch_index(run_events);
    let mut cutoffs = BTreeMap::new();
    for verdict in status::step_verdicts(run_events) {
        cutoffs
            .entry((verdict.step, verdict.attempt))
            .or_insert(verdict.at_ms);
    }
    let run_horizon = run_events
        .iter()
        .map(|event| event.ts)
        .max()
        .unwrap_or(view.started_ms);
    let mut seen_children = BTreeSet::new();
    let mut attempts = BTreeMap::new();

    for step in &view.steps {
        for attempt in &step.attempts {
            let key = (step.id.clone(), attempt.attempt);
            let cutoff = cutoffs.get(&key).copied();
            let cost = if step.action == StepAction::Agent {
                match dispatch_log.get(&key) {
                    Some(dispatch) if seen_children.insert(dispatch.child) => {
                        match children.get(&dispatch.child) {
                            Some(Ok(events)) => attempt_cost(events, cutoff, run_horizon, book),
                            Some(Err(_)) | None => unknown_attempt_cost(cutoff, run_horizon, book),
                        }
                    }
                    _ => empty_cost(
                        if cutoff.is_some() {
                            JobCostState::Settled
                        } else {
                            JobCostState::Open
                        },
                        cutoff.unwrap_or(run_horizon),
                        book,
                    ),
                }
            } else {
                empty_cost(JobCostState::Settled, cutoff.unwrap_or(run_horizon), book)
            };
            attempts.insert(key, cost);
        }
    }

    let mut steps = BTreeMap::new();
    for step in &view.steps {
        let scoped: Vec<&JobCost> = step
            .attempts
            .iter()
            .filter_map(|attempt| attempts.get(&(step.id.clone(), attempt.attempt)))
            .collect();
        let state = if matches!(
            step.state,
            status::StepState::Settled | status::StepState::Skipped
        ) {
            JobCostState::Settled
        } else {
            JobCostState::Open
        };
        let as_of = scoped
            .iter()
            .map(|cost| cost.as_of_ms)
            .max()
            .unwrap_or_else(|| {
                status::run_verdict(run_events).map_or(run_horizon, |verdict| verdict.at_ms)
            });
        steps.insert(step.id.clone(), sum_costs(&scoped, state, as_of, book));
    }

    let scoped: Vec<&JobCost> = steps.values().collect();
    let verdict = status::run_verdict(run_events);
    let state = if view.outcome.is_some() || verdict.is_some() {
        JobCostState::Settled
    } else {
        JobCostState::Open
    };
    let as_of = scoped
        .iter()
        .map(|cost| cost.as_of_ms)
        .max()
        .unwrap_or(run_horizon);
    let as_of = if state == JobCostState::Settled {
        verdict
            .as_ref()
            .map_or(view.ended_ms.unwrap_or(as_of), |v| v.at_ms)
    } else {
        as_of
    };
    let run = sum_costs(&scoped, state, as_of, book);
    JobCostProjection {
        run,
        steps,
        attempts,
    }
}

fn dispatch_index(events: &[Event]) -> BTreeMap<(String, u32), status::DispatchRecord> {
    let mut indexed = BTreeMap::new();
    for dispatch in status::dispatches(events) {
        indexed
            .entry((dispatch.step.clone(), dispatch.attempt))
            .or_insert(dispatch);
    }
    indexed
}

fn empty_cost(state: JobCostState, as_of_ms: u64, book: Option<&PriceBook>) -> JobCost {
    let price_book_available = book.is_some_and(PriceBook::has_prices);
    let mut cost = JobCost {
        basis: JOB_COST_BASIS,
        state,
        as_of_ms,
        tokens: JobCostTokens::default(),
        requests: JobCostRequests::default(),
        coverage: JobCostCoverage {
            usage: UsageCoverage::Complete,
            pricing: PricingCoverage::Complete,
        },
        priced_subtotal_micros: 0,
        estimated_cost_micros: None,
        currency: if price_book_available {
            book.map(|book| book.currency().to_string())
        } else {
            None
        },
        price_book_available,
        source_unknown: false,
    };
    finalize_cost(&mut cost);
    cost
}

fn unknown_attempt_cost(
    cutoff: Option<u64>,
    run_horizon: u64,
    book: Option<&PriceBook>,
) -> JobCost {
    let state = if cutoff.is_some() {
        JobCostState::Settled
    } else {
        JobCostState::Open
    };
    let mut cost = empty_cost(state, cutoff.unwrap_or(run_horizon), book);
    cost.source_unknown = true;
    finalize_cost(&mut cost);
    cost
}

fn attempt_cost(
    events: &[Event],
    cutoff: Option<u64>,
    run_horizon: u64,
    book: Option<&PriceBook>,
) -> JobCost {
    let state = if cutoff.is_some() {
        JobCostState::Settled
    } else {
        JobCostState::Open
    };
    let mut cost = empty_cost(state, cutoff.unwrap_or(run_horizon), book);
    let mut target: Option<Target> = None;
    for event in events {
        match event.kind {
            EventKind::StepRequest => {
                if let Some(found) = target_from(&event.bytes, event.ts) {
                    target = Some(found);
                }
            }
            EventKind::SlotFallback => {
                if let Some(found) = event
                    .bytes
                    .get("to")
                    .and_then(|value| target_from(value, event.ts))
                {
                    target = Some(found);
                }
            }
            EventKind::TurnEnd => {
                if cutoff.is_some_and(|cutoff| event.ts > cutoff) {
                    continue;
                }
                cost.as_of_ms = cost.as_of_ms.max(event.ts);
                cost.requests.total = cost.requests.total.saturating_add(1);
                let Some(usage) = event.bytes.get("usage").filter(|usage| !usage.is_null()) else {
                    cost.requests.usage_unknown = cost.requests.usage_unknown.saturating_add(1);
                    continue;
                };
                cost.requests.with_usage = cost.requests.with_usage.saturating_add(1);
                let (totals, complete) = job_usage_totals(usage);
                cost.tokens.input_tokens =
                    cost.tokens.input_tokens.saturating_add(totals.input_tokens);
                cost.tokens.output_tokens = cost
                    .tokens
                    .output_tokens
                    .saturating_add(totals.output_tokens);
                cost.tokens.cache_read_input_tokens = cost
                    .tokens
                    .cache_read_input_tokens
                    .saturating_add(totals.cache_read_input_tokens);
                cost.tokens.cache_miss_input_tokens = cost
                    .tokens
                    .cache_miss_input_tokens
                    .saturating_add(totals.cache_miss_input_tokens);
                cost.tokens.cache_creation_input_tokens = cost
                    .tokens
                    .cache_creation_input_tokens
                    .saturating_add(totals.cache_creation_input_tokens);
                if !complete {
                    cost.requests.usage_unknown = cost.requests.usage_unknown.saturating_add(1);
                    continue;
                }
                let Some(quote) = target.as_ref().and_then(|target| {
                    book.and_then(|book| book.quote(&target.provider, &target.model, target.ts))
                }) else {
                    cost.requests.unpriced = cost.requests.unpriced.saturating_add(1);
                    continue;
                };
                let priced = book.expect("quote implies a book").cost_micros(
                    totals.cache_read_input_tokens,
                    totals.cache_miss_input_tokens,
                    totals.output_tokens,
                    &quote,
                );
                cost.requests.priced = cost.requests.priced.saturating_add(1);
                cost.priced_subtotal_micros = cost.priced_subtotal_micros.saturating_add(priced);
            }
            _ => {}
        }
    }
    finalize_cost(&mut cost);
    cost
}

fn job_usage_totals(usage: &serde_json::Value) -> (crate::usage_metrics::UsageTotals, bool) {
    let totals = usage_totals(usage);
    if !usage.is_object() {
        return (totals, false);
    }
    let input = numeric_alias(usage, &["input_tokens", "prompt_tokens"]);
    let output = numeric_alias(usage, &["output_tokens", "completion_tokens"]);
    let optional_valid = [
        "cache_read_input_tokens",
        "prompt_cache_hit_tokens",
        "cache_miss_input_tokens",
        "prompt_cache_miss_tokens",
        "cache_creation_input_tokens",
    ]
    .iter()
    .all(|key| usage.get(*key).is_none_or(serde_json::Value::is_u64));
    let details_valid = match usage.get("prompt_tokens_details") {
        None => true,
        Some(details) => match details.get("cached_tokens") {
            None => details.is_object(),
            Some(tokens) => tokens.is_u64(),
        },
    };
    (totals, input && output && optional_valid && details_valid)
}

fn numeric_alias(usage: &serde_json::Value, keys: &[&str]) -> bool {
    keys.iter()
        .any(|key| usage.get(*key).is_some_and(serde_json::Value::is_u64))
}

fn sum_costs(
    costs: &[&JobCost],
    state: JobCostState,
    as_of_ms: u64,
    book: Option<&PriceBook>,
) -> JobCost {
    let mut total = empty_cost(state, as_of_ms, book);
    for cost in costs {
        total.tokens.input_tokens = total
            .tokens
            .input_tokens
            .saturating_add(cost.tokens.input_tokens);
        total.tokens.output_tokens = total
            .tokens
            .output_tokens
            .saturating_add(cost.tokens.output_tokens);
        total.tokens.cache_read_input_tokens = total
            .tokens
            .cache_read_input_tokens
            .saturating_add(cost.tokens.cache_read_input_tokens);
        total.tokens.cache_miss_input_tokens = total
            .tokens
            .cache_miss_input_tokens
            .saturating_add(cost.tokens.cache_miss_input_tokens);
        total.tokens.cache_creation_input_tokens = total
            .tokens
            .cache_creation_input_tokens
            .saturating_add(cost.tokens.cache_creation_input_tokens);
        total.requests.total = total.requests.total.saturating_add(cost.requests.total);
        total.requests.with_usage = total
            .requests
            .with_usage
            .saturating_add(cost.requests.with_usage);
        total.requests.usage_unknown = total
            .requests
            .usage_unknown
            .saturating_add(cost.requests.usage_unknown);
        total.requests.unpriced = total
            .requests
            .unpriced
            .saturating_add(cost.requests.unpriced);
        total.requests.priced = total.requests.priced.saturating_add(cost.requests.priced);
        total.priced_subtotal_micros = total
            .priced_subtotal_micros
            .saturating_add(cost.priced_subtotal_micros);
        total.source_unknown |= cost.source_unknown;
        total.as_of_ms = total.as_of_ms.max(cost.as_of_ms);
    }
    finalize_cost(&mut total);
    total
}

fn finalize_cost(cost: &mut JobCost) {
    cost.coverage.usage = if cost.source_unknown {
        if cost.requests.total == 0 {
            UsageCoverage::Unknown
        } else {
            UsageCoverage::Partial
        }
    } else if cost.requests.usage_unknown == 0 {
        UsageCoverage::Complete
    } else if cost.requests.usage_unknown >= cost.requests.total {
        UsageCoverage::Unknown
    } else {
        UsageCoverage::Partial
    };
    cost.coverage.pricing = if !cost.price_book_available {
        PricingCoverage::Unavailable
    } else if cost.source_unknown || cost.requests.priced != cost.requests.total {
        PricingCoverage::Partial
    } else {
        PricingCoverage::Complete
    };
    cost.estimated_cost_micros = (cost.price_book_available
        && !cost.source_unknown
        && cost.requests.priced == cost.requests.total)
        .then_some(cost.priced_subtotal_micros);
}

/// Derives the whole-store aggregate: every session with events, rebuilt
/// and folded into one report. Optionally restricted to one session.
pub async fn cost_stats_report(
    store: &kian_store::EventStore,
    only: Option<SessionId>,
    book: Option<&PriceBook>,
) -> Result<CostStatsReport, InboxError> {
    let sessions = match only {
        Some(s) => vec![s],
        None => crate::cache_metrics::sessions_with_events(store).await?,
    };
    let mut report = CostStatsReport::default();
    for session in sessions {
        let events = store.rebuild(session).await?;
        report.add_session(&session_cost_report(session, &events, book));
    }
    Ok(report)
}

/// Renders the human-readable kian cost output (deterministic: a pure
/// function of the report).
#[must_use]
pub fn render_cost_stats(report: &CostStatsReport) -> String {
    let cost = match (&report.currency, report.cost_micros) {
        (Some(currency), Some(micros)) => format_micros(currency, micros),
        _ if !report.pricing_configured => "n/a (no pricing configured)".to_string(),
        _ => "n/a (no priced requests)".to_string(),
    };
    let mut out = format!(
        "sessions                {}\nrequests with usage     {}\npriced requests         {}\nunpriced requests       {}\nunknown usage requests  {}\ninput tokens            {}\ncache hit tokens        {}\ncache miss tokens       {}\ncache creation tokens   {}\noutput tokens           {}\npeak requests           {}\noff-peak requests       {}\ncost                    {}\n",
        report.sessions,
        report.requests_with_usage,
        report.priced_requests,
        report.unpriced_requests,
        report.unknown_usage_requests,
        report.input_tokens,
        report.cache_hit_tokens,
        report.cache_miss_tokens,
        report.cache_creation_tokens,
        report.output_tokens,
        report.peak_requests,
        report.off_peak_requests,
        cost,
    );
    if report.maintenance_requests_with_usage > 0 {
        let maintenance_cost = match (&report.currency, report.maintenance_cost_micros) {
            (Some(currency), Some(micros)) => format_micros(currency, micros),
            _ => "n/a".to_string(),
        };
        out.push_str(&format!(
            "maintenance requests    {}\nmaintenance cost        {}\n",
            report.maintenance_requests_with_usage, maintenance_cost
        ));
    }
    if !report.unpriced_models.is_empty() {
        out.push_str(&format!(
            "unpriced models         {}\n",
            report.unpriced_models.join(",")
        ));
    }
    out
}

/// Runs kian cost: loads the config (fail-closed), opens the configured
/// store for reading, derives the report and renders it (human-readable,
/// or JSON with json = true). Mirrors run_usage_stats.
pub async fn run_cost(
    config_path: &std::path::Path,
    session: Option<SessionId>,
    json: bool,
) -> Result<String, String> {
    let config = ServeConfig::load(config_path).map_err(|e| format!("config: {e}"))?;
    let book = config.price_book().map_err(|e| format!("config: {e}"))?;
    let book = book.has_prices().then_some(&book);
    let store = if config.storage.is_postgres() {
        let url_env = &config
            .storage
            .postgres
            .as_ref()
            .expect("validated: postgres mode requires the section")
            .url_env;
        let url = std::env::var(url_env)
            .ok()
            .filter(|v| !v.trim().is_empty())
            .ok_or_else(|| format!("{url_env} (the postgres URL) is not set"))?;
        kian_store::EventStore::open_postgres_read_only(&url)
            .await
            .map_err(|e| format!("store: {e}"))?
    } else {
        kian_store::EventStore::open(&config.storage.sqlite)
            .await
            .map_err(|e| format!("store: {e}"))?
    };
    if let Some(session) = session
        && let Some(m) = store
            .archived_session(session)
            .await
            .map_err(|e| format!("archive marker read: {e}"))?
    {
        store.close().await;
        return Err(format!(
            "session {} is archived (online rows removed; package {}):              its usage history lives in the package — restore it first —              kian session import {} --db <fresh.sqlite>",
            session.0, m.package_path, m.package_path
        ));
    }
    let report = cost_stats_report(&store, session, book)
        .await
        .map_err(|e| format!("cost: {e}"))?;
    store.close().await;

    if json {
        return serde_json::to_string_pretty(&report).map_err(|e| e.to_string());
    }
    Ok(render_cost_stats(&report))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use chrono::TimeZone;
    use serde_json::json;
    use uuid::Uuid;

    use super::{
        CostStatsReport, JobChildStreamReader, JobCostState, PricingCoverage, UsageCoverage,
        cost_stats_report, job_cost_from_child_streams, job_cost_report, render_cost_stats,
        session_cost_report,
    };
    use crate::pricing::{PriceEntryConfig, PricingConfig};
    use kian_core::events::{Event, EventKind, SCHEMA_VERSION};
    use kian_core::model::{Epoch, SessionId};
    use kian_superagent::job::outcome::{AttemptOutcome, RunOutcome};
    use kian_superagent::job::plan::StepAction;
    use kian_superagent::job::status::{
        self, AttemptView, RunStatus, StatusBasis, StepState, StepView,
    };

    struct B {
        session: SessionId,
        seq: u64,
        events: Vec<Event>,
    }

    impl B {
        fn new() -> Self {
            Self {
                session: SessionId(Uuid::nil()),
                seq: 1,
                events: Vec::new(),
            }
        }

        fn push_at(&mut self, kind: EventKind, ts: u64, bytes: serde_json::Value) {
            self.events.push(Event {
                seq: self.seq,
                session: self.session,
                epoch: Epoch(1),
                ts,
                kind,
                bytes,
                version: SCHEMA_VERSION,
            });
            self.seq += 1;
        }

        fn step(&mut self, provider: &str, model: &str) {
            let ts = 1_000 + self.seq;
            self.step_at(ts, provider, model);
        }

        fn step_at(&mut self, ts: u64, provider: &str, model: &str) {
            self.push_at(
                EventKind::StepRequest,
                ts,
                json!({"provider": provider, "model": model, "body": {}}),
            );
        }

        fn fallback(&mut self, provider: &str, model: &str) {
            self.push_at(
                EventKind::SlotFallback,
                1_000 + self.seq,
                json!({"slot": "main", "from": {"provider": "a", "model": "b"}, "to": {"provider": provider, "model": model}}),
            );
        }

        fn turn(&mut self, ts: u64, usage: serde_json::Value) {
            self.push_at(
                EventKind::TurnEnd,
                ts,
                json!({"iteration": 0, "outcome": "final_answer", "usage": usage}),
            );
        }

        fn build(&self) -> Vec<Event> {
            self.events.clone()
        }
    }

    fn peak_book() -> crate::pricing::PriceBook {
        let cfg = PricingConfig {
            models: [(
                "deepseek/deepseek-flash".to_string(),
                PriceEntryConfig {
                    cache_hit: 0.003,
                    cache_miss: 0.15,
                    output: 0.6,
                },
            )]
            .into_iter()
            .collect(),
            peak_windows: vec![crate::pricing::PeakWindowConfig {
                weekdays: vec![crate::pricing::WeekdayName::Mon],
                start: "01:00".into(),
                end: "04:00".into(),
                timezone: "UTC".into(),
            }],
            ..PricingConfig::default()
        };
        cfg.book().unwrap()
    }

    fn book() -> crate::pricing::PriceBook {
        PricingConfig {
            models: [(
                "deepseek/deepseek-flash".to_string(),
                PriceEntryConfig {
                    cache_hit: 0.003,
                    cache_miss: 0.15,
                    output: 0.6,
                },
            )]
            .into_iter()
            .collect(),
            ..PricingConfig::default()
        }
        .book()
        .unwrap()
    }

    #[test]
    fn off_peak_usage_is_priced_exactly() {
        let mut b = B::new();
        b.step("deepseek", "deepseek-flash");
        b.turn(
            1_000,
            json!({"prompt_tokens": 1000, "completion_tokens": 10,
                   "prompt_cache_hit_tokens": 800, "prompt_cache_miss_tokens": 200}),
        );
        let book = book();
        let r = session_cost_report(SessionId(Uuid::nil()), &b.build(), Some(&book));
        assert_eq!(r.priced_requests, 1);
        assert_eq!(r.unpriced_requests, 0);
        // 800 * $0.003/M + 200 * $0.15/M + 10 * $0.6/M = $0.000038.
        assert_eq!(r.cost_micros, Some(38));
        assert_eq!(r.cache_hit_tokens, 800);
        assert_eq!(r.cache_miss_tokens, 200);
        assert_eq!(r.off_peak_requests, 1);
        assert!(r.unpriced_models.is_empty());
    }

    #[test]
    fn peak_window_doubles_the_quote_at_the_attempt_timestamp() {
        let mut b = B::new();
        // 2026-11-23 02:00 UTC, Monday, inside 01:00-04:00.
        let ts = chrono::Utc
            .with_ymd_and_hms(2026, 11, 23, 2, 0, 0)
            .unwrap()
            .timestamp_millis() as u64;
        b.step_at(ts, "deepseek", "deepseek-flash");
        // The turn settles after the window closed; the attempt still owns
        // the peak quote.
        let settled = ts + 4 * 60 * 60 * 1_000;
        b.turn(
            settled,
            json!({"prompt_tokens": 1000, "completion_tokens": 10,
                   "prompt_cache_hit_tokens": 800, "prompt_cache_miss_tokens": 200}),
        );
        let book = peak_book();
        let r = session_cost_report(SessionId(Uuid::nil()), &b.build(), Some(&book));
        assert_eq!(r.cost_micros, Some(77));
        assert_eq!(r.peak_requests, 1);
        assert_eq!(r.off_peak_requests, 0);
    }

    #[test]
    fn an_off_peak_attempt_stays_off_peak_even_if_the_turn_settles_in_a_window() {
        let mut b = B::new();
        // 2026-11-22 12:00 UTC, Sunday, outside every window.
        let attempt = chrono::Utc
            .with_ymd_and_hms(2026, 11, 22, 12, 0, 0)
            .unwrap()
            .timestamp_millis() as u64;
        // 2026-11-23 02:00 UTC, Monday, inside 01:00-04:00.
        let settled = chrono::Utc
            .with_ymd_and_hms(2026, 11, 23, 2, 0, 0)
            .unwrap()
            .timestamp_millis() as u64;
        b.step_at(attempt, "deepseek", "deepseek-flash");
        b.turn(
            settled,
            json!({"prompt_tokens": 1000, "completion_tokens": 10,
                   "prompt_cache_hit_tokens": 800, "prompt_cache_miss_tokens": 200}),
        );
        let book = peak_book();
        let r = session_cost_report(SessionId(Uuid::nil()), &b.build(), Some(&book));
        assert_eq!(r.cost_micros, Some(38));
        assert_eq!(r.peak_requests, 0);
        assert_eq!(r.off_peak_requests, 1);
    }

    #[test]
    fn fallback_target_owns_the_turn_cost() {
        let mut b = B::new();
        b.step("primary", "unpriced");
        b.fallback("deepseek", "deepseek-flash");
        b.turn(
            1_000,
            json!({"prompt_tokens": 10, "completion_tokens": 1,
                   "prompt_cache_hit_tokens": 0, "prompt_cache_miss_tokens": 10}),
        );
        let book = book();
        let r = session_cost_report(SessionId(Uuid::nil()), &b.build(), Some(&book));
        assert_eq!(r.priced_requests, 1);
        assert_eq!(r.unpriced_requests, 0);
        assert_eq!(r.cost_micros, Some(2));
    }

    #[test]
    fn unpriced_and_unknown_usage_are_counted_not_priced() {
        let mut b = B::new();
        b.step("deepseek", "deepseek-flash");
        b.turn(
            1_000,
            json!({"prompt_tokens": 10, "completion_tokens": 1,
                             "prompt_cache_hit_tokens": 0, "prompt_cache_miss_tokens": 10}),
        );
        b.step("other", "model");
        b.turn(1_000, json!({"prompt_tokens": 10, "completion_tokens": 1}));
        b.turn(1_000, json!({"weird": true}));
        let book = book();
        let r = session_cost_report(SessionId(Uuid::nil()), &b.build(), Some(&book));
        assert_eq!(r.requests_with_usage, 3);
        assert_eq!(r.priced_requests, 1);
        assert_eq!(r.unpriced_requests, 1);
        assert_eq!(r.unknown_usage_requests, 1);
        assert_eq!(r.unpriced_models, vec!["other/model".to_string()]);
        assert_eq!(r.cost_micros, Some(2));
    }

    #[test]
    fn maintenance_turns_are_priced_apart_from_turns() {
        let mut b = B::new();
        b.step("deepseek", "deepseek-flash");
        b.turn(1_000, json!({"prompt_tokens": 10, "completion_tokens": 1}));
        b.push_at(
            EventKind::TurnEnd,
            1_100,
            json!({"iteration": 0, "purpose": "compact", "outcome": "compacted",
                   "usage": {"prompt_tokens": 10, "completion_tokens": 1}}),
        );
        let r = session_cost_report(SessionId(Uuid::nil()), &b.build(), Some(&book()));
        assert_eq!(r.requests_with_usage, 2);
        assert_eq!(r.priced_requests, 2);
        assert_eq!(r.maintenance_requests_with_usage, 1);
        assert_eq!(
            r.cost_micros,
            Some(4),
            "the total still includes maintenance"
        );
        assert_eq!(r.maintenance_cost_micros, Some(2));
    }

    #[test]
    fn absent_book_reports_no_cost() {
        let mut b = B::new();
        b.step("deepseek", "deepseek-flash");
        b.turn(1_000, json!({"prompt_tokens": 10, "completion_tokens": 1}));
        let r = session_cost_report(SessionId(Uuid::nil()), &b.build(), None);
        assert_eq!(r.requests_with_usage, 1);
        assert_eq!(r.unpriced_requests, 1);
        assert_eq!(r.cost_micros, None);
        assert!(!r.pricing_configured);
        let rendered = render_cost_stats(&CostStatsReport {
            sessions: 1,
            ..CostStatsReport::default()
        });
        assert!(rendered.contains("n/a (no pricing configured)"));
    }

    #[tokio::test]
    async fn aggregate_over_a_real_store_folds_sessions() {
        let dir = std::env::temp_dir().join(format!("kian-cost-unit-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let store = kian_store::EventStore::open(dir.join("cost.db"))
            .await
            .unwrap();
        let a = SessionId::new();
        let mut b = B::new();
        b.session = a;
        b.push_at(EventKind::SessionCreated, 1, json!({}));
        b.step("deepseek", "deepseek-flash");
        b.turn(
            1_000,
            json!({"prompt_tokens": 10, "completion_tokens": 1,
                             "prompt_cache_hit_tokens": 0, "prompt_cache_miss_tokens": 10}),
        );
        for ev in b.build() {
            let head = store.head(a).await.unwrap();
            store
                .append(
                    a,
                    ev,
                    kian_store::AppendGuard {
                        epoch: Epoch(1),
                        expected_seq: head.next_seq,
                    },
                )
                .await
                .unwrap();
        }
        let book = book();
        let report = cost_stats_report(&store, None, Some(&book)).await.unwrap();
        assert_eq!(report.sessions, 1);
        assert_eq!(report.priced_requests, 1);
        assert_eq!(report.cost_micros, Some(2));
        assert_eq!(report.currency.as_deref(), Some("USD"));
        store.close().await;
        std::fs::remove_dir_all(&dir).ok();
    }

    fn job_event(seq: u64, ts: u64, kind: EventKind, bytes: serde_json::Value) -> Event {
        Event {
            seq,
            session: SessionId(Uuid::nil()),
            epoch: Epoch(1),
            ts,
            kind,
            bytes,
            version: SCHEMA_VERSION,
        }
    }

    fn dispatch_event(seq: u64, ts: u64, step: &str, attempt: u32, child: SessionId) -> Event {
        job_event(
            seq,
            ts,
            EventKind::ThreadStarted,
            json!({
                "thread_id": Uuid::from_u128(attempt as u128).to_string(),
                "worker": child.0.to_string(),
                "exec_worker": format!("worker-{attempt}"),
                "job": {"step": step, "attempt": attempt},
            }),
        )
    }

    fn step_verdict_event(seq: u64, ts: u64, step: &str, attempt: u32) -> Event {
        job_event(
            seq,
            ts,
            EventKind::EvidenceVerdict,
            json!({
                "gate": format!("step:{step}"),
                "passed": true,
                "attempt": attempt.saturating_sub(1),
                "job": {"step": step, "attempt": attempt, "outcome": "failed"},
            }),
        )
    }

    fn run_verdict_event(seq: u64, ts: u64) -> Event {
        job_event(
            seq,
            ts,
            EventKind::EvidenceVerdict,
            json!({
                "gate": "run",
                "passed": false,
                "job": {"outcome": "failed", "steps": []},
            }),
        )
    }

    fn child_event(
        child: SessionId,
        seq: u64,
        ts: u64,
        kind: EventKind,
        bytes: serde_json::Value,
    ) -> Event {
        Event {
            seq,
            session: child,
            epoch: Epoch(1),
            ts,
            kind,
            bytes,
            version: SCHEMA_VERSION,
        }
    }

    fn request_event(child: SessionId, seq: u64, ts: u64, provider: &str, model: &str) -> Event {
        child_event(
            child,
            seq,
            ts,
            EventKind::StepRequest,
            json!({"provider": provider, "model": model, "body": {}}),
        )
    }

    fn turn_event(child: SessionId, seq: u64, ts: u64, usage: Option<serde_json::Value>) -> Event {
        let mut bytes = json!({"iteration": 0, "outcome": "final_answer"});
        if let Some(usage) = usage {
            bytes["usage"] = usage;
        }
        child_event(child, seq, ts, EventKind::TurnEnd, bytes)
    }

    fn attempt_view(
        attempt: u32,
        started_ms: u64,
        ended_ms: Option<u64>,
        outcome: Option<AttemptOutcome>,
    ) -> AttemptView {
        AttemptView {
            attempt,
            worker: Some(format!("worker-{attempt}")),
            started_ms: Some(started_ms),
            ended_ms,
            outcome,
            gate: ended_ms.map(|_| "step:work".to_string()),
            checks: None,
        }
    }

    fn step_view(
        id: &str,
        action: StepAction,
        state: StepState,
        attempts: Vec<AttemptView>,
    ) -> StepView {
        StepView {
            id: id.to_string(),
            action,
            state,
            attempts,
            next_due_ms: None,
            gate: None,
            checks: None,
        }
    }

    fn view_for(steps: Vec<StepView>) -> status::RunView {
        status::RunView {
            run_id: "digest@manual:COST".to_string(),
            job_id: "digest".to_string(),
            slot: "manual:COST".to_string(),
            trigger: "manual".to_string(),
            plan_source: None,
            plan_author: None,
            plan_digest: "sha256:test".to_string(),
            outcome: Some(RunOutcome::Failed),
            status: RunStatus::Failed,
            status_basis: StatusBasis::StreamOnly,
            reason: Some("step_failed".to_string()),
            started_ms: 1,
            ended_ms: Some(100),
            steps,
            publish: Vec::new(),
        }
    }

    #[test]
    fn usage_unknown_unpriced_and_priced_requests_stay_distinct() {
        let child = SessionId(Uuid::from_u128(501));
        let run_events = vec![
            dispatch_event(1, 5, "work", 1, child),
            step_verdict_event(2, 30, "work", 1),
            run_verdict_event(3, 40),
        ];
        let view = view_for(vec![step_view(
            "work",
            StepAction::Agent,
            StepState::Settled,
            vec![attempt_view(1, 5, Some(30), Some(AttemptOutcome::Failed))],
        )]);
        let children = BTreeMap::from([(
            child,
            Ok(vec![
                request_event(child, 1, 6, "deepseek", "deepseek-flash"),
                turn_event(
                    child,
                    2,
                    7,
                    Some(json!({"prompt_tokens": 10, "completion_tokens": 1})),
                ),
                request_event(child, 3, 8, "other", "model"),
                turn_event(
                    child,
                    4,
                    9,
                    Some(json!({"prompt_tokens": 5, "completion_tokens": 2})),
                ),
                turn_event(child, 5, 10, None),
            ]),
        )]);

        let projection = job_cost_from_child_streams(&view, &run_events, &children, Some(&book()));
        let cost = &projection.attempts[&("work".to_string(), 1)];
        assert_eq!(cost.requests.total, 3);
        assert_eq!(cost.requests.with_usage, 2);
        assert_eq!(cost.requests.usage_unknown, 1);
        assert_eq!(cost.requests.unpriced, 1);
        assert_eq!(cost.requests.priced, 1);
        assert_eq!(cost.tokens.input_tokens, 15);
        assert_eq!(cost.tokens.output_tokens, 3);
        assert_eq!(cost.tokens.cache_miss_input_tokens, 15);
        assert_eq!(cost.priced_subtotal_micros, 2);
        assert_eq!(cost.estimated_cost_micros, None);
        assert_eq!(cost.coverage.usage, UsageCoverage::Partial);
        assert_eq!(cost.coverage.pricing, PricingCoverage::Partial);
        assert_eq!(projection.steps["work"], *cost);
        assert_eq!(projection.run.requests, cost.requests);
        assert_eq!(projection.run.tokens, cost.tokens);
        assert_eq!(projection.run.estimated_cost_micros, None);
        assert_eq!(projection.run.as_of_ms, 40);
    }

    #[test]
    fn first_verdict_cutoff_includes_equal_timestamp_and_excludes_late_usage() {
        let child = SessionId(Uuid::from_u128(502));
        let run_events = vec![
            dispatch_event(1, 5, "work", 1, child),
            step_verdict_event(2, 30, "work", 1),
            run_verdict_event(3, 40),
        ];
        let view = view_for(vec![step_view(
            "work",
            StepAction::Agent,
            StepState::Settled,
            vec![attempt_view(
                1,
                5,
                Some(30),
                Some(AttemptOutcome::Succeeded),
            )],
        )]);
        let children = BTreeMap::from([(
            child,
            Ok(vec![
                request_event(child, 1, 10, "deepseek", "deepseek-flash"),
                turn_event(
                    child,
                    2,
                    20,
                    Some(json!({"prompt_tokens": 10, "completion_tokens": 1})),
                ),
                turn_event(
                    child,
                    3,
                    30,
                    Some(json!({"prompt_tokens": 10, "completion_tokens": 1})),
                ),
                turn_event(
                    child,
                    4,
                    31,
                    Some(json!({"prompt_tokens": 1000, "completion_tokens": 100})),
                ),
            ]),
        )]);

        let projection = job_cost_from_child_streams(&view, &run_events, &children, Some(&book()));
        let cost = &projection.attempts[&("work".to_string(), 1)];
        assert_eq!(cost.requests.total, 2);
        assert_eq!(cost.requests.priced, 2);
        assert_eq!(cost.tokens.input_tokens, 20);
        assert_eq!(cost.tokens.output_tokens, 2);
        assert_eq!(cost.as_of_ms, 30);
        assert_eq!(cost.state, JobCostState::Settled);
    }

    #[test]
    fn a_verdict_less_attempt_is_open_and_keeps_committed_usage() {
        let child = SessionId(Uuid::from_u128(503));
        let run_events = vec![dispatch_event(1, 5, "work", 1, child)];
        let mut view = view_for(vec![step_view(
            "work",
            StepAction::Agent,
            StepState::Dispatched,
            vec![attempt_view(1, 5, None, None)],
        )]);
        view.outcome = None;
        view.status = RunStatus::Running;
        view.ended_ms = None;
        let children = BTreeMap::from([(
            child,
            Ok(vec![
                request_event(child, 1, 10, "deepseek", "deepseek-flash"),
                turn_event(
                    child,
                    2,
                    25,
                    Some(json!({"prompt_tokens": 10, "completion_tokens": 1})),
                ),
            ]),
        )]);

        let projection = job_cost_from_child_streams(&view, &run_events, &children, Some(&book()));
        let cost = &projection.attempts[&("work".to_string(), 1)];
        assert_eq!(cost.state, JobCostState::Open);
        assert_eq!(cost.as_of_ms, 25);
        assert_eq!(cost.requests.priced, 1);
        assert_eq!(projection.run.state, JobCostState::Open);
    }

    #[test]
    fn retries_are_summed_across_every_insufficient_outcome() {
        let outcomes = [
            AttemptOutcome::Failed,
            AttemptOutcome::TimedOut,
            AttemptOutcome::Interrupted,
            AttemptOutcome::NeedsOperator,
        ];
        let mut run_events = Vec::new();
        let mut attempts = Vec::new();
        let mut children = BTreeMap::new();
        for (index, outcome) in outcomes.into_iter().enumerate() {
            let attempt = index as u32 + 1;
            let child = SessionId(Uuid::from_u128(600 + attempt as u128));
            run_events.push(dispatch_event(
                attempt as u64 * 2 - 1,
                attempt as u64 * 10,
                "work",
                attempt,
                child,
            ));
            run_events.push(step_verdict_event(
                attempt as u64 * 2,
                attempt as u64 * 10 + 5,
                "work",
                attempt,
            ));
            attempts.push(attempt_view(
                attempt,
                attempt as u64 * 10,
                Some(attempt as u64 * 10 + 5),
                Some(outcome),
            ));
            children.insert(
                child,
                Ok(vec![
                    request_event(child, 1, 11, "deepseek", "deepseek-flash"),
                    turn_event(
                        child,
                        2,
                        12,
                        Some(json!({"prompt_tokens": 10, "completion_tokens": 1})),
                    ),
                ]),
            );
        }
        run_events.push(run_verdict_event(20, 60));
        let view = view_for(vec![step_view(
            "work",
            StepAction::Agent,
            StepState::Settled,
            attempts,
        )]);

        let projection = job_cost_from_child_streams(&view, &run_events, &children, Some(&book()));
        assert_eq!(projection.attempts.len(), 4);
        assert_eq!(projection.steps["work"].requests.total, 4);
        assert_eq!(projection.steps["work"].requests.priced, 4);
        assert_eq!(projection.steps["work"].tokens.input_tokens, 40);
        assert_eq!(projection.steps["work"].priced_subtotal_micros, 8);
        assert_eq!(projection.run.priced_subtotal_micros, 8);
    }

    #[test]
    fn conductor_actions_are_zero_but_an_agent_publish_costs_its_turns() {
        let deliver_child = SessionId(Uuid::from_u128(701));
        let retired_child = SessionId(Uuid::from_u128(702));
        let agent_child = SessionId(Uuid::from_u128(703));
        let run_events = vec![
            dispatch_event(1, 10, "deliver", 1, deliver_child),
            dispatch_event(2, 20, "retired-publish", 1, retired_child),
            dispatch_event(3, 30, "agent-publish", 1, agent_child),
            run_verdict_event(4, 80),
        ];
        let view = view_for(vec![
            step_view(
                "deliver",
                StepAction::Deliver,
                StepState::Settled,
                vec![attempt_view(
                    1,
                    10,
                    Some(15),
                    Some(AttemptOutcome::Succeeded),
                )],
            ),
            step_view(
                "retired-publish",
                StepAction::Publish,
                StepState::Settled,
                vec![attempt_view(
                    1,
                    20,
                    Some(25),
                    Some(AttemptOutcome::Succeeded),
                )],
            ),
            step_view(
                "agent-publish",
                StepAction::Agent,
                StepState::Settled,
                vec![attempt_view(
                    1,
                    30,
                    Some(70),
                    Some(AttemptOutcome::Succeeded),
                )],
            ),
        ]);
        let children = BTreeMap::from([
            (
                deliver_child,
                Ok(vec![turn_event(
                    deliver_child,
                    1,
                    12,
                    Some(json!({"prompt_tokens": 1000, "completion_tokens": 100})),
                )]),
            ),
            (
                retired_child,
                Ok(vec![turn_event(
                    retired_child,
                    1,
                    22,
                    Some(json!({"prompt_tokens": 1000, "completion_tokens": 100})),
                )]),
            ),
            (
                agent_child,
                Ok(vec![
                    request_event(agent_child, 1, 31, "deepseek", "deepseek-flash"),
                    turn_event(
                        agent_child,
                        2,
                        40,
                        Some(json!({"prompt_tokens": 10, "completion_tokens": 1})),
                    ),
                ]),
            ),
        ]);

        let projection = job_cost_from_child_streams(&view, &run_events, &children, Some(&book()));
        assert_eq!(projection.steps["deliver"].requests.total, 0);
        assert_eq!(projection.steps["deliver"].priced_subtotal_micros, 0);
        assert_eq!(projection.steps["retired-publish"].requests.total, 0);
        assert_eq!(projection.steps["agent-publish"].requests.total, 1);
        assert_eq!(projection.steps["agent-publish"].priced_subtotal_micros, 2);
        assert_eq!(projection.run.requests.total, 1);
        assert_eq!(projection.run.priced_subtotal_micros, 2);
    }

    #[test]
    fn an_unreadable_child_is_unknown_not_zero() {
        let child = SessionId(Uuid::from_u128(704));
        let run_events = vec![
            dispatch_event(1, 5, "work", 1, child),
            step_verdict_event(2, 30, "work", 1),
            run_verdict_event(3, 40),
        ];
        let view = view_for(vec![step_view(
            "work",
            StepAction::Agent,
            StepState::Settled,
            vec![attempt_view(1, 5, Some(30), Some(AttemptOutcome::Failed))],
        )]);
        let children = BTreeMap::from([(child, Err("read failed".to_string()))]);

        let projection = job_cost_from_child_streams(&view, &run_events, &children, Some(&book()));
        let cost = &projection.attempts[&("work".to_string(), 1)];
        assert_eq!(cost.requests.total, 0);
        assert_eq!(cost.coverage.usage, UsageCoverage::Unknown);
        assert_eq!(cost.coverage.pricing, PricingCoverage::Partial);
        assert_eq!(cost.estimated_cost_micros, None);
        assert_eq!(projection.run.coverage.usage, UsageCoverage::Unknown);
    }

    #[test]
    fn malformed_usage_marks_missing_fields_unknown_but_keeps_known_tokens() {
        let child = SessionId(Uuid::from_u128(705));
        let run_events = vec![
            dispatch_event(1, 5, "work", 1, child),
            step_verdict_event(2, 30, "work", 1),
            run_verdict_event(3, 40),
        ];
        let view = view_for(vec![step_view(
            "work",
            StepAction::Agent,
            StepState::Settled,
            vec![attempt_view(1, 5, Some(30), Some(AttemptOutcome::Failed))],
        )]);
        let children = BTreeMap::from([(
            child,
            Ok(vec![
                request_event(child, 1, 10, "deepseek", "deepseek-flash"),
                turn_event(
                    child,
                    2,
                    20,
                    Some(json!({"input_tokens": "bad", "completion_tokens": 5})),
                ),
            ]),
        )]);

        let projection = job_cost_from_child_streams(&view, &run_events, &children, Some(&book()));
        let cost = &projection.attempts[&("work".to_string(), 1)];
        assert_eq!(cost.requests.with_usage, 1);
        assert_eq!(cost.requests.usage_unknown, 1);
        assert_eq!(cost.tokens.output_tokens, 5);
        assert_eq!(cost.tokens.input_tokens, 0);
        assert_eq!(cost.estimated_cost_micros, None);
    }

    #[test]
    fn absent_price_book_keeps_known_tokens_and_reports_no_cost() {
        let child = SessionId(Uuid::from_u128(706));
        let run_events = vec![
            dispatch_event(1, 5, "work", 1, child),
            step_verdict_event(2, 30, "work", 1),
            run_verdict_event(3, 40),
        ];
        let view = view_for(vec![step_view(
            "work",
            StepAction::Agent,
            StepState::Settled,
            vec![attempt_view(
                1,
                5,
                Some(30),
                Some(AttemptOutcome::Succeeded),
            )],
        )]);
        let children = BTreeMap::from([(
            child,
            Ok(vec![
                request_event(child, 1, 10, "deepseek", "deepseek-flash"),
                turn_event(
                    child,
                    2,
                    20,
                    Some(json!({"prompt_tokens": 10, "completion_tokens": 1})),
                ),
            ]),
        )]);

        let projection = job_cost_from_child_streams(&view, &run_events, &children, None);
        let cost = &projection.attempts[&("work".to_string(), 1)];
        assert_eq!(cost.tokens.input_tokens, 10);
        assert_eq!(cost.tokens.cache_miss_input_tokens, 10);
        assert_eq!(cost.tokens.output_tokens, 1);
        assert_eq!(cost.requests.unpriced, 1);
        assert_eq!(cost.priced_subtotal_micros, 0);
        assert_eq!(cost.estimated_cost_micros, None);
        assert_eq!(cost.currency, None);
        assert!(!cost.price_book_available);
        assert_eq!(cost.coverage.usage, UsageCoverage::Complete);
        assert_eq!(cost.coverage.pricing, PricingCoverage::Unavailable);
    }

    #[test]
    fn a_fallback_is_priced_as_the_target_that_actually_ran() {
        let child = SessionId(Uuid::from_u128(707));
        let peak = chrono::Utc
            .with_ymd_and_hms(2026, 11, 23, 2, 0, 0)
            .unwrap()
            .timestamp_millis() as u64;
        let run_events = vec![
            dispatch_event(1, 5, "work", 1, child),
            step_verdict_event(2, peak + 10, "work", 1),
            run_verdict_event(3, peak + 20),
        ];
        let view = view_for(vec![step_view(
            "work",
            StepAction::Agent,
            StepState::Settled,
            vec![attempt_view(
                1,
                5,
                Some(peak + 10),
                Some(AttemptOutcome::Succeeded),
            )],
        )]);
        let children = BTreeMap::from([(
            child,
            Ok(vec![
                request_event(child, 1, peak - 10, "primary", "unpriced"),
                child_event(
                    child,
                    2,
                    peak,
                    EventKind::SlotFallback,
                    json!({
                        "slot": "main",
                        "from": {"provider": "primary", "model": "unpriced"},
                        "to": {"provider": "deepseek", "model": "deepseek-flash"},
                    }),
                ),
                turn_event(
                    child,
                    3,
                    peak + 1,
                    Some(json!({
                        "prompt_tokens": 1000,
                        "completion_tokens": 10,
                        "prompt_cache_hit_tokens": 800,
                        "prompt_cache_miss_tokens": 200,
                    })),
                ),
            ]),
        )]);

        let projection =
            job_cost_from_child_streams(&view, &run_events, &children, Some(&peak_book()));
        let cost = &projection.attempts[&("work".to_string(), 1)];
        assert_eq!(cost.requests.priced, 1);
        assert_eq!(cost.requests.unpriced, 0);
        assert_eq!(cost.priced_subtotal_micros, 77);
        assert_eq!(cost.estimated_cost_micros, Some(77));
    }

    struct CountingReader {
        calls: AtomicUsize,
        child: SessionId,
        events: Vec<Event>,
    }

    impl JobChildStreamReader for CountingReader {
        fn read_committed<'a>(
            &'a self,
            child: SessionId,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<Event>, String>> + Send + 'a>,
        > {
            assert_eq!(child, self.child);
            let calls = &self.calls;
            let events = self.events.clone();
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(events)
            })
        }
    }

    #[tokio::test]
    async fn duplicate_dispatches_are_read_once_and_counted_once() {
        let child = SessionId(Uuid::from_u128(708));
        let run_events = vec![
            dispatch_event(1, 5, "work", 1, child),
            dispatch_event(2, 6, "work", 1, child),
            step_verdict_event(3, 30, "work", 1),
            run_verdict_event(4, 40),
        ];
        let view = view_for(vec![step_view(
            "work",
            StepAction::Agent,
            StepState::Settled,
            vec![attempt_view(
                1,
                5,
                Some(30),
                Some(AttemptOutcome::Succeeded),
            )],
        )]);
        let reader = CountingReader {
            calls: AtomicUsize::new(0),
            child,
            events: vec![
                request_event(child, 1, 10, "deepseek", "deepseek-flash"),
                turn_event(
                    child,
                    2,
                    20,
                    Some(json!({"prompt_tokens": 10, "completion_tokens": 1})),
                ),
            ],
        };

        let projection = job_cost_report(&reader, &view, &run_events, Some(&book())).await;
        assert_eq!(reader.calls.load(Ordering::SeqCst), 1);
        assert_eq!(projection.run.requests.total, 1);
        assert_eq!(projection.run.tokens.input_tokens, 10);
    }
}
