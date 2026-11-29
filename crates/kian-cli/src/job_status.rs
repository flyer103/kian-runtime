//! Rebuildable admitted-run index for `kian job list` and
//! `kian job status <job>` (JOB-MODEL §15.2).
//!
//! The index is a read cache over A1 rows. It is never consulted by
//! execution, placement or settlement, and losing it loses no fact: a cold
//! read discovers every run from the bounded global admitted-input read,
//! then folds each run's own stream when it exists.

use std::collections::BTreeMap;

use kian_core::model::SessionId;
use kian_store::EventStore;
use kian_superagent::job::plan;
use kian_superagent::job::status::{self, JobMarker, RunStatus};
use serde_json::Value;

use crate::cost::{self, JobCostProjection};
use crate::pricing::PriceBook;

/// The largest admitted-event slice one cold index rebuild reads. The store
/// read is ordered and bounded; this limit only bounds the convenience
/// surface, never execution or truth.
pub const RUN_INDEX_SCAN_LIMIT: u64 = 100_000;

/// One run discovered from its A1 marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunIndexEntry {
    pub run_id: String,
    pub job_id: String,
    pub slot: String,
    pub session: SessionId,
    pub started_ms: u64,
    pub status: RunStatus,
}

/// One status read, including the exact committed-prefix version and the
/// same view/cost objects the CLI renders.
#[derive(Debug, Clone)]
pub(crate) struct JobStatusRead {
    pub version: u64,
    pub view: status::RunView,
    pub cost: JobCostProjection,
}

impl JobStatusRead {
    /// The serving envelope (ADR-088): `{"version","view"}`. The view is
    /// assembled by the CLI's one renderer, never a second wire model.
    pub(crate) fn envelope_json(&self) -> Value {
        serde_json::json!({
            "version": self.version,
            "view": super::view_json(&self.view, &self.cost),
        })
    }

    /// A pending admission has no stream event yet.
    pub(crate) fn pending(&self) -> bool {
        self.version == 0
    }
}

/// Why one exact run could not be served.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum JobStatusReadError {
    InvalidParams,
    Unknown { run: String },
    Archived { run: String },
    InvalidMarker { run: String, detail: String },
    Internal(String),
}

impl std::fmt::Display for JobStatusReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidParams => write!(f, "run id must be canonical `{{job}}@{{slot}}`"),
            Self::Unknown { run } => write!(
                f,
                "run {run} was never admitted: no inbox row or valid job marker exists"
            ),
            Self::Archived { run } => write!(
                f,
                "run {run} is archived (online range removed); use the archive package / `kian session import`"
            ),
            Self::InvalidMarker { run, detail } => {
                write!(f, "run {run} carries an invalid job marker: {detail}")
            }
            Self::Internal(detail) => write!(f, "{detail}"),
        }
    }
}

fn marker_identity_error(run: &str, marker: &JobMarker, job: &str, slot: &str) -> Option<String> {
    if marker.run_id == run && marker.job_id == job && marker.slot == slot {
        None
    } else {
        Some(format!(
            "the frozen marker names run `{}` (job `{}`, slot `{}`)",
            marker.run_id, marker.job_id, marker.slot
        ))
    }
}

/// Read one job run from its exact derived session. This is the one
/// assembly used by the CLI and the serving surfaces: committed stream
/// prefix, pending-row fallback and the job-scoped cost projection.
pub(crate) async fn read_status(
    store: &EventStore,
    run: &str,
    price_book: Option<&PriceBook>,
) -> Result<JobStatusRead, JobStatusReadError> {
    let Some((job, slot)) = run.split_once('@') else {
        return Err(JobStatusReadError::InvalidParams);
    };
    if job.is_empty() || slot.is_empty() {
        return Err(JobStatusReadError::InvalidParams);
    }
    let session = plan::run_session(job, slot);
    match store.archived_session(session).await {
        Ok(Some(_)) => {
            return Err(JobStatusReadError::Archived {
                run: run.to_string(),
            });
        }
        Ok(None) => {}
        Err(error) => {
            return Err(JobStatusReadError::Internal(format!(
                "run {run}: archive marker read: {error}"
            )));
        }
    }

    let events = store
        .rebuild(session)
        .await
        .map_err(|error| JobStatusReadError::Internal(format!("run {run}: {error}")))?;
    if events.is_empty() {
        let key = plan::run_input_key(run);
        let rows = store
            .input_rows(session)
            .await
            .map_err(|error| JobStatusReadError::Internal(format!("run {run}: {error}")))?;
        let Some(row) = rows
            .into_iter()
            .find(|row| row.idempotency_key.as_deref() == Some(key.as_str()))
        else {
            return Err(JobStatusReadError::Unknown {
                run: run.to_string(),
            });
        };
        let Some(marker_value) = row.payload.get(status::JOB_KEY) else {
            return Err(JobStatusReadError::Unknown {
                run: run.to_string(),
            });
        };
        let marker = status::parse_marker(marker_value).map_err(|error| {
            JobStatusReadError::InvalidMarker {
                run: run.to_string(),
                detail: error.to_string(),
            }
        })?;
        if let Some(detail) = marker_identity_error(run, &marker, job, slot) {
            return Err(JobStatusReadError::InvalidMarker {
                run: run.to_string(),
                detail,
            });
        }
        let plan_source = marker_value
            .get("plan_source")
            .and_then(Value::as_str)
            .map(str::to_string);
        let plan_author = marker_value
            .get("plan_author")
            .and_then(Value::as_str)
            .map(str::to_string);
        let view = status::pending_view(&marker, plan_source, plan_author, row.admitted_at);
        let cost = cost::job_cost_report(store, &view, &[], price_book).await;
        return Ok(JobStatusRead {
            version: 0,
            view,
            cost,
        });
    }

    let marker = match status::marker(&events) {
        None => {
            return Err(JobStatusReadError::Unknown {
                run: run.to_string(),
            });
        }
        Some(Err(error)) => {
            return Err(JobStatusReadError::InvalidMarker {
                run: run.to_string(),
                detail: error.to_string(),
            });
        }
        Some(Ok(marker)) => marker,
    };
    if let Some(detail) = marker_identity_error(run, &marker, job, slot) {
        return Err(JobStatusReadError::InvalidMarker {
            run: run.to_string(),
            detail,
        });
    }
    let view = status::view(&events).ok_or_else(|| {
        JobStatusReadError::Internal(format!("run {run}: job projection could not be assembled"))
    })?;
    let cost = cost::job_cost_report(store, &view, &events, price_book).await;
    let version = events
        .last()
        .map(|event| event.seq)
        .ok_or_else(|| JobStatusReadError::Internal(format!("run {run}: empty stream prefix")))?;
    Ok(JobStatusRead {
        version,
        view,
        cost,
    })
}

/// Runs keyed by id plus the newest-first ordering needed by job lookups.
#[derive(Debug, Clone, Default)]
pub struct RunIndex {
    runs: BTreeMap<String, RunIndexEntry>,
    by_job: BTreeMap<String, Vec<String>>,
    pub truncated: bool,
}

impl RunIndex {
    /// The most recent run admitted for a job, independent of trigger.
    #[must_use]
    pub fn last_run(&self, job_id: &str) -> Option<&RunIndexEntry> {
        self.by_job
            .get(job_id)
            .and_then(|runs| runs.first())
            .and_then(|run_id| self.runs.get(run_id))
    }
}

/// Rebuild the index from admitted run rows. The run-key row is the A1
/// authority; a consumed session is folded from its stream, while an
/// unconsumed row yields the same pending view the direct CLI reports.
pub async fn rebuild(store: &EventStore) -> Result<RunIndex, String> {
    let rows = store
        .input_rows_across_sessions(RUN_INDEX_SCAN_LIMIT)
        .await
        .map_err(|error| format!("admitted run index: {error}"))?;
    let truncated = rows.len() as u64 == RUN_INDEX_SCAN_LIMIT;
    let mut admitted: BTreeMap<SessionId, (u64, JobMarker)> = BTreeMap::new();
    for row in rows {
        let Some(marker_value) = row.payload.get(status::JOB_KEY) else {
            continue;
        };
        let Ok(marker) = status::parse_marker(marker_value) else {
            continue;
        };
        let expected_key = plan::run_input_key(&marker.run_id);
        if row.idempotency_key.as_deref() != Some(expected_key.as_str()) {
            continue;
        }
        admitted
            .entry(row.session)
            .or_insert((row.admitted_at, marker));
    }

    let mut index = RunIndex {
        truncated,
        ..RunIndex::default()
    };
    for (session, (admitted_at, marker)) in admitted {
        let events = store
            .rebuild(session)
            .await
            .map_err(|error| format!("run index session {}: {error}", session.0))?;
        let view = if events.is_empty() {
            status::pending_view(&marker, None, None, admitted_at)
        } else {
            let Some(view) = status::view(&events) else {
                continue;
            };
            view
        };
        let entry = RunIndexEntry {
            run_id: view.run_id.clone(),
            job_id: view.job_id.clone(),
            slot: view.slot.clone(),
            session,
            started_ms: view.started_ms,
            status: view.status,
        };
        index
            .by_job
            .entry(entry.job_id.clone())
            .or_default()
            .push(entry.run_id.clone());
        index.runs.insert(entry.run_id.clone(), entry);
    }
    for run_ids in index.by_job.values_mut() {
        run_ids.sort_by(|left, right| {
            let left = &index.runs[left];
            let right = &index.runs[right];
            right
                .started_ms
                .cmp(&left.started_ms)
                .then_with(|| right.run_id.cmp(&left.run_id))
        });
    }
    Ok(index)
}
