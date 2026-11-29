//! Read-only exact cross-run dependency lookup (ADR-096).
//!
//! The frozen plan names `(job, slot, step)`; this module turns the target
//! run's committed facts into one readiness decision. It never writes the
//! target stream and never imports the CLI's bounded run index.

use futures::future::BoxFuture;
use kian_core::model::SessionId;

use crate::job::outcome::RunOutcome;
use crate::job::plan::{JobPlan, RunDependency, run_id, run_session};
use crate::job::status::JobMarker;

/// The maximum number of target runs one cycle probe may visit.
pub const MAX_LOOKUP_CHAIN: usize = 128;

/// One committed run verdict as a dependency reader needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunVerdictFact {
    pub outcome: RunOutcome,
    pub plan_digest: String,
}

/// One committed step verdict as a dependency reader needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepVerdictFact {
    pub step: String,
    pub attempt: u32,
    pub outcome: Option<crate::job::outcome::AttemptOutcome>,
}

/// The exact committed facts of one target run.
#[derive(Debug, Clone, PartialEq)]
pub struct RunSnapshot {
    pub session: SessionId,
    pub marker: JobMarker,
    pub run_verdict: Option<RunVerdictFact>,
    pub step_verdicts: Vec<StepVerdictFact>,
}

/// Why a target snapshot could not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunLookupError {
    /// A transient adapter/store failure. Readiness remains pending.
    Unreadable(String),
    /// A present identity disagrees with the exact reference.
    IdentityConflict(String),
    /// The port is not mounted or cannot serve this deployment.
    Unsupported(String),
}

/// Read-only access to exact run facts.
pub trait RunLookupPort: Send + Sync {
    fn lookup(
        &self,
        job: String,
        slot: String,
    ) -> BoxFuture<'static, Result<Option<RunSnapshot>, RunLookupError>>;
}

/// The fail-closed default for assemblies without a lookup adapter.
#[derive(Debug, Default)]
pub struct UnmountedRunLookupPort;

impl RunLookupPort for UnmountedRunLookupPort {
    fn lookup(
        &self,
        _job: String,
        _slot: String,
    ) -> BoxFuture<'static, Result<Option<RunSnapshot>, RunLookupError>> {
        Box::pin(async {
            Err(RunLookupError::Unsupported(
                "run lookup port is not mounted".to_string(),
            ))
        })
    }
}

/// The closed detail set of a failed cross-run edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DependencyFailure {
    RunNotFound,
    RunUnreadable,
    RunFailed,
    StepFailed,
    UnverifiedNotAccepted,
    RunIdentityConflict,
    DependencyCycle,
}

impl DependencyFailure {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RunNotFound => "run_not_found",
            Self::RunUnreadable => "run_unreadable",
            Self::RunFailed => "run_failed",
            Self::StepFailed => "step_failed",
            Self::UnverifiedNotAccepted => "unverified_not_accepted",
            Self::RunIdentityConflict => "run_identity_conflict",
            Self::DependencyCycle => "dependency_cycle",
        }
    }
}

/// A cross-run edge's current readiness.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DependencyGate {
    Satisfied,
    /// Still absent, still running, or transiently unreadable. If the defer
    /// bound expires while this state holds, its detail is the failure.
    Pending(DependencyFailure),
    /// A committed fact proves the edge can never become satisfied.
    Failed(DependencyFailure),
}

/// Evaluate every exact run edge on one step.
pub async fn evaluate_all(
    lookup: &dyn RunLookupPort,
    consumer_run_id: &str,
    dependencies: &[RunDependency],
) -> DependencyGate {
    let mut pending = None;
    for dependency in dependencies {
        match evaluate(lookup, consumer_run_id, dependency).await {
            DependencyGate::Satisfied => {}
            DependencyGate::Failed(failure) => return DependencyGate::Failed(failure),
            DependencyGate::Pending(failure) => {
                pending.get_or_insert(failure);
            }
        };
    }
    pending.map_or(DependencyGate::Satisfied, DependencyGate::Pending)
}

/// Evaluate one exact run/step edge against the target's committed facts.
pub async fn evaluate(
    lookup: &dyn RunLookupPort,
    consumer_run_id: &str,
    dependency: &RunDependency,
) -> DependencyGate {
    let expected_run_id = run_id(&dependency.job, &dependency.slot);
    if expected_run_id == consumer_run_id {
        return DependencyGate::Failed(DependencyFailure::DependencyCycle);
    }
    if lookup_chain_cycles(lookup, consumer_run_id, &dependency.job, &dependency.slot).await {
        return DependencyGate::Failed(DependencyFailure::DependencyCycle);
    }

    let snapshot = match lookup
        .lookup(dependency.job.clone(), dependency.slot.clone())
        .await
    {
        Ok(Some(snapshot)) => snapshot,
        Ok(None) => return DependencyGate::Pending(DependencyFailure::RunNotFound),
        Err(RunLookupError::IdentityConflict(_)) => {
            return DependencyGate::Failed(DependencyFailure::RunIdentityConflict);
        }
        Err(RunLookupError::Unreadable(_)) | Err(RunLookupError::Unsupported(_)) => {
            return DependencyGate::Pending(DependencyFailure::RunUnreadable);
        }
    };

    if snapshot.session != run_session(&dependency.job, &dependency.slot)
        || snapshot.marker.run_id != expected_run_id
        || snapshot.marker.job_id != dependency.job
        || snapshot.marker.slot != dependency.slot
        || snapshot.marker.plan.id != dependency.job
        || snapshot.marker.plan_digest != snapshot.marker.plan.digest()
    {
        return DependencyGate::Failed(DependencyFailure::RunIdentityConflict);
    }

    let Some(run_verdict) = snapshot.run_verdict.as_ref() else {
        return DependencyGate::Pending(DependencyFailure::RunFailed);
    };
    if run_verdict.plan_digest != snapshot.marker.plan_digest {
        return DependencyGate::Failed(DependencyFailure::RunIdentityConflict);
    }

    if matches!(
        run_verdict.outcome,
        RunOutcome::Failed | RunOutcome::Cancelled
    ) {
        return DependencyGate::Failed(DependencyFailure::RunFailed);
    }
    if run_verdict.outcome == RunOutcome::Unverified && !dependency.accept_unverified {
        return DependencyGate::Failed(DependencyFailure::UnverifiedNotAccepted);
    }

    let Some(step_outcome) = latest_step_outcome(&snapshot, &dependency.step) else {
        return DependencyGate::Failed(DependencyFailure::StepFailed);
    };
    if step_outcome == crate::job::outcome::AttemptOutcome::Unverified
        && !dependency.accept_unverified
    {
        return DependencyGate::Failed(DependencyFailure::UnverifiedNotAccepted);
    }
    match (run_verdict.outcome, step_outcome) {
        (RunOutcome::Succeeded, crate::job::outcome::AttemptOutcome::Succeeded)
        | (RunOutcome::Unverified, crate::job::outcome::AttemptOutcome::Unverified) => {
            DependencyGate::Satisfied
        }
        _ => DependencyGate::Failed(DependencyFailure::StepFailed),
    }
}

fn latest_step_outcome(
    snapshot: &RunSnapshot,
    step: &str,
) -> Option<crate::job::outcome::AttemptOutcome> {
    snapshot
        .step_verdicts
        .iter()
        .filter(|verdict| verdict.step == step)
        .max_by_key(|verdict| verdict.attempt)
        .and_then(|verdict| verdict.outcome)
}

async fn lookup_chain_cycles(
    lookup: &dyn RunLookupPort,
    consumer_run_id: &str,
    target_job: &str,
    target_slot: &str,
) -> bool {
    let mut path = vec![consumer_run_id.to_string()];
    let mut visited = 0;
    lookup_chain_cycles_inner(lookup, target_job, target_slot, &mut path, &mut visited).await
}

fn lookup_chain_cycles_inner<'a>(
    lookup: &'a dyn RunLookupPort,
    job: &'a str,
    slot: &'a str,
    path: &'a mut Vec<String>,
    visited: &'a mut usize,
) -> BoxFuture<'a, bool> {
    Box::pin(async move {
        let expected = run_id(job, slot);
        if path.iter().any(|seen| seen == &expected) {
            return true;
        }
        if *visited >= MAX_LOOKUP_CHAIN {
            return true;
        }
        *visited += 1;

        let snapshot = match lookup.lookup(job.to_string(), slot.to_string()).await {
            Ok(Some(snapshot)) => snapshot,
            Ok(None)
            | Err(RunLookupError::Unreadable(_))
            | Err(RunLookupError::Unsupported(_))
            | Err(RunLookupError::IdentityConflict(_)) => return false,
        };
        if snapshot.session != run_session(job, slot)
            || snapshot.marker.run_id != expected
            || snapshot.marker.job_id != job
            || snapshot.marker.slot != slot
            || snapshot.marker.plan.id != job
            || snapshot.marker.plan_digest != snapshot.marker.plan.digest()
        {
            return false;
        }

        path.push(expected);
        for dependency in dependency_targets(&snapshot.marker.plan) {
            if lookup_chain_cycles_inner(lookup, &dependency.job, &dependency.slot, path, visited)
                .await
            {
                return true;
            }
        }
        path.pop();
        false
    })
}

fn dependency_targets(plan: &JobPlan) -> impl Iterator<Item = &RunDependency> {
    plan.steps
        .iter()
        .flat_map(|step| step.depends_on_runs.iter())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::{Value, json};

    use super::*;
    use crate::job::outcome::AttemptOutcome;
    use crate::job::plan::JobPlan;
    use crate::job::status;

    const JOB: &str = "consumer";
    const SLOT: &str = "manual:T1";

    struct FakeLookup {
        runs: BTreeMap<String, RunSnapshot>,
        errors: BTreeMap<String, RunLookupError>,
    }

    impl RunLookupPort for FakeLookup {
        fn lookup(
            &self,
            job: String,
            slot: String,
        ) -> BoxFuture<'static, Result<Option<RunSnapshot>, RunLookupError>> {
            let key = run_id(&job, &slot);
            let run = self.runs.get(&key).cloned();
            let error = self.errors.get(&key).cloned();
            Box::pin(async move {
                if let Some(error) = error {
                    Err(error)
                } else {
                    Ok(run)
                }
            })
        }
    }

    fn plan(id: &str, depends_on_runs: Value) -> JobPlan {
        serde_json::from_value(json!({
            "id": id,
            "steps": [{
                "id": "main",
                "prompt": "work",
                "depends_on_runs": depends_on_runs,
                "verify": [{"check": "final_message_present"}]
            }]
        }))
        .expect("valid plan")
    }

    fn snapshot(
        job: &str,
        slot: &str,
        plan: JobPlan,
        run_outcome: Option<RunOutcome>,
        step_outcome: Option<AttemptOutcome>,
    ) -> RunSnapshot {
        let marker = status::parse_marker(&status::marker_payload(job, slot, "manual", &plan))
            .expect("marker");
        RunSnapshot {
            session: run_session(job, slot),
            run_verdict: run_outcome.map(|outcome| RunVerdictFact {
                outcome,
                plan_digest: marker.plan_digest.clone(),
            }),
            marker,
            step_verdicts: step_outcome
                .map(|outcome| {
                    vec![StepVerdictFact {
                        step: "main".to_string(),
                        attempt: 1,
                        outcome: Some(outcome),
                    }]
                })
                .unwrap_or_default(),
        }
    }

    fn edge(job: &str, accept_unverified: bool) -> RunDependency {
        RunDependency {
            job: job.to_string(),
            slot: "manual:UP".to_string(),
            step: "main".to_string(),
            accept_unverified,
        }
    }

    #[tokio::test]
    async fn the_closed_success_set_distinguishes_accepted_unverified() {
        let upstream_plan = plan("upstream", json!([]));
        let mut lookup = FakeLookup {
            runs: BTreeMap::new(),
            errors: BTreeMap::new(),
        };
        lookup.runs.insert(
            run_id("upstream", "manual:UP"),
            snapshot(
                "upstream",
                "manual:UP",
                upstream_plan.clone(),
                Some(RunOutcome::Unverified),
                Some(AttemptOutcome::Unverified),
            ),
        );
        assert_eq!(
            evaluate(&lookup, &run_id(JOB, SLOT), &edge("upstream", false)).await,
            DependencyGate::Failed(DependencyFailure::UnverifiedNotAccepted)
        );
        assert_eq!(
            evaluate(&lookup, &run_id(JOB, SLOT), &edge("upstream", true)).await,
            DependencyGate::Satisfied
        );
    }

    #[tokio::test]
    async fn missing_and_unreadable_targets_remain_pending_until_the_bound() {
        let mut lookup = FakeLookup {
            runs: BTreeMap::new(),
            errors: BTreeMap::new(),
        };
        assert_eq!(
            evaluate(&lookup, &run_id(JOB, SLOT), &edge("upstream", false)).await,
            DependencyGate::Pending(DependencyFailure::RunNotFound)
        );
        lookup.errors.insert(
            run_id("upstream", "manual:UP"),
            RunLookupError::Unreadable("store offline".into()),
        );
        assert_eq!(
            evaluate(&lookup, &run_id(JOB, SLOT), &edge("upstream", false)).await,
            DependencyGate::Pending(DependencyFailure::RunUnreadable)
        );
    }

    #[tokio::test]
    async fn a_frozen_chain_back_to_the_consumer_is_a_cycle() {
        let upstream = snapshot(
            "upstream",
            "manual:UP",
            plan(
                "upstream",
                json!([{"job": JOB, "slot": SLOT, "step": "main"}]),
            ),
            Some(RunOutcome::Succeeded),
            Some(AttemptOutcome::Succeeded),
        );
        let lookup = FakeLookup {
            runs: BTreeMap::from([(run_id("upstream", "manual:UP"), upstream)]),
            errors: BTreeMap::new(),
        };
        assert_eq!(
            evaluate(&lookup, &run_id(JOB, SLOT), &edge("upstream", false)).await,
            DependencyGate::Failed(DependencyFailure::DependencyCycle)
        );
    }

    #[tokio::test]
    async fn committed_identity_and_non_success_pairs_map_to_the_closed_details() {
        let upstream_plan = plan("upstream", json!([]));
        let key = run_id("upstream", "manual:UP");
        let mut upstream = snapshot(
            "upstream",
            "manual:UP",
            upstream_plan,
            Some(RunOutcome::Succeeded),
            Some(AttemptOutcome::Succeeded),
        );
        let mut lookup = FakeLookup {
            runs: BTreeMap::from([(key.clone(), upstream.clone())]),
            errors: BTreeMap::new(),
        };
        assert_eq!(
            evaluate(&lookup, &run_id(JOB, SLOT), &edge("upstream", false)).await,
            DependencyGate::Satisfied
        );

        upstream.run_verdict.as_mut().unwrap().outcome = RunOutcome::Failed;
        lookup.runs.insert(key.clone(), upstream.clone());
        assert_eq!(
            evaluate(&lookup, &run_id(JOB, SLOT), &edge("upstream", false)).await,
            DependencyGate::Failed(DependencyFailure::RunFailed)
        );

        upstream.run_verdict.as_mut().unwrap().outcome = RunOutcome::Succeeded;
        upstream.step_verdicts[0].outcome = Some(AttemptOutcome::Failed);
        lookup.runs.insert(key.clone(), upstream.clone());
        assert_eq!(
            evaluate(&lookup, &run_id(JOB, SLOT), &edge("upstream", false)).await,
            DependencyGate::Failed(DependencyFailure::StepFailed)
        );

        upstream.marker.run_id = "another@manual:UP".to_string();
        lookup.runs.insert(key, upstream);
        assert_eq!(
            evaluate(&lookup, &run_id(JOB, SLOT), &edge("upstream", false)).await,
            DependencyGate::Failed(DependencyFailure::RunIdentityConflict)
        );
    }
}
