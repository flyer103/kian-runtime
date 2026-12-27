//! (JOB-MODEL §18.4) Acceptance probes for the run conductor: one run
//! dispatches a ready step, settles it from the child's committed stream,
//! delivers as a conductor action, and ends with exactly one run verdict.
//!
//! Also the two honest refusals the contract names: an empty candidate set
//! fails the step immediately (never a wait), and a failed delivery fails the
//! run and admits exactly one alert run.
//!
//! The `w1..w8` tests are the §17 crash windows, each simulated the same way:
//! build the committed prefix a crash at that point leaves behind, throw the
//! conductor away, and drive a brand-new one over exactly that prefix. W9 (the
//! sweep settles the firing) is scheduler side and covered by the cron
//! settlement tests.
//!
//! Fakes only: no store, no daemon, no network.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use kian_core::control::{EffectAssumption, EffectAssumptionIntent};
use kian_core::events::{EndReason, Event, EventKind, SCHEMA_VERSION};
use kian_core::model::{Epoch, SessionId};
use kian_core::seams::{ChannelAttachment, ChannelError, LoopDriver, LoopOutcome, SendReceipt};
use kian_orchestrator::WakeOutcome;
use kian_superagent::directory::{
    MemberState, MemberView, WorkerDirectoryError, WorkerDirectoryPort,
};
use kian_superagent::job::alert::AlertSpec;
use kian_superagent::job::artifact::{
    ArtifactBlobError, ArtifactBlobMetadata, ArtifactBlobPort, ArtifactBlobRef, ArtifactBlobStat,
};
use kian_superagent::job::conduct::{
    AlertPort, ChildCancelOutcome, ChildCancelPort, ChildCancelRequest, Clock, DeliverPort,
    GateReceipt, JOB_FAILED_REASON, JOB_FINISHED_STOP_REASON, JobDeps, JobLoopDriver, PublishError,
    PublishPort, PublishReceipt, PublishRequest, PublishTargets, PullRequestReceipt, PushReceipt,
    RunPort, check_publish_ok,
};
use kian_superagent::job::dependency::{
    RunLookupError, RunLookupPort, RunSnapshot, RunVerdictFact, StepVerdictFact,
};
use kian_superagent::job::outcome::AttemptOutcome;
use kian_superagent::job::plan::{self, JobPlan};
use kian_superagent::job::status;
use kian_superagent::worker::{
    BindingAdmissionPort, BusyOwner, WorkerStreamsError, WorkerStreamsPort,
};
use kian_superagent::{
    AdmitReceipt, InboxWriteError, InboxWriter, ResidentBinding, WorkerSpawner, worker_template,
};
use serde_json::{Value, json};
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

const JOB: &str = "digest";
const SLOT: &str = "manual:T1";
const WORKER: &str = "laptop";

fn event(session: SessionId, seq: u64, kind: EventKind, bytes: Value, ts: u64) -> Event {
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

fn online(id: &str, capabilities: &[&str]) -> MemberView {
    MemberView {
        id: id.to_string(),
        description: Some("test member".to_string()),
        version: Some(1),
        capabilities: capabilities.iter().map(|cap| (*cap).to_string()).collect(),
        agents: Vec::new(),
        declaration_stale: false,
        state: MemberState::Online,
        last_seen_ms: 1_000_000,
    }
}

fn offline(id: &str, capabilities: &[&str]) -> MemberView {
    MemberView {
        state: MemberState::Offline,
        ..online(id, capabilities)
    }
}

fn digest_plan() -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "steps": [
            {
                "id": "fetch",
                "prompt": "fetch the news",
                "requires": ["net.unrestricted"],
                "verify": [{"check": "final_message_present"}]
            },
            {
                "id": "notify",
                "action": "deliver",
                "depends_on": ["fetch"],
                "channel": "mock-im",
                "target": {"handle": "owner"},
                "content": {"text": "the digest"},
                "verify": [{
                    "check": "delivery_receipt",
                    "channel": "mock-im",
                    "target": {"handle": "owner"}
                }]
            }
        ]
    }))
    .expect("a valid digest plan")
}

struct World {
    run: Mutex<Vec<Event>>,
    children: Mutex<BTreeMap<SessionId, Vec<Event>>>,
    admits: Mutex<Vec<(SessionId, Value, Option<String>)>>,
    admit_keys: Mutex<BTreeSet<String>>,
    sends: Mutex<Vec<(String, Value, Value)>>,
    delivery_keys: Mutex<Vec<String>>,
    keyed_receipts: Mutex<BTreeMap<String, SendReceipt>>,
    supports_delivery_idempotency: AtomicBool,
    supports_media: AtomicBool,
    attachments: Mutex<Vec<Option<ChannelAttachment>>>,
    alerts: Mutex<Vec<(SessionId, Value, String)>>,
    alert_keys: Mutex<BTreeSet<String>>,
    cancels: Mutex<Vec<(ChildCancelRequest, bool)>>,
    cancel_keys: Mutex<BTreeSet<String>>,
    cancel_failures: Mutex<usize>,
    deliver_error: Mutex<Option<ChannelError>>,
    publish_behavior: Mutex<PublishBehavior>,
    publish_requests: Mutex<Vec<PublishRequest>>,
    inputs: Mutex<Vec<Value>>,
    lookup_runs: Mutex<BTreeMap<String, RunSnapshot>>,
    lookup_errors: Mutex<BTreeMap<String, RunLookupError>>,
    lookup_hangs: AtomicBool,
    interrupt_requested: AtomicBool,
    emit_failures: Mutex<BTreeMap<String, usize>>,
    clock: Mutex<u64>,
}

impl World {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            run: Mutex::new(Vec::new()),
            children: Mutex::new(BTreeMap::new()),
            admits: Mutex::new(Vec::new()),
            admit_keys: Mutex::new(BTreeSet::new()),
            sends: Mutex::new(Vec::new()),
            delivery_keys: Mutex::new(Vec::new()),
            keyed_receipts: Mutex::new(BTreeMap::new()),
            supports_delivery_idempotency: AtomicBool::new(true),
            supports_media: AtomicBool::new(true),
            attachments: Mutex::new(Vec::new()),
            alerts: Mutex::new(Vec::new()),
            alert_keys: Mutex::new(BTreeSet::new()),
            cancels: Mutex::new(Vec::new()),
            cancel_keys: Mutex::new(BTreeSet::new()),
            cancel_failures: Mutex::new(0),
            deliver_error: Mutex::new(None),
            publish_behavior: Mutex::new(PublishBehavior::Commit),
            publish_requests: Mutex::new(Vec::new()),
            inputs: Mutex::new(Vec::new()),
            lookup_runs: Mutex::new(BTreeMap::new()),
            lookup_errors: Mutex::new(BTreeMap::new()),
            lookup_hangs: AtomicBool::new(false),
            interrupt_requested: AtomicBool::new(false),
            emit_failures: Mutex::new(BTreeMap::new()),
            clock: Mutex::new(1_700_000_000_000),
        })
    }

    fn now_ms(&self) -> u64 {
        *self.clock.lock().expect("the fake clock")
    }

    fn run_events(&self) -> Vec<Event> {
        self.run.lock().expect("the run log").clone()
    }

    fn queue_input(&self, payload: Value) {
        self.inputs.lock().expect("the queued inputs").push(payload);
    }

    fn fail_next_emit(&self, key: String) {
        *self
            .emit_failures
            .lock()
            .expect("the emit failures")
            .entry(key)
            .or_insert(0) += 1;
    }
}

#[derive(Clone)]
struct RunCtx {
    session: SessionId,
    world: Arc<World>,
}

impl RunPort for RunCtx {
    fn session(&self) -> SessionId {
        self.session
    }

    fn emit(&self, kind: EventKind, bytes: Value) -> BoxFuture<'static, Result<(), String>> {
        let world = Arc::clone(&self.world);
        let session = self.session;
        Box::pin(async move {
            let key = emit_key(&kind, &bytes);
            let mut failures = world
                .emit_failures
                .lock()
                .map_err(|error| error.to_string())?;
            if let Some(remaining) = failures.get_mut(&key)
                && *remaining > 0
            {
                *remaining -= 1;
                return Err(format!("injected {key} append failure"));
            }
            drop(failures);
            let now = world.now_ms();
            let mut log = world.run.lock().map_err(|error| error.to_string())?;
            let seq = log.last().map(|event| event.seq + 1).unwrap_or(1);
            log.push(event(session, seq, kind, bytes, now));
            Ok(())
        })
    }

    fn read_stream(&self) -> BoxFuture<'static, Result<Vec<Event>, String>> {
        let world = Arc::clone(&self.world);
        Box::pin(async move {
            let log = world.run.lock().map_err(|error| error.to_string())?;
            Ok(log.clone())
        })
    }

    fn interrupt_requested(&self) -> bool {
        self.world.interrupt_requested.load(Ordering::Acquire)
    }

    fn take_inputs(&self) -> BoxFuture<'static, Result<Vec<Value>, String>> {
        let world = Arc::clone(&self.world);
        Box::pin(async move {
            let rows =
                std::mem::take(&mut *world.inputs.lock().map_err(|error| error.to_string())?);
            if rows.iter().any(|row| {
                row.get("content")
                    .and_then(Value::as_str)
                    .is_some_and(|content| content.trim().eq_ignore_ascii_case("cancel"))
            }) {
                world.interrupt_requested.store(true, Ordering::Release);
            }
            Ok(rows)
        })
    }
}

fn emit_key(kind: &EventKind, bytes: &Value) -> String {
    let call = bytes
        .get("call_id")
        .and_then(Value::as_str)
        .unwrap_or_default();
    format!("{kind:?}:{call}")
}

struct FakeStreams(Arc<World>);

impl WorkerStreamsPort for FakeStreams {
    fn read_stream(
        &self,
        session: SessionId,
    ) -> BoxFuture<'static, Result<Vec<Event>, WorkerStreamsError>> {
        let world = Arc::clone(&self.0);
        Box::pin(async move {
            let children = world
                .children
                .lock()
                .map_err(|error| WorkerStreamsError(error.to_string()))?;
            match children.get(&session) {
                Some(events) => Ok(events.clone()),
                None => Err(WorkerStreamsError(format!("no child stream {session:?}"))),
            }
        })
    }
}

struct FakeRunLookup(Arc<World>);

impl RunLookupPort for FakeRunLookup {
    fn lookup(
        &self,
        job: String,
        slot: String,
    ) -> BoxFuture<'static, Result<Option<RunSnapshot>, RunLookupError>> {
        let world = Arc::clone(&self.0);
        Box::pin(async move {
            if world.lookup_hangs.load(Ordering::Acquire) {
                return std::future::pending().await;
            }
            let key = plan::run_id(&job, &slot);
            if let Some(error) = world
                .lookup_errors
                .lock()
                .map_err(|error| RunLookupError::Unreadable(error.to_string()))?
                .get(&key)
                .cloned()
            {
                return Err(error);
            }
            let run = world
                .lookup_runs
                .lock()
                .map_err(|error| RunLookupError::Unreadable(error.to_string()))?
                .get(&key)
                .cloned();
            Ok(run)
        })
    }
}

struct FakeDirectory(Vec<MemberView>);

impl WorkerDirectoryPort for FakeDirectory {
    fn known_ids(&self) -> BoxFuture<'static, Result<Vec<String>, WorkerDirectoryError>> {
        let ids = self.0.iter().map(|member| member.id.clone()).collect();
        Box::pin(async move { Ok(ids) })
    }

    fn members(&self) -> BoxFuture<'static, Result<Vec<MemberView>, WorkerDirectoryError>> {
        let members = self.0.clone();
        Box::pin(async move { Ok(members) })
    }

    fn member(
        &self,
        id: &str,
    ) -> BoxFuture<'static, Result<Option<MemberView>, WorkerDirectoryError>> {
        let found = self.0.iter().find(|member| member.id == id).cloned();
        Box::pin(async move { Ok(found) })
    }
}

struct AlwaysBound;

impl BindingAdmissionPort for AlwaysBound {
    fn check_binding(
        &self,
        _worker_id: &str,
        _candidate_thread: Uuid,
        _candidate_session: SessionId,
        _now_ms: u64,
        _ttl_ms: u64,
    ) -> BoxFuture<'static, Result<Option<BusyOwner>, WorkerStreamsError>> {
        Box::pin(async move {
            Ok(Some(BusyOwner {
                thread_id: Uuid::from_u128(900),
                worker_session: SessionId(Uuid::from_u128(901)),
                reason: "live worker session",
            }))
        })
    }
}

struct BoundAfterPrecheck(std::sync::atomic::AtomicUsize);

impl BindingAdmissionPort for BoundAfterPrecheck {
    fn check_binding(
        &self,
        _worker_id: &str,
        _candidate_thread: Uuid,
        _candidate_session: SessionId,
        _now_ms: u64,
        _ttl_ms: u64,
    ) -> BoxFuture<'static, Result<Option<BusyOwner>, WorkerStreamsError>> {
        let call = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            if call == 0 {
                Ok(None)
            } else {
                Ok(Some(BusyOwner {
                    thread_id: Uuid::from_u128(902),
                    worker_session: SessionId(Uuid::from_u128(903)),
                    reason: "lost a binding race",
                }))
            }
        })
    }
}

struct FakeDeliver(Arc<World>);

impl DeliverPort for FakeDeliver {
    fn supports_delivery_idempotency(&self, _channel: &str) -> bool {
        self.0.supports_delivery_idempotency.load(Ordering::Acquire)
    }

    fn supports_media(&self, _channel: &str, media_type: &str) -> bool {
        self.0.supports_media.load(Ordering::Acquire) && !media_type.trim().is_empty()
    }

    fn send(
        &self,
        channel: &str,
        target: Value,
        content: Value,
    ) -> BoxFuture<'static, Result<SendReceipt, ChannelError>> {
        let world = Arc::clone(&self.0);
        let channel = channel.to_string();
        Box::pin(async move {
            world
                .sends
                .lock()
                .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                .push((channel, target, content));
            world
                .attachments
                .lock()
                .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                .push(None);
            let injected = world
                .deliver_error
                .lock()
                .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                .take();
            match injected {
                Some(error) => Err(error),
                None => Ok(SendReceipt {
                    message_id: "mock-1".to_string(),
                    ts_ms: world.now_ms(),
                }),
            }
        })
    }

    fn send_keyed(
        &self,
        channel: &str,
        target: Value,
        content: Value,
        delivery_key: String,
    ) -> BoxFuture<'static, Result<SendReceipt, ChannelError>> {
        let world = Arc::clone(&self.0);
        let channel = channel.to_string();
        Box::pin(async move {
            world
                .sends
                .lock()
                .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                .push((channel, target, content));
            world
                .delivery_keys
                .lock()
                .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                .push(delivery_key.clone());
            world
                .attachments
                .lock()
                .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                .push(None);
            if let Some(receipt) = world
                .keyed_receipts
                .lock()
                .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                .get(&delivery_key)
                .cloned()
            {
                return Ok(receipt);
            }
            let injected = world
                .deliver_error
                .lock()
                .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                .take();
            match injected {
                Some(error) => Err(error),
                None => {
                    let receipt = SendReceipt {
                        message_id: "mock-1".to_string(),
                        ts_ms: world.now_ms(),
                    };
                    world
                        .keyed_receipts
                        .lock()
                        .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                        .insert(delivery_key, receipt.clone());
                    Ok(receipt)
                }
            }
        })
    }

    fn send_keyed_media(
        &self,
        channel: &str,
        target: Value,
        content: Value,
        delivery_key: String,
        attachment: ChannelAttachment,
    ) -> BoxFuture<'static, Result<SendReceipt, ChannelError>> {
        let world = Arc::clone(&self.0);
        let channel = channel.to_string();
        Box::pin(async move {
            world
                .sends
                .lock()
                .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                .push((channel, target, content));
            world
                .delivery_keys
                .lock()
                .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                .push(delivery_key.clone());
            world
                .attachments
                .lock()
                .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                .push(Some(attachment));
            if let Some(receipt) = world
                .keyed_receipts
                .lock()
                .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                .get(&delivery_key)
                .cloned()
            {
                return Ok(receipt);
            }
            if let Some(error) = world
                .deliver_error
                .lock()
                .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                .take()
            {
                return Err(error);
            }
            let receipt = SendReceipt {
                message_id: "mock-media-1".to_string(),
                ts_ms: world.now_ms(),
            };
            world
                .keyed_receipts
                .lock()
                .map_err(|error| ChannelError::Unavailable(error.to_string()))?
                .insert(delivery_key, receipt.clone());
            Ok(receipt)
        })
    }
}

struct FakeAlerts(Arc<World>);

impl AlertPort for FakeAlerts {
    fn alerts_for(&self, job_id: &str) -> Vec<AlertSpec> {
        if job_id != JOB {
            return Vec::new();
        }
        vec![AlertSpec {
            id: "ops".to_string(),
            channel: "alert-im".to_string(),
            target: json!({"handle": "owner"}),
        }]
    }

    fn raise(
        &self,
        session: SessionId,
        payload: Value,
        key: String,
    ) -> BoxFuture<'static, Result<(), String>> {
        let world = Arc::clone(&self.0);
        Box::pin(async move {
            let first = world
                .alert_keys
                .lock()
                .map_err(|error| error.to_string())?
                .insert(key.clone());
            if !first {
                return Ok(());
            }
            world
                .alerts
                .lock()
                .map_err(|error| error.to_string())?
                .push((session, payload, key));
            Ok(())
        })
    }
}

struct FakeClock(Arc<World>);

impl Clock for FakeClock {
    fn now_ms(&self) -> u64 {
        self.0.now_ms()
    }
}

struct FakeCancelPort(Arc<World>);

impl ChildCancelPort for FakeCancelPort {
    fn cancel(
        &self,
        request: ChildCancelRequest,
    ) -> BoxFuture<'static, Result<ChildCancelOutcome, String>> {
        let world = Arc::clone(&self.0);
        Box::pin(async move {
            let verdict_before = world.run_events().iter().any(|event| {
                event.kind == EventKind::EvidenceVerdict
                    && event
                        .bytes
                        .get("job")
                        .and_then(|job| job.get("step"))
                        .and_then(Value::as_str)
                        == Some(request.step.as_str())
                    && event
                        .bytes
                        .get("job")
                        .and_then(|job| job.get("attempt"))
                        .and_then(Value::as_u64)
                        == Some(u64::from(request.attempt))
            });
            world
                .cancels
                .lock()
                .map_err(|error| error.to_string())?
                .push((request.clone(), verdict_before));
            let mut failures = world
                .cancel_failures
                .lock()
                .map_err(|error| error.to_string())?;
            if *failures > 0 {
                *failures -= 1;
                return Err("injected ambiguous cancel admission".to_string());
            }
            drop(failures);

            let child = world
                .children
                .lock()
                .map_err(|error| error.to_string())?
                .get(&request.child)
                .cloned();
            let Some(child) = child else {
                return Ok(ChildCancelOutcome::SatisfiedNoChild);
            };
            if !child
                .iter()
                .any(|event| event.kind == EventKind::InputAdmitted)
            {
                return Ok(ChildCancelOutcome::SatisfiedNoChild);
            }
            if child
                .iter()
                .rev()
                .find_map(|event| match event.kind {
                    EventKind::SessionEnded { reason } => Some(reason),
                    _ => None,
                })
                .is_some_and(|reason| {
                    matches!(
                        reason,
                        EndReason::Completed | EndReason::Cancelled | EndReason::Rotated
                    )
                })
            {
                return Ok(ChildCancelOutcome::AlreadyTerminal);
            }
            let key = kian_core::control::InterruptIntent::job_child_cancel_idempotency_key(
                &request.run,
                &request.step,
                request.attempt,
                request.target_epoch,
            );
            let first = world
                .cancel_keys
                .lock()
                .map_err(|error| error.to_string())?
                .insert(key);
            Ok(if first {
                ChildCancelOutcome::Accepted
            } else {
                ChildCancelOutcome::Deduplicated
            })
        })
    }
}

struct CaptureInbox(Arc<World>);

impl InboxWriter for CaptureInbox {
    fn admit(
        &self,
        session: SessionId,
        payload: Value,
        idempotency_key: Option<String>,
    ) -> BoxFuture<'static, Result<AdmitReceipt, InboxWriteError>> {
        let world = Arc::clone(&self.0);
        Box::pin(async move {
            if let Some(key) = &idempotency_key {
                let first = world
                    .admit_keys
                    .lock()
                    .map_err(|error| InboxWriteError::Write(error.to_string()))?
                    .insert(key.clone());
                if !first {
                    return Ok(AdmitReceipt { deduplicated: true });
                }
            }
            world
                .admits
                .lock()
                .map_err(|error| InboxWriteError::Write(error.to_string()))?
                .push((session, payload, idempotency_key));
            Ok(AdmitReceipt {
                deduplicated: false,
            })
        })
    }

    fn wake(&self, _session: SessionId) -> WakeOutcome {
        WakeOutcome::Folded
    }
}

struct Harness {
    world: Arc<World>,
    blobs: Arc<TestBlobs>,
    run: SessionId,
    deps: Arc<JobDeps>,
    driver: JobLoopDriver<RunCtx>,
}

impl Harness {
    /// A second conductor over the same committed stream and the same ports:
    /// the shape a takeover has after a crash (J1/J4 — nothing in memory is
    /// carried over, so whatever this driver decides is re-derived).
    fn new_driver(&self) -> JobLoopDriver<RunCtx> {
        JobLoopDriver::new(
            Arc::new(|ctx: &RunCtx| Arc::new(ctx.clone()) as Arc<dyn RunPort>),
            Arc::clone(&self.deps),
        )
    }
}

fn harness(members: Vec<MemberView>, deliver_error: Option<ChannelError>) -> Harness {
    harness_for(digest_plan(), members, deliver_error)
}

fn harness_for(
    plan: JobPlan,
    members: Vec<MemberView>,
    deliver_error: Option<ChannelError>,
) -> Harness {
    let world = World::new();
    let run = plan::run_session(JOB, SLOT);
    let now = world.now_ms();
    // A plan that declares a surface is a self-dev plan, and its marker must
    // carry the pack facts an admission verified (V24); the probe only needs
    // the key to exist for the conductor to accept the run.
    let selfdev = plan.declares_surface().then(|| {
        json!({
            "pack": {
                "dir": "/tmp/evidence",
                "manifest_sha256": "sha256:00",
                "files_sha256": "sha256:00",
            },
            "base_commit": "0".repeat(40),
            "kian_version": "0.3.0",
        })
    });
    world.run.lock().expect("the run log").push(event(
        run,
        1,
        EventKind::InputAdmitted,
        json!({
            "role": "user",
            "content": "run the digest",
            "job": status::marker_payload_with_selfdev(JOB, SLOT, "manual", &plan, selfdev),
        }),
        now,
    ));
    *world.deliver_error.lock().expect("the delivery error") = deliver_error;
    let spawner = WorkerSpawner::new(
        ResidentBinding::new(run),
        &worker_template("mock", "mock-worker", 7),
        Arc::new(CaptureInbox(Arc::clone(&world))),
    );
    let mut deps = JobDeps::new(
        Arc::new(FakeStreams(Arc::clone(&world))),
        Arc::new(spawner),
        Arc::new(FakeDirectory(members)),
        Arc::new(FakeDeliver(Arc::clone(&world))),
        Arc::new(FakeAlerts(Arc::clone(&world))),
        Arc::new(FakeClock(Arc::clone(&world))),
    )
    .with_publish(Arc::new(FakePublish(Arc::clone(&world))))
    .with_child_cancel(Arc::new(FakeCancelPort(Arc::clone(&world))))
    .with_run_lookup(Arc::new(FakeRunLookup(Arc::clone(&world))));
    let blobs = TestBlobs::new();
    deps = deps.with_artifact_blobs(Arc::clone(&blobs) as Arc<dyn ArtifactBlobPort>);
    // A test tick does not need the production park cadence; the bounds are
    // still bounded (floor <= ceiling), which is what clamp_wait requires.
    deps.tick_floor_ms = 1;
    deps.tick_ceiling_ms = 5;
    let deps = Arc::new(deps);
    let driver = JobLoopDriver::new(
        Arc::new(|ctx: &RunCtx| Arc::new(ctx.clone()) as Arc<dyn RunPort>),
        Arc::clone(&deps),
    );
    Harness {
        world,
        blobs,
        run,
        deps,
        driver,
    }
}

struct TestBlobs {
    blobs: Mutex<BTreeMap<String, (String, Vec<u8>)>>,
    reads: std::sync::atomic::AtomicUsize,
    fail: AtomicBool,
}

impl TestBlobs {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            blobs: Mutex::new(BTreeMap::new()),
            reads: std::sync::atomic::AtomicUsize::new(0),
            fail: AtomicBool::new(false),
        })
    }

    fn insert(&self, id: &str, media_type: &str, bytes: &[u8]) {
        self.blobs
            .lock()
            .expect("test blobs")
            .insert(id.to_string(), (media_type.to_string(), bytes.to_vec()));
    }

    fn remove(&self, id: &str) {
        self.blobs.lock().expect("test blobs").remove(id);
    }
}

impl ArtifactBlobPort for TestBlobs {
    fn put(
        &self,
        bytes: Vec<u8>,
        media_type: String,
    ) -> BoxFuture<'static, Result<ArtifactBlobRef, ArtifactBlobError>> {
        let id = kian_superagent::job::artifact::sha256_id(&bytes);
        self.insert(&id, &media_type, &bytes);
        let size = bytes.len() as u64;
        Box::pin(async move {
            Ok(ArtifactBlobRef {
                artifact: ArtifactBlobMetadata {
                    id,
                    size,
                    media_type,
                },
            })
        })
    }

    fn stat(
        &self,
        id: String,
    ) -> BoxFuture<'static, Result<Option<ArtifactBlobStat>, ArtifactBlobError>> {
        let stat = self
            .blobs
            .lock()
            .expect("test blobs")
            .get(&id)
            .map(|(_, bytes)| ArtifactBlobStat {
                id,
                size: bytes.len() as u64,
            });
        Box::pin(async move { Ok(stat) })
    }

    fn read(&self, id: String) -> BoxFuture<'static, Result<Option<Vec<u8>>, ArtifactBlobError>> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        if self.fail.load(Ordering::Acquire) {
            return Box::pin(async {
                Err(ArtifactBlobError::Io("injected unreadable blob".into()))
            });
        }
        let bytes = self
            .blobs
            .lock()
            .expect("test blobs")
            .get(&id)
            .map(|(_, bytes)| bytes.clone());
        Box::pin(async move { Ok(bytes) })
    }
}

fn context(harness: &Harness) -> RunCtx {
    RunCtx {
        session: harness.run,
        world: Arc::clone(&harness.world),
    }
}

async fn next_outcome(stream: &mut BoxStream<'static, LoopOutcome>) -> LoopOutcome {
    stream
        .next()
        .await
        .expect("the conductor yielded an outcome")
}

/// The child session the conductor spawned in its dispatch record.
fn dispatched_child(harness: &Harness) -> SessionId {
    let events = harness.world.run_events();
    let started = events
        .iter()
        .find(|event| matches!(event.kind, EventKind::ThreadStarted))
        .expect("a dispatch record");
    let raw = started.bytes["worker"].as_str().expect("the child session");
    SessionId(Uuid::parse_str(raw).expect("a uuid"))
}

/// The child's committed stream: the wrapper row, one tool round trip, a final
/// message, and the end the child wrote for itself.
fn child_stream(child: SessionId, ended: EndReason) -> Vec<Event> {
    let now = 1_700_000_000_100;
    vec![
        event(
            child,
            1,
            EventKind::InputAdmitted,
            json!({"role": "user", "content": "do the step"}),
            now,
        ),
        event(
            child,
            2,
            EventKind::ToolCall,
            json!({"call_id": "c1", "tool": "fetch", "args": {}}),
            now + 1,
        ),
        event(
            child,
            3,
            EventKind::ToolResult,
            json!({"call_id": "c1", "ok": true, "result": "the news"}),
            now + 2,
        ),
        event(
            child,
            4,
            EventKind::AssistantMessage,
            json!({"role": "assistant", "content": {"text": "here is the news"}}),
            now + 3,
        ),
        event(
            child,
            5,
            EventKind::SessionEnded { reason: ended },
            json!({}),
            now + 4,
        ),
    ]
}

const PATCH: &str = "--- a/crates/kian-cli/src/lib.rs
+++ b/crates/kian-cli/src/lib.rs
` -1 +1 `
-old
+new
";

fn proposal_plan() -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "steps": [{
            "id": "patch",
            "prompt": "propose a patch",
            "requires": ["repo.kian"],
            "produces": {"name": "patch", "max_bytes": 4096},
            "verify": [
                {"check": "artifact_within_cap", "name": "patch"},
                {
                    "check": "patch_paths_allowed",
                    "artifact": "patch",
                    "allow": ["crates/**"],
                    "deny": ["design/decisions/**"]
                }
            ]
        }]
    }))
    .expect("a valid proposal plan")
}

fn binary_plan(max_bytes: u64) -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "steps": [{
            "id": "report",
            "prompt": "publish the report bytes",
            "produces": {
                "name": "report",
                "media": "binary",
                "max_bytes": max_bytes,
                "selector": {"tool": "artifact_put", "artifact_name": "report"}
            },
            "verify": [
                {"check": "final_message_present"},
                {"check": "artifact_within_cap", "name": "report"}
            ]
        }]
    }))
    .expect("a valid binary plan")
}

fn binary_deliver_plan() -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "steps": [
            {
                "id": "report",
                "prompt": "publish the report bytes",
                "produces": {
                    "name": "report",
                    "media": "binary",
                    "max_bytes": 1024,
                    "selector": {"tool": "artifact_put", "artifact_name": "report"}
                }
            },
            {
                "id": "notify",
                "action": "deliver",
                "depends_on": ["report"],
                "channel": "mock-im",
                "target": {"handle": "owner"},
                "content": {"from_artifact": {"step": "report", "name": "report"}},
                "verify": [{
                    "check": "delivery_receipt",
                    "channel": "mock-im",
                    "target": {"handle": "owner"}
                }]
            }
        ]
    }))
    .expect("a valid binary delivery plan")
}

fn binary_receipt(name: &str, id: &str, size: u64, media_type: &str) -> Value {
    json!({
        "name": name,
        "artifact": {
            "id": id,
            "size": size,
            "media_type": media_type,
        }
    })
}

fn binary_child(child: SessionId, receipts: &[(&str, &str, &str, u64, &str)]) -> Vec<Event> {
    let now = 1_700_000_000_100;
    let mut events = vec![event(
        child,
        1,
        EventKind::InputAdmitted,
        json!({"role": "user", "content": "do the step"}),
        now,
    )];
    let mut seq = 2;
    for (call_id, tool, name, size, media_type) in receipts {
        events.push(event(
            child,
            seq,
            EventKind::ToolCall,
            json!({
                "role": "assistant",
                "content": {"id": call_id, "name": tool, "arguments": {}}
            }),
            now + seq,
        ));
        let id = kian_superagent::job::artifact::sha256_id(b"binary-report");
        events.push(event(
            child,
            seq + 1,
            EventKind::ToolResult,
            json!({
                "role": "tool",
                "content": {
                    "call_id": call_id,
                    "output": binary_receipt(name, &id, *size, media_type),
                    "is_error": false,
                }
            }),
            now + seq + 1,
        ));
        seq += 2;
    }
    events.push(event(
        child,
        seq,
        EventKind::AssistantMessage,
        json!({"role": "assistant", "content": {"text": "report ready"}}),
        now + seq,
    ));
    events.push(event(
        child,
        seq + 1,
        EventKind::SessionEnded {
            reason: EndReason::Completed,
        },
        json!({}),
        now + seq + 1,
    ));
    events
}

async fn settle_binary(
    harness: &Harness,
    child: impl FnOnce(SessionId) -> Vec<Event>,
) -> Vec<Event> {
    let mut stream = harness.driver.drive(context(harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child_id = dispatched_child(harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child_id, child(child_id));
    for _ in 0..10 {
        if status::verdicts(&harness.world.run_events())
            .iter()
            .any(|verdict| verdict.step == "report")
        {
            break;
        }
        let outcome = next_outcome(&mut stream).await;
        assert!(!matches!(outcome, LoopOutcome::SoftFailed { .. }));
    }
    harness.world.run_events()
}

async fn tick_until_verdict(harness: &Harness, step: &str) -> Vec<Event> {
    for _ in 0..8 {
        let _ = fresh_tick(harness).await;
        let events = harness.world.run_events();
        if status::verdicts(&events)
            .iter()
            .any(|verdict| verdict.step == step)
        {
            return events;
        }
    }
    panic!("step {step} never settled");
}

fn structured_plan() -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "steps": [{
            "id": "report",
            "prompt": "report a value",
            "requires": ["net.unrestricted"],
            "produces": {"name": "report", "max_bytes": 4096},
            "output_schema": {
                "type": "object",
                "required": ["value", "answer"],
                "properties": {
                    "value": {"type": "integer"},
                    "answer": {"type": "string"}
                },
                "additionalProperties": false
            }
        }]
    }))
    .expect("a valid structured-output plan")
}

fn structured_child(child: SessionId, text: Option<&str>, ended: EndReason) -> Vec<Event> {
    let now = 1_700_000_000_100;
    let mut events = vec![event(
        child,
        1,
        EventKind::InputAdmitted,
        json!({"role": "user", "content": "report a value"}),
        now,
    )];
    if let Some(text) = text {
        events.push(event(
            child,
            2,
            EventKind::AssistantMessage,
            json!({"role": "assistant", "content": {"text": text}}),
            now + 1,
        ));
    }
    events.push(event(
        child,
        events.len() as u64 + 1,
        EventKind::SessionEnded { reason: ended },
        json!({}),
        now + 2,
    ));
    events
}

async fn settle_structured(
    text: Option<&str>,
    ended: EndReason,
) -> (JobPlan, Vec<Event>, Vec<Event>) {
    let job = structured_plan();
    let harness = harness_for(
        job.clone(),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    let first = fresh_tick(&harness).await;
    assert!(
        matches!(first, LoopOutcome::TurnDone),
        "{first:?} {:?}",
        harness.world.run_events()
    );
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, structured_child(child, text, ended));
    for _ in 0..4 {
        if !status::verdicts(&harness.world.run_events()).is_empty() {
            break;
        }
        assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    }
    let child_events = harness
        .world
        .children
        .lock()
        .expect("children")
        .get(&child)
        .cloned()
        .expect("the child stream");
    (job, harness.world.run_events(), child_events)
}

const PUBLISH_COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
const PUBLISH_CALL: &str = "job:publish:publish:1";

/// What the fake publish does: commit (the receipt), or find the derived
/// worktree already occupied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublishBehavior {
    Commit,
    Occupied,
    Hang,
}

struct FakePublish(Arc<World>);

impl PublishPort for FakePublish {
    fn derive(&self, run: SessionId) -> Option<PublishTargets> {
        Some(PublishTargets {
            repo: "/tmp/kian".to_string(),
            worktree: format!("/tmp/kian/.agents/worktrees/selfdev-{}", run.0),
        })
    }

    fn publish(
        &self,
        request: PublishRequest,
    ) -> BoxFuture<'static, Result<PublishReceipt, PublishError>> {
        let world = Arc::clone(&self.0);
        Box::pin(async move {
            let behavior = *world
                .publish_behavior
                .lock()
                .map_err(|error| PublishError::Failed(error.to_string()))?;
            {
                let mut requests = world
                    .publish_requests
                    .lock()
                    .map_err(|error| PublishError::Failed(error.to_string()))?;
                requests.push(request.clone());
            }
            match behavior {
                PublishBehavior::Commit => {
                    let push = request.push.then(|| PushReceipt {
                        remote: "origin".to_string(),
                        reference: format!("refs/heads/{}", request.branch),
                    });
                    let pull_request = request.pull_request.then(|| PullRequestReceipt {
                        base: request.base.clone(),
                        head: request.branch.clone(),
                        url: Some("https://example.test/pr/1".to_string()),
                    });
                    Ok(PublishReceipt {
                        commit: PUBLISH_COMMIT.to_string(),
                        branch: request.branch,
                        worktree: request.worktree,
                        gate: request.gates.then(|| GateReceipt {
                            command: "./scripts/selfcheck.sh".to_string(),
                            exit_code: 0,
                            digest: "sha256:00".to_string(),
                            output_tail: String::new(),
                        }),
                        push,
                        pull_request,
                    })
                }
                PublishBehavior::Occupied => Err(PublishError::Occupied(format!(
                    "the worktree {} already exists",
                    request.worktree
                ))),
                PublishBehavior::Hang => std::future::pending().await,
            }
        })
    }
}

fn publish_plan() -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "steps": [{
            "id": "patch",
            "prompt": "propose a patch",
            "requires": ["repo.kian"],
            "produces": {"name": "patch", "max_bytes": 4096},
            "verify": [
                {"check": "artifact_within_cap", "name": "patch"},
                {
                    "check": "patch_paths_allowed",
                    "artifact": "patch",
                    "allow": ["crates/**"],
                    "deny": ["design/decisions/**"]
                }
            ]
        }, {
            "id": "publish",
            "action": "publish",
            "depends_on": ["patch"],
            "inputs": [{"step": "patch", "name": "patch"}],
            "publish": {"base": "main", "gates": true, "push": true, "pull_request": true},
            "effect": "write",
            "verify": [{"check": "publish_ok"}]
        }]
    }))
    .expect("a valid publish plan")
}

fn optional_agent_plan(accept_unverified: bool) -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "limits": {
            "accept_unverified": if accept_unverified { vec!["fetch"] } else { Vec::<&str>::new() },
            "deadline_ms": 60_000
        },
        "steps": [{
            "id": "fetch",
            "prompt": "fetch",
            "optional": true,
            "on_failure": "continue",
            "verify": if accept_unverified {
                Vec::<Value>::new()
            } else {
                vec![json!({"check": "final_message_present"})]
            }
        }]
    }))
    .expect("a valid optional plan")
}

fn retrying_agent_plan(timeout_ms: u64, defer_budget_ms: u64) -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "limits": {
            "deadline_ms": 20_000,
            "defer_budget_ms": defer_budget_ms
        },
        "steps": [{
            "id": "fetch",
            "prompt": "fetch",
            "timeout_ms": timeout_ms,
            "retries": 1,
            "verify": [{"check": "final_message_present"}]
        }]
    }))
    .expect("a valid retrying plan")
}

fn cross_run_agent_plan(defer_budget_ms: u64, retries: u8) -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "limits": {
            "deadline_ms": 60_000,
            "defer_budget_ms": defer_budget_ms,
            "max_parallel": 2
        },
        "steps": [{
            "id": "consume",
            "prompt": "consume the exact upstream result",
            "retries": retries,
            "depends_on_runs": [{
                "job": "upstream",
                "slot": "manual:UP",
                "step": "main"
            }],
            "verify": [{"check": "final_message_present"}]
        }, {
            "id": "notify",
            "action": "deliver",
            "channel": "mock-im",
            "target": {"handle": "owner"},
            "content": {"text": "independent"},
            "verify": [{
                "check": "delivery_receipt",
                "channel": "mock-im",
                "target": {"handle": "owner"}
            }]
        }]
    }))
    .expect("a valid cross-run plan")
}

fn seed_upstream(
    harness: &Harness,
    run_outcome: kian_superagent::job::outcome::RunOutcome,
    step_outcome: AttemptOutcome,
) {
    let upstream_plan: JobPlan = serde_json::from_value(json!({
        "id": "upstream",
        "steps": [{
            "id": "main",
            "prompt": "upstream",
            "verify": [{"check": "final_message_present"}]
        }]
    }))
    .expect("valid upstream plan");
    let marker = status::parse_marker(&status::marker_payload(
        "upstream",
        "manual:UP",
        "manual",
        &upstream_plan,
    ))
    .expect("upstream marker");
    harness
        .world
        .lookup_runs
        .lock()
        .expect("lookup runs")
        .insert(
            plan::run_id("upstream", "manual:UP"),
            RunSnapshot {
                session: plan::run_session("upstream", "manual:UP"),
                run_verdict: Some(RunVerdictFact {
                    outcome: run_outcome,
                    plan_digest: marker.plan_digest.clone(),
                }),
                marker,
                step_verdicts: vec![StepVerdictFact {
                    step: "main".to_string(),
                    attempt: 1,
                    outcome: Some(step_outcome),
                }],
            },
        );
}

fn deliver_only_plan(optional: bool) -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "limits": {"deadline_ms": 60_000},
        "steps": [{
            "id": "notify",
            "action": "deliver",
            "optional": optional,
            "on_failure": if optional { "continue" } else { "halt" },
            "channel": "mock-im",
            "target": {"handle": "owner"},
            "content": {"text": "hello"},
            "verify": [{
                "check": "delivery_receipt",
                "channel": "mock-im",
                "target": {"handle": "owner"}
            }]
        }]
    }))
    .expect("a valid deliver-only plan")
}

fn artifact_deliver_plan() -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "limits": {"deadline_ms": 60_000},
        "steps": [{
            "id": "fetch",
            "prompt": "fetch",
            "produces": {"name": "news", "max_bytes": 4096},
            "verify": [{"check": "final_message_present"}]
        }, {
            "id": "notify",
            "action": "deliver",
            "depends_on": ["fetch"],
            "channel": "mock-im",
            "target": {"handle": "owner"},
            "content": {"from_artifact": {"step": "fetch", "name": "news"}},
            "verify": [{
                "check": "delivery_receipt",
                "channel": "mock-im",
                "target": {"handle": "owner"}
            }]
        }]
    }))
    .expect("a valid artifact delivery plan")
}

fn deadline_agent_plan(effect: &str) -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "limits": {"deadline_ms": 1_000},
        "steps": [{
            "id": "fetch",
            "prompt": "fetch",
            "timeout_ms": 5_000,
            "effect": effect,
            "verify": [{"check": "final_message_present"}]
        }]
    }))
    .expect("a valid deadline plan")
}

fn effect_hold_plan() -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "limits": {"deadline_ms": 60_000},
        "steps": [{
            "id": "publish",
            "prompt": "write exactly once",
            "timeout_ms": 10_000,
            "effect": "write",
            "verify": [{"check": "final_message_present"}]
        }]
    }))
    .expect("a valid write plan")
}

fn interrupted_write_child(child: SessionId) -> Vec<Event> {
    let now = 1_700_000_000_100;
    vec![
        event(
            child,
            1,
            EventKind::InputAdmitted,
            json!({"role": "user", "content": "write"}),
            now,
        ),
        event(
            child,
            2,
            EventKind::ToolCall,
            json!({"call_id": "write-1", "tool": "write", "args": {}}),
            now + 1,
        ),
        event(
            child,
            3,
            EventKind::SessionEnded {
                reason: EndReason::Interrupted,
            },
            json!({}),
            now + 2,
        ),
    ]
}

/// The child's committed stream for a proposal: one final answer, no tool round.
fn proposal_child(child: SessionId) -> Vec<Event> {
    let now = 1_700_000_000_100;
    vec![
        event(
            child,
            1,
            EventKind::InputAdmitted,
            json!({"role": "user", "content": "propose a patch"}),
            now,
        ),
        event(
            child,
            2,
            EventKind::AssistantMessage,
            json!({"role": "assistant", "content": {"text": PATCH}}),
            now + 1,
        ),
        event(
            child,
            3,
            EventKind::SessionEnded {
                reason: EndReason::Completed,
            },
            json!({}),
            now + 2,
        ),
    ]
}

// ---------------------------------------------------------------------------
// Probes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_run_dispatches_settles_delivers_and_ends_with_one_verdict() {
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    let mut stream = harness.driver.drive(context(&harness));

    // Tick 1: the ready agent step is dispatched to the one admissible worker.
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let events = harness.world.run_events();
    let started = events
        .iter()
        .find(|event| matches!(event.kind, EventKind::ThreadStarted))
        .expect("a dispatch record before the child exists");
    assert_eq!(started.bytes["parent"], harness.run.0.to_string());
    assert_eq!(started.bytes["exec_worker"], WORKER);
    assert_eq!(started.bytes["job"]["step"], "fetch");
    assert_eq!(started.bytes["job"]["attempt"], 1);
    assert_eq!(started.bytes["job"]["effect"], "read");
    assert_eq!(started.bytes["job"]["candidates"][0], WORKER);
    let admits = harness.world.admits.lock().expect("admits").clone();
    assert_eq!(admits.len(), 1, "one child, admitted once");
    assert_eq!(admits[0].0, dispatched_child(&harness));
    assert_eq!(
        admits[0].1["kian.parent"],
        harness.run.0.to_string(),
        "the wrapper names the run as the lineage parent"
    );
    let task_bytes = serde_json::to_string(&admits[0].1).expect("task bytes");
    assert!(!task_bytes.contains(&format!("{JOB}@{SLOT}")));
    assert!(!task_bytes.contains(&format!("\"{JOB}\"")));
    assert!(!task_bytes.contains(&digest_plan().digest()));
    assert!(!task_bytes.contains(&digest_plan().steps[0].digest()));

    // The child ran and ended on its own.
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Completed));

    // Tick 2: the settled attempt becomes one step verdict.
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let verdicts = status::verdicts(&harness.world.run_events());
    assert_eq!(verdicts.len(), 1);
    assert_eq!(verdicts[0].step, "fetch");
    assert_eq!(
        verdicts[0].outcome,
        Some(kian_superagent::job::outcome::AttemptOutcome::Succeeded)
    );
    assert!(verdicts[0].passed);

    // Tick 3: the dependent deliver step runs in the conductor's own drain.
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let sends = harness.world.sends.lock().expect("sends").clone();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0].0, "mock-im");
    assert_eq!(sends[0].1, json!({"handle": "owner"}));
    assert_eq!(sends[0].2, json!({"text": "the digest"}));

    // Tick 4: every step is terminal, so the run writes one verdict and stops.
    match next_outcome(&mut stream).await {
        LoopOutcome::Stopped { reason } => assert_eq!(reason, JOB_FINISHED_STOP_REASON),
        other => panic!("the run must stop, not {other:?}"),
    }
    let events = harness.world.run_events();
    let verdict = status::run_verdict(&events).expect("one run verdict");
    assert_eq!(
        verdict.outcome,
        kian_superagent::job::outcome::RunOutcome::Succeeded
    );
    assert_eq!(
        status::ended(&events),
        Some(kian_superagent::job::outcome::RunOutcome::Succeeded)
    );
    assert!(
        harness.world.alerts.lock().expect("alerts").is_empty(),
        "a succeeded run declares no alert"
    );
    let view = status::view(&events).expect("a run view");
    assert_eq!(view.steps.len(), 2);
    assert!(
        view.steps
            .iter()
            .all(|step| step.state == status::StepState::Settled),
        "{:?}",
        view.steps
    );
}

#[tokio::test]
async fn a_keyed_delivery_intent_records_the_logical_key_part_and_exact_bytes() {
    let harness = harness_for(deliver_only_plan(false), Vec::new(), None);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));

    let call_id = "job:deliver:notify:1";
    let expected_key = format!("job:deliver:{}:notify", harness.run.0);
    let events = harness.world.run_events();
    let intent = events
        .iter()
        .find(|event| {
            event.kind == EventKind::ToolCall
                && event.bytes.get("call_id").and_then(Value::as_str) == Some(call_id)
        })
        .expect("the committed delivery intent");
    let args = &intent.bytes["args"];
    assert_eq!(args["channel"], "mock-im");
    assert_eq!(args["target"], json!({"handle": "owner"}));
    assert_eq!(args["content"], json!({"text": "hello"}));
    assert_eq!(args["delivery_key"], expected_key);
    assert_eq!(args["content_sha256"], plan::digest_json(&args["content"]));
    assert_eq!(args["parts_total"], 1);
    assert_eq!(args["parts"][0]["index"], 1);
    assert_eq!(args["parts"][0]["delivery_key"], expected_key);

    assert_eq!(
        harness
            .world
            .delivery_keys
            .lock()
            .expect("delivery keys")
            .clone(),
        vec![expected_key.clone()]
    );
    let receipt = events
        .iter()
        .find(|event| {
            event.kind == EventKind::ChannelDelivered
                && event.bytes.get("call_id").and_then(Value::as_str) == Some(call_id)
        })
        .expect("one keyed delivery receipt");
    assert_eq!(receipt.bytes["detail"]["delivery_key"], expected_key);
}

#[tokio::test]
async fn an_incapable_adapter_refuses_before_intent_or_send_and_never_retries() {
    let mut plan = deliver_only_plan(false);
    plan.steps[0].retries = 1;
    let harness = harness_for(plan, Vec::new(), None);
    harness
        .world
        .supports_delivery_idempotency
        .store(false, Ordering::Release);

    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let events = harness.world.run_events();
    assert!(!events.iter().any(|event| {
        event.kind == EventKind::ToolCall
            && event.bytes.get("tool").and_then(Value::as_str) == Some("reply")
    }));
    assert!(
        harness.world.sends.lock().expect("sends").is_empty(),
        "refusal happens before the adapter is called"
    );
    let verdict = status::verdicts(&events)[0].clone();
    assert_eq!(verdict.outcome, Some(AttemptOutcome::Failed));
    let payload = events
        .iter()
        .find(|event| {
            event.kind == EventKind::EvidenceVerdict
                && event.bytes.get("gate").and_then(Value::as_str) == Some("step:notify")
        })
        .expect("the refusal verdict");
    assert_eq!(
        payload.bytes["checks"][0]["name"],
        "delivery_key_unsupported"
    );
    assert_eq!(
        payload.bytes["checks"][0]["detail"],
        "delivery_key_unsupported"
    );

    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    assert_eq!(status::verdicts(&harness.world.run_events()).len(), 1);
    assert!(harness.world.sends.lock().expect("sends").is_empty());
}

#[tokio::test]
async fn an_empty_candidate_set_fails_the_step_at_once_and_creates_no_child() {
    let harness = harness(Vec::new(), None);
    let mut stream = harness.driver.drive(context(&harness));

    // No admissible worker: no park, no child, no wait (§9.4).
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let verdicts = status::verdicts(&harness.world.run_events());
    assert_eq!(verdicts.len(), 1);
    assert_eq!(
        verdicts[0].outcome,
        Some(kian_superagent::job::outcome::AttemptOutcome::Failed)
    );
    assert!(
        harness
            .world
            .run_events()
            .iter()
            .all(|event| !matches!(event.kind, EventKind::ThreadStarted)),
        "a refusal writes no dispatch record"
    );
    assert!(
        harness.world.admits.lock().expect("admits").is_empty(),
        "a refusal creates no child"
    );

    match next_outcome(&mut stream).await {
        LoopOutcome::SoftFailed { reason } => assert_eq!(reason, JOB_FAILED_REASON),
        other => panic!("a refused step must fail the run, not {other:?}"),
    }
    let events = harness.world.run_events();
    let verdict = status::run_verdict(&events).expect("one run verdict");
    assert_eq!(
        verdict.outcome,
        kian_superagent::job::outcome::RunOutcome::Failed
    );
    assert_eq!(verdict.payload["job"]["failed_step"], "fetch");
    let step = events
        .iter()
        .find(|event| {
            matches!(event.kind, EventKind::EvidenceVerdict)
                && event.bytes["gate"].as_str() == Some("step:fetch")
        })
        .expect("one step verdict");
    assert_eq!(step.bytes["passed"], false);
    let detail = step.bytes["checks"][0]["detail"]
        .as_str()
        .expect("the refusal names its reason");
    assert!(detail.contains("net.unrestricted"), "{detail}");
}

#[tokio::test]
async fn a_delivery_continuation_reuses_committed_artifact_bytes_without_reading_it() {
    let harness = harness_for(
        artifact_deliver_plan(),
        vec![online(WORKER, &["net.unrestricted"])],
        Some(ChannelError::Timeout),
    );
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Completed));

    for _ in 0..4 {
        assert!(matches!(
            next_outcome(&mut stream).await,
            LoopOutcome::TurnDone
        ));
        if status::verdicts(&harness.world.run_events())
            .iter()
            .any(|verdict| verdict.step == "notify")
        {
            break;
        }
    }
    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));

    let first_events = harness.world.run_events();
    let first_intent = first_events
        .iter()
        .find(|event| {
            event.kind == EventKind::ToolCall
                && event.bytes.get("call_id").and_then(Value::as_str)
                    == Some("job:deliver:notify:1")
        })
        .expect("first delivery intent");
    let committed_args = first_intent.bytes["args"].clone();
    assert_eq!(
        committed_args["content"],
        json!({"text": "here is the news"})
    );

    harness
        .world
        .children
        .lock()
        .expect("children")
        .remove(&child);
    push_event(
        &harness,
        EventKind::SessionEnded {
            reason: EndReason::Failed,
        },
        json!({}),
    );
    push_assumption_for(&harness, "notify", 1);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));

    let events = harness.world.run_events();
    let intents: Vec<_> = events
        .iter()
        .filter(|event| {
            event.kind == EventKind::ToolCall
                && event.bytes.get("tool").and_then(Value::as_str) == Some("reply")
        })
        .collect();
    assert_eq!(intents.len(), 2);
    assert_eq!(intents[0].bytes["args"], committed_args);
    assert_eq!(intents[1].bytes["args"], committed_args);
    assert_eq!(intents[0].bytes["call_id"], "job:deliver:notify:1");
    assert_eq!(intents[1].bytes["call_id"], "job:deliver:notify:2");
    let keys = harness
        .world
        .delivery_keys
        .lock()
        .expect("delivery keys")
        .clone();
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[0], keys[1]);
}

#[tokio::test]
async fn a_not_started_retry_reuses_the_committed_key_and_bytes() {
    let mut plan = deliver_only_plan(false);
    plan.steps[0].retries = 1;
    let harness = harness_for(
        plan,
        Vec::new(),
        Some(ChannelError::Unavailable("not admitted".to_string())),
    );

    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let first_events = harness.world.run_events();
    let first_intent = first_events
        .iter()
        .find(|event| {
            event.kind == EventKind::ToolCall
                && event.bytes.get("call_id").and_then(Value::as_str)
                    == Some("job:deliver:notify:1")
        })
        .expect("first delivery intent");
    let committed_args = first_intent.bytes["args"].clone();
    assert_eq!(
        status::verdicts(&first_events)[0].outcome,
        Some(AttemptOutcome::Failed)
    );

    *harness.world.clock.lock().expect("clock") += 3_000;
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));

    let events = harness.world.run_events();
    let second = events
        .iter()
        .find(|event| {
            event.kind == EventKind::ToolCall
                && event.bytes.get("call_id").and_then(Value::as_str)
                    == Some("job:deliver:notify:2")
        })
        .expect("second delivery intent");
    assert_eq!(second.bytes["args"], committed_args);
    let keys = harness
        .world
        .delivery_keys
        .lock()
        .expect("delivery keys")
        .clone();
    assert_eq!(keys.len(), 2);
    assert_eq!(keys[0], keys[1]);
}

#[tokio::test]
async fn a_repeated_keyed_delivery_produces_one_receipt_and_one_native_send() {
    let harness = harness_for(deliver_only_plan(false), Vec::new(), None);
    let call_id = "job:deliver:notify:1";
    harness
        .world
        .fail_next_emit(format!("{:?}:{call_id}", EventKind::ChannelDelivered));

    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    assert_eq!(
        harness
            .world
            .keyed_receipts
            .lock()
            .expect("keyed receipts")
            .len(),
        1
    );

    push_event(
        &harness,
        EventKind::SessionEnded {
            reason: EndReason::Failed,
        },
        json!({}),
    );
    push_assumption_for(&harness, "notify", 1);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));

    let events = harness.world.run_events();
    let receipts = events
        .iter()
        .filter(|event| event.kind == EventKind::ChannelDelivered)
        .collect::<Vec<_>>();
    assert_eq!(receipts.len(), 1, "one attempt receipt is the evidence");
    assert_eq!(receipts[0].bytes["attempt"], 2);
    assert_eq!(
        harness
            .world
            .keyed_receipts
            .lock()
            .expect("keyed receipts")
            .len(),
        1
    );
    let keys = harness
        .world
        .delivery_keys
        .lock()
        .expect("delivery keys")
        .clone();
    assert_eq!(keys.len(), 2, "attempt 2 called the adapter again");
    assert_eq!(
        keys[0], keys[1],
        "the repeated call presented one logical key"
    );
}

#[tokio::test]
async fn a_failed_delivery_with_unknown_effect_enters_a_resumable_hold() {
    let harness = harness(
        vec![online(WORKER, &["net.unrestricted"])],
        Some(ChannelError::DeliveryFailed(
            "the bridge is down".to_string(),
        )),
    );
    let mut stream = harness.driver.drive(context(&harness));

    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Completed));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    // The delivery attempt is made once and settles failed; a delivery is a
    // write, so a failure with no receipt is not auto-retried.
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert_eq!(harness.world.sends.lock().expect("sends").len(), 1);

    match next_outcome(&mut stream).await {
        LoopOutcome::SoftFailed { reason } => {
            assert!(reason.contains("needs an operator"), "{reason}");
        }
        other => panic!("an unknown delivery effect must enter a hold, not {other:?}"),
    }
    let events = harness.world.run_events();
    assert!(status::run_verdict(&events).is_none());
    assert_eq!(alert_count(&harness), 0);
    let step = status::verdicts(&events)
        .into_iter()
        .find(|verdict| verdict.step == "notify")
        .expect("the held step verdict");
    assert_eq!(step.outcome, Some(AttemptOutcome::NeedsOperator));
    push_event(
        &harness,
        EventKind::SessionEnded {
            reason: EndReason::Failed,
        },
        json!({}),
    );
    let outcome = fresh_tick(&harness).await;
    assert!(matches!(outcome, LoopOutcome::TurnDone));
}

#[tokio::test]
async fn a_run_without_a_marker_is_refused_rather_than_guessed() {
    let harness = harness(Vec::new(), None);
    harness.world.run.lock().expect("the run log").clear();
    harness.world.run.lock().expect("the run log").push(event(
        harness.run,
        1,
        EventKind::InputAdmitted,
        json!({"role": "user", "content": "not a job run"}),
        1_700_000_000_000,
    ));
    let mut stream = harness.driver.drive(context(&harness));
    match next_outcome(&mut stream).await {
        LoopOutcome::SoftFailed { reason } => {
            assert!(reason.contains("no job marker"), "{reason}");
        }
        other => panic!("a stream without a marker is refused, not {other:?}"),
    }
    assert!(harness.world.admits.lock().expect("admits").is_empty());
}
#[tokio::test]
async fn a_timed_out_delivery_settles_needs_operator_not_failed() {
    let harness = harness(
        vec![online(WORKER, &["net.unrestricted"])],
        Some(ChannelError::Timeout),
    );
    let mut stream = harness.driver.drive(context(&harness));

    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Completed));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    // A timed-out write with no receipt may have landed: one attempt, then a
    // verdict an operator reads, never a silent retry (JOB-MODEL §10.2, §12.2).
    assert_eq!(harness.world.sends.lock().expect("sends").len(), 1);

    match next_outcome(&mut stream).await {
        LoopOutcome::SoftFailed { reason } => {
            assert!(reason.contains("needs an operator"), "{reason}");
        }
        other => panic!("a delivery that needs an operator must hold, not {other:?}"),
    }
    let events = harness.world.run_events();
    let step = events
        .iter()
        .find(|event| {
            matches!(event.kind, EventKind::EvidenceVerdict)
                && event.bytes["gate"].as_str() == Some("step:notify")
        })
        .expect("one verdict for the delivery step");
    assert_eq!(step.bytes["passed"], false);
    assert_eq!(step.bytes["job"]["outcome"], "needs_operator");
    let detail = step.bytes["checks"][0]["detail"]
        .as_str()
        .expect("the verdict names its reason");
    assert!(detail.contains("may have landed"), "{detail}");
    assert!(status::run_verdict(&events).is_none());
    assert_eq!(
        harness.world.alerts.lock().expect("alerts").len(),
        0,
        "a held run has no verdict and no alert"
    );
    push_event(
        &harness,
        EventKind::SessionEnded {
            reason: EndReason::Failed,
        },
        json!({}),
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
}

#[tokio::test]
async fn an_unresolved_delivery_qualifies_only_without_a_negative_result() {
    let unresolved = harness_for(
        deliver_only_plan(false),
        Vec::new(),
        Some(ChannelError::Timeout),
    );
    enter_delivery_hold(&unresolved).await;
    push_assumption_for(&unresolved, "notify", 1);
    assert!(matches!(
        fresh_tick(&unresolved).await,
        LoopOutcome::TurnDone
    ));
    assert!(
        unresolved.world.run_events().iter().any(|event| {
            event.kind == EventKind::ToolCall
                && event.bytes.get("call_id").and_then(Value::as_str)
                    == Some("job:deliver:notify:2")
        }),
        "an unresolved intent authorizes the continuation"
    );

    let negative = harness_for(
        deliver_only_plan(false),
        Vec::new(),
        Some(ChannelError::Timeout),
    );
    enter_delivery_hold(&negative).await;
    push_event(
        &negative,
        EventKind::ToolResult,
        json!({
            "call_id": "job:deliver:notify:1",
            "disposition": "not_started",
            "ok": false
        }),
    );
    push_assumption_for(&negative, "notify", 1);
    assert!(matches!(fresh_tick(&negative).await, LoopOutcome::TurnDone));
    assert!(
        negative.world.run_events().iter().all(|event| {
            !(event.kind == EventKind::ToolCall
                && event.bytes.get("call_id").and_then(Value::as_str)
                    == Some("job:deliver:notify:2"))
        }),
        "a negative committed result proves no effect and refuses continuation"
    );
    assert!(status::run_verdict(&negative.world.run_events()).is_none());
}

#[tokio::test]
async fn a_takeover_re_derives_instead_of_redispatching() {
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    let mut first = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut first).await,
        LoopOutcome::TurnDone
    ));
    // The process dies before the child settles: the dispatch record is
    // committed, no verdict was written.
    drop(first);
    assert!(status::verdicts(&harness.world.run_events()).is_empty());

    // The takeover is a brand-new conductor: nothing in memory survives.
    let mut second = harness.new_driver().drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut second).await,
        LoopOutcome::TurnDone
    ));
    let started: Vec<_> = harness
        .world
        .run_events()
        .into_iter()
        .filter(|event| matches!(event.kind, EventKind::ThreadStarted))
        .collect();
    assert_eq!(
        started.len(),
        1,
        "the re-drive must not dispatch a second attempt"
    );
    assert_eq!(started[0].bytes["job"]["attempt"], 1);
    assert_eq!(harness.world.admits.lock().expect("admits").len(), 1);

    // The child that was already running finishes; the takeover settles it.
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Completed));
    assert!(matches!(
        next_outcome(&mut second).await,
        LoopOutcome::TurnDone
    ));
    let verdicts = status::verdicts(&harness.world.run_events());
    assert_eq!(verdicts.len(), 1);
    assert_eq!(verdicts[0].step, "fetch");
    assert!(verdicts[0].passed);
    // Then the deliver step and the single run verdict, exactly as on the
    // first drive: replay converges, it never double-writes.
    assert!(matches!(
        next_outcome(&mut second).await,
        LoopOutcome::TurnDone
    ));
    match next_outcome(&mut second).await {
        LoopOutcome::Stopped { reason } => assert_eq!(reason, JOB_FINISHED_STOP_REASON),
        other => panic!("the run must stop, not {other:?}"),
    }
    assert_eq!(
        status::run_verdict(&harness.world.run_events())
            .expect("one run verdict")
            .outcome,
        kian_superagent::job::outcome::RunOutcome::Succeeded
    );
    assert_eq!(harness.world.sends.lock().expect("sends").len(), 1);
}

// ---------------------------------------------------------------------------
// Crash windows (§17 W1–W8, §18.4 L2)
//
// Every window is simulated the same way: build the committed prefix a crash
// at that point leaves behind, throw the conductor away, and drive a brand-new
// one over exactly that prefix. W9 (the sweep settles the firing) lives on the
// scheduler side and is covered by the cron settlement tests.
// ---------------------------------------------------------------------------

fn dispatch_count(harness: &Harness) -> usize {
    status::dispatches(&harness.world.run_events()).len()
}

fn admit_count(harness: &Harness) -> usize {
    harness.world.admits.lock().expect("admits").len()
}

fn step_verdict_count(harness: &Harness) -> usize {
    status::verdicts(&harness.world.run_events()).len()
}

fn run_verdict_count(harness: &Harness) -> usize {
    harness
        .world
        .run_events()
        .into_iter()
        .filter(|event| {
            event.kind == EventKind::EvidenceVerdict
                && event.bytes.get("gate").and_then(Value::as_str) == Some("run")
        })
        .count()
}

fn alert_count(harness: &Harness) -> usize {
    harness.world.alerts.lock().expect("alerts").len()
}

/// One tick of a conductor that did not exist before this call.
async fn fresh_tick(harness: &Harness) -> LoopOutcome {
    let driver = harness.new_driver();
    let mut stream = driver.drive(context(harness));
    next_outcome(&mut stream).await
}

fn push_event(harness: &Harness, kind: EventKind, bytes: Value) {
    let now = harness.world.now_ms();
    let mut log = harness.world.run.lock().expect("the run log");
    let seq = log.last().map(|event| event.seq + 1).unwrap_or(1);
    log.push(event(harness.run, seq, kind, bytes, now));
}

fn push_assumption(harness: &Harness, prior_attempt: u32) -> EffectAssumptionIntent {
    push_assumption_for(harness, "publish", prior_attempt)
}

fn push_assumption_for(
    harness: &Harness,
    step: &str,
    prior_attempt: u32,
) -> EffectAssumptionIntent {
    let intent = EffectAssumptionIntent {
        run: harness.run,
        step: step.to_string(),
        prior_attempt,
        assumed: EffectAssumption::NoEffect,
        reason: "operator inspected the external write".to_string(),
        requested_by: Some("alice".to_string()),
        requested_at_ms: harness.world.now_ms(),
    };
    push_event(harness, EventKind::ControlConfirm, intent.event_payload());
    intent
}

async fn enter_effect_hold(harness: &Harness) {
    let mut stream = harness.driver.drive(context(harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, interrupted_write_child(child));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::SoftFailed { .. }
    ));
    assert!(status::run_verdict(&harness.world.run_events()).is_none());
    let mut released = interrupted_write_child(child);
    released.push(event(
        child,
        4,
        EventKind::SessionEnded {
            reason: EndReason::Cancelled,
        },
        json!({}),
        harness.world.now_ms(),
    ));
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, released);
    push_event(
        harness,
        EventKind::SessionEnded {
            reason: EndReason::Failed,
        },
        json!({}),
    );
}

async fn enter_delivery_hold(harness: &Harness) {
    let mut stream = harness.driver.drive(context(harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::SoftFailed { .. }
    ));
    let events = harness.world.run_events();
    let held = status::verdicts(&events)
        .into_iter()
        .find(|verdict| verdict.step == "notify")
        .expect("the delivery hold verdict");
    assert_eq!(held.outcome, Some(AttemptOutcome::NeedsOperator));
    push_event(
        harness,
        EventKind::SessionEnded {
            reason: EndReason::Failed,
        },
        json!({}),
    );
}

#[tokio::test]
async fn w1_before_the_claim_a_redrive_dispatches_exactly_once() {
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    assert_eq!(
        harness.world.run_events().len(),
        1,
        "only the durable run row"
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(dispatch_count(&harness), 1);
    assert_eq!(admit_count(&harness), 1);
    // A second conductor over the same prefix must not dispatch a second child.
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(dispatch_count(&harness), 1);
    assert_eq!(
        admit_count(&harness),
        1,
        "the task key folds the repeat admit"
    );
}

#[tokio::test]
async fn w2_after_the_claim_before_any_dispatch_the_tick_dispatches_from_scratch() {
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    push_event(&harness, EventKind::DrainClaimed, json!({}));
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(dispatch_count(&harness), 1);
    assert_eq!(admit_count(&harness), 1);
    // Claims are engine state, not the conductor's: replay derives the same
    // single dispatch and writes no verdict out of them.
    assert!(status::verdicts(&harness.world.run_events()).is_empty());
}

#[tokio::test]
async fn w3_a_record_without_a_child_is_recreated_with_the_same_ids() {
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let child = dispatched_child(&harness);
    assert_eq!(admit_count(&harness), 1);

    // The crash landed between the record and create_session: the child has
    // no stream and no task row.
    harness.world.children.lock().expect("children").clear();
    harness.world.admits.lock().expect("admits").clear();
    harness.world.admit_keys.lock().expect("keys").clear();

    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(dispatch_count(&harness), 1, "the record is not rewritten");
    assert_eq!(admit_count(&harness), 1, "the same child is created again");
    assert_eq!(
        dispatched_child(&harness),
        child,
        "the ids derive from (run, step, attempt)"
    );

    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Completed));
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(step_verdict_count(&harness), 1, "the attempt settles once");
}

#[tokio::test]
async fn w4_a_child_created_but_never_admitted_is_readmitted_with_the_same_key() {
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let child = dispatched_child(&harness);
    // The spawner's idempotency key is thread-scoped, not task-scoped
    // (crates/kian-superagent/src/worker.rs: admit keys on the thread id), and
    // the thread id is derived from (run, step, attempt), so a re-admit
    // reconstructs the same key.
    let key = format!(
        "thread:{}",
        plan::child_thread_id(harness.run, plan::spawn_uid(harness.run, "fetch", 1))
    );

    // The crash landed between create_session and admit: the child stream has
    // one session/created event and the inbox row is missing.
    harness.world.admits.lock().expect("admits").clear();
    harness.world.admit_keys.lock().expect("keys").clear();
    let now = harness.world.now_ms();
    harness.world.children.lock().expect("children").insert(
        child,
        vec![event(child, 1, EventKind::SessionCreated, json!({}), now)],
    );

    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(dispatch_count(&harness), 1);
    let admits = harness.world.admits.lock().expect("admits").clone();
    assert_eq!(admits.len(), 1);
    assert_eq!(
        admits[0].2.as_deref(),
        Some(key.as_str()),
        "the task key is the idempotency key"
    );

    // A crash after the admit: the row is durable, so the repeat admit folds.
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(admit_count(&harness), 1, "first write wins");
}

#[tokio::test]
async fn w5_an_admitted_child_that_never_drained_is_never_re_admitted() {
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let child = dispatched_child(&harness);
    let now = harness.world.now_ms();
    harness.world.children.lock().expect("children").insert(
        child,
        vec![
            event(child, 1, EventKind::SessionCreated, json!({}), now),
            event(
                child,
                2,
                EventKind::InputAdmitted,
                json!({"role": "user", "content": "do the step"}),
                now + 1,
            ),
        ],
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(dispatch_count(&harness), 1);
    assert_eq!(
        admit_count(&harness),
        1,
        "a durable row is not written twice"
    );

    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Completed));
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(step_verdict_count(&harness), 1);
}

#[tokio::test]
async fn w6_a_child_mid_turn_is_only_observed() {
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let child = dispatched_child(&harness);
    let now = harness.world.now_ms();
    harness.world.children.lock().expect("children").insert(
        child,
        vec![
            event(child, 1, EventKind::SessionCreated, json!({}), now),
            event(
                child,
                2,
                EventKind::InputAdmitted,
                json!({"role": "user", "content": "do the step"}),
                now + 1,
            ),
            event(
                child,
                3,
                EventKind::ToolCall,
                json!({"call_id": "c1", "tool": "fetch", "args": {}}),
                now + 2,
            ),
        ],
    );
    for _ in 0..2 {
        assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    }
    assert_eq!(dispatch_count(&harness), 1);
    assert_eq!(admit_count(&harness), 1);
    assert_eq!(
        step_verdict_count(&harness),
        0,
        "a running child is not a verdict"
    );

    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Completed));
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(step_verdict_count(&harness), 1);
}

#[tokio::test]
async fn w7_a_deliver_intent_without_a_receipt_is_never_resent() {
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Completed));
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(step_verdict_count(&harness), 1);

    // The crash landed after the send intent and before the adapter returned.
    push_event(
        &harness,
        EventKind::ToolCall,
        json!({
            "call_id": "job:deliver:notify:1",
            "tool": "reply",
            "args": {
                "channel": "mock-im",
                "target": {"handle": "owner"},
                "content": {"text": "the digest"},
            },
        }),
    );

    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let verdicts = status::verdicts(&harness.world.run_events());
    assert_eq!(verdicts.len(), 2);
    assert_eq!(verdicts[1].step, "notify");
    assert_eq!(
        verdicts[1].outcome,
        Some(kian_superagent::job::outcome::AttemptOutcome::NeedsOperator),
        "an unknown send outcome is needs_operator, never a silent retry"
    );
    assert!(
        harness.world.sends.lock().expect("sends").is_empty(),
        "the adapter is not called again"
    );

    match fresh_tick(&harness).await {
        LoopOutcome::SoftFailed { reason } => {
            assert!(reason.contains("needs an operator"), "{reason}");
        }
        other => panic!("the run must enter a hold, not {other:?}"),
    }
    assert_eq!(run_verdict_count(&harness), 0);
    assert_eq!(alert_count(&harness), 0);
    push_event(
        &harness,
        EventKind::SessionEnded {
            reason: EndReason::Failed,
        },
        json!({}),
    );

    // A re-drive of the ended stream writes nothing new.
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(run_verdict_count(&harness), 0);
    assert_eq!(alert_count(&harness), 0);
}

#[tokio::test]
async fn w8_committed_verdicts_without_an_end_settle_the_run_once() {
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Failed));
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(step_verdict_count(&harness), 1);
    assert_eq!(
        run_verdict_count(&harness),
        0,
        "the crash left no run verdict"
    );
    assert_eq!(alert_count(&harness), 0);

    match fresh_tick(&harness).await {
        LoopOutcome::SoftFailed { reason } => assert_eq!(reason, JOB_FAILED_REASON),
        other => panic!("the run must fail, not {other:?}"),
    }
    assert_eq!(run_verdict_count(&harness), 1);
    assert_eq!(alert_count(&harness), 1);

    // The run verdict is the truth a re-drive reads: no second one, no second
    // alert, no rewritten step verdict.
    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    assert_eq!(run_verdict_count(&harness), 1);
    assert_eq!(step_verdict_count(&harness), 1);
    assert_eq!(alert_count(&harness), 1);
}

#[tokio::test]
async fn a_settled_step_harvests_its_artifact_from_the_final_message() {
    let harness = harness_for(proposal_plan(), vec![online(WORKER, &["repo.kian"])], None);
    let mut stream = harness.driver.drive(context(&harness));

    let first = next_outcome(&mut stream).await;
    assert!(
        matches!(first, LoopOutcome::TurnDone),
        "first tick: {first:?}"
    );
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, proposal_child(child));

    // Tick 2: the child's final message is committed as the artifact call.
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let events = harness.world.run_events();
    let harvest = events
        .iter()
        .find(|event| {
            event.kind == EventKind::ToolCall && event.bytes["tool"] == status::ARTIFACT_TOOL
        })
        .expect("one artifact intent on the run stream");
    assert_eq!(harvest.bytes["call_id"], "job:artifact:patch:1");
    let artifact = harvest.bytes["args"]["artifact"].clone();
    assert_eq!(artifact["step"], "patch");
    assert_eq!(artifact["name"], "patch");
    assert_eq!(artifact["media"], "text");
    assert_eq!(artifact["bytes"].as_u64(), Some(PATCH.len() as u64));
    assert_eq!(artifact["sha256"], plan::digest_text(PATCH));
    assert_eq!(artifact["ref"]["session"], child.0.to_string());
    assert_eq!(artifact["ref"]["seq"].as_u64(), Some(2));
    assert_eq!(artifact["producer"]["run"], format!("{JOB}@{SLOT}"));
    assert_eq!(artifact["producer"]["step"], "patch");
    assert_eq!(artifact["producer"]["attempt"].as_u64(), Some(1));

    assert!(
        !events.iter().any(|event| {
            event.kind == EventKind::ToolResult && event.bytes["call_id"] == "job:artifact:patch:1"
        }),
        "the call is committed before its result"
    );

    // Tick 3 closes the pair.
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let events = harness.world.run_events();
    let result = events
        .iter()
        .find(|event| {
            event.kind == EventKind::ToolResult && event.bytes["call_id"] == "job:artifact:patch:1"
        })
        .expect("the artifact intent is closed");
    assert_eq!(result.bytes["ok"], true);
    assert_eq!(result.bytes["result"]["artifact"], artifact);

    // Tick 4 settles the attempt only after the pair exists.
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let events = harness.world.run_events();
    let verdicts = status::verdicts(&events);
    assert_eq!(verdicts.len(), 1);
    assert_eq!(verdicts[0].step, "patch");
    assert!(verdicts[0].passed, "{verdicts:#?}");

    // Tick 5: the only step is terminal, so the run settles succeeded.
    match next_outcome(&mut stream).await {
        LoopOutcome::Stopped { reason } => assert_eq!(reason, JOB_FINISHED_STOP_REASON),
        other => panic!("the run must stop, not {other:?}"),
    }
    let events = harness.world.run_events();
    let verdict = status::run_verdict(&events).expect("one run verdict");
    assert_eq!(
        verdict.outcome,
        kian_superagent::job::outcome::RunOutcome::Succeeded
    );
    let artifacts = status::artifacts(&events, &proposal_plan());
    assert_eq!(artifacts.len(), 1, "{artifacts:#?}");
    assert_eq!(artifacts[0].name, "patch");
    assert!(artifacts[0].within_cap);
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event.kind == EventKind::ToolCall
                    && event.bytes.get("call_id").and_then(Value::as_str)
                        == Some("job:artifact:patch:1")
            })
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event.kind == EventKind::ToolResult
                    && event.bytes.get("call_id").and_then(Value::as_str)
                        == Some("job:artifact:patch:1")
            })
            .count(),
        1
    );
}

#[tokio::test]
async fn a_binary_receipt_commits_one_verified_event_carried_blob_before_the_verdict() {
    const BYTES: &[u8] = b"binary-report";
    let id = kian_superagent::job::artifact::sha256_id(BYTES);
    let harness = harness_for(binary_plan(1024), vec![online(WORKER, &[])], None);
    harness.blobs.insert(&id, "application/pdf", BYTES);
    let events = settle_binary(&harness, |child| {
        binary_child(
            child,
            &[(
                "put-1",
                "artifact_put",
                "report",
                BYTES.len() as u64,
                "application/pdf",
            )],
        )
    })
    .await;
    let call = events
        .iter()
        .find(|event| {
            event.kind == EventKind::ToolCall
                && event.bytes.get("call_id").and_then(Value::as_str)
                    == Some("job:artifact:report:1")
        })
        .expect("one artifact call");
    let result = events
        .iter()
        .find(|event| {
            event.kind == EventKind::ToolResult
                && event.bytes.get("call_id").and_then(Value::as_str)
                    == Some("job:artifact:report:1")
        })
        .expect("one artifact result");
    let verdict = verdict(&events, "step:report").expect("the step verdict");
    assert!(call.seq < result.seq && result.seq < verdict.seq);
    let artifact = &call.bytes["args"]["artifact"];
    assert_eq!(artifact["media"], "binary");
    assert_eq!(artifact["bytes"], BYTES.len());
    assert_eq!(artifact["sha256"], format!("sha256:{id}"));
    assert_eq!(
        artifact["blob"],
        json!({"artifact": {"id": id, "size": BYTES.len(), "media_type": "application/pdf"}})
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event.kind == EventKind::ToolCall
                    && event.bytes.get("call_id").and_then(Value::as_str)
                        == Some("job:artifact:report:1")
            })
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event.kind == EventKind::ToolResult
                    && event.bytes.get("call_id").and_then(Value::as_str)
                        == Some("job:artifact:report:1")
            })
            .count(),
        1
    );
    assert_eq!(verdict.bytes["job"]["outcome"], "succeeded");
    assert_eq!(
        status::artifacts(&events, &binary_plan(1024))[0].bytes,
        BYTES.len() as u64
    );
}

#[tokio::test]
async fn binary_receipt_missing_ambiguous_and_malformed_are_unavailable_without_a_pair() {
    for (receipts, malformed) in [
        (vec![], false),
        (
            vec![
                ("put-1", "artifact_put", "report", 13, "application/pdf"),
                ("put-2", "artifact_put", "report", 13, "application/pdf"),
            ],
            false,
        ),
        (
            vec![("put-1", "artifact_put", "report", 13, "application/pdf")],
            true,
        ),
    ] {
        let harness = harness_for(binary_plan(1024), vec![online(WORKER, &[])], None);
        let id = kian_superagent::job::artifact::sha256_id(b"binary-report");
        harness
            .blobs
            .insert(&id, "application/pdf", b"binary-report");
        let events = settle_binary(&harness, move |child| {
            if malformed {
                vec![
                    event(
                        child,
                        1,
                        EventKind::InputAdmitted,
                        json!({"role": "user", "content": "do the step"}),
                        1_700_000_000_100,
                    ),
                    event(
                        child,
                        2,
                        EventKind::ToolCall,
                        json!({
                            "role": "assistant",
                            "content": {"id": "put-1", "name": "artifact_put", "arguments": {}}
                        }),
                        1_700_000_000_101,
                    ),
                    event(
                        child,
                        3,
                        EventKind::AssistantMessage,
                        json!({"role": "assistant", "content": {"text": "report ready"}}),
                        1_700_000_000_102,
                    ),
                    event(
                        child,
                        4,
                        EventKind::SessionEnded {
                            reason: EndReason::Completed,
                        },
                        json!({}),
                        1_700_000_000_103,
                    ),
                ]
            } else {
                binary_child(child, &receipts)
            }
        })
        .await;
        let verdict = verdict(&events, "step:report").expect("the failed verdict");
        assert_eq!(verdict.bytes["job"]["outcome"], "failed");
        assert!(
            verdict.bytes["checks"]
                .as_array()
                .unwrap()
                .iter()
                .any(|check| {
                    check["name"] == "artifact_unavailable" && check["passed"] == false
                })
        );
        assert!(!events.iter().any(|event| {
            event.kind == EventKind::ToolCall
                && event.bytes.get("tool").and_then(Value::as_str) == Some(status::ARTIFACT_TOOL)
        }));
        assert_eq!(harness.blobs.reads.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn binary_blob_missing_digest_mismatch_and_over_cap_map_to_closed_checks() {
    let id = kian_superagent::job::artifact::sha256_id(b"binary-report");
    let missing = harness_for(binary_plan(1024), vec![online(WORKER, &[])], None);
    let events = settle_binary(&missing, |child| {
        binary_child(
            child,
            &[("put-1", "artifact_put", "report", 13, "application/pdf")],
        )
    })
    .await;
    let missing_verdict = verdict(&events, "step:report").expect("missing blob verdict");
    assert!(
        missing_verdict.bytes["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|check| { check["name"] == "artifact_unavailable" && check["passed"] == false })
    );

    let mismatch = harness_for(binary_plan(1024), vec![online(WORKER, &[])], None);
    mismatch
        .blobs
        .insert(&id, "application/pdf", b"corrupt-byte!");
    let events = settle_binary(&mismatch, |child| {
        binary_child(
            child,
            &[("put-1", "artifact_put", "report", 13, "application/pdf")],
        )
    })
    .await;
    let mismatch_verdict = verdict(&events, "step:report").expect("digest mismatch verdict");
    assert!(
        mismatch_verdict.bytes["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|check| {
                check["name"] == "artifact_digest_mismatch" && check["passed"] == false
            })
    );

    let capped = harness_for(binary_plan(4), vec![online(WORKER, &[])], None);
    capped
        .blobs
        .insert(&id, "application/pdf", b"binary-report");
    let events = settle_binary(&capped, |child| {
        binary_child(
            child,
            &[("put-1", "artifact_put", "report", 13, "application/pdf")],
        )
    })
    .await;
    let cap_verdict = verdict(&events, "step:report").expect("over-cap verdict");
    assert!(
        cap_verdict.bytes["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|check| { check["name"] == "artifact_within_cap" && check["passed"] == false })
    );
    assert!(!events.iter().any(|event| {
        event.kind == EventKind::ToolCall
            && event.bytes.get("call_id").and_then(Value::as_str) == Some("job:artifact:report:1")
    }));
}

#[tokio::test]
async fn a_binary_artifact_pair_repairs_a_missing_result_without_a_second_call() {
    const BYTES: &[u8] = b"binary-report";
    let id = kian_superagent::job::artifact::sha256_id(BYTES);
    let harness = harness_for(binary_plan(1024), vec![online(WORKER, &[])], None);
    harness.blobs.insert(&id, "application/pdf", BYTES);
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(&harness);
    harness.world.children.lock().expect("children").insert(
        child,
        binary_child(
            child,
            &[(
                "put-1",
                "artifact_put",
                "report",
                BYTES.len() as u64,
                "application/pdf",
            )],
        ),
    );
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    drop(stream);
    let before = harness.world.run_events();
    assert!(before.iter().any(|event| {
        event.kind == EventKind::ToolCall
            && event.bytes.get("call_id").and_then(Value::as_str) == Some("job:artifact:report:1")
    }));
    assert!(!before.iter().any(|event| {
        event.kind == EventKind::ToolResult
            && event.bytes.get("call_id").and_then(Value::as_str) == Some("job:artifact:report:1")
    }));

    for _ in 0..4 {
        let _ = fresh_tick(&harness).await;
        if verdict(&harness.world.run_events(), "step:report").is_some() {
            break;
        }
    }
    let events = harness.world.run_events();
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event.kind == EventKind::ToolCall
                    && event.bytes.get("call_id").and_then(Value::as_str)
                        == Some("job:artifact:report:1")
            })
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event.kind == EventKind::ToolResult
                    && event.bytes.get("call_id").and_then(Value::as_str)
                        == Some("job:artifact:report:1")
            })
            .count(),
        1
    );
}

#[tokio::test]
async fn an_existing_binary_pair_is_reverified_with_closed_failure_checks() {
    const BYTES: &[u8] = b"binary-report";
    let id = kian_superagent::job::artifact::sha256_id(BYTES);
    for (corrupt, check) in [
        (Some(b"corrupt-byte!"), "artifact_digest_mismatch"),
        (None, "artifact_unavailable"),
    ] {
        let harness = harness_for(binary_plan(1024), vec![online(WORKER, &[])], None);
        harness.blobs.insert(&id, "application/pdf", BYTES);
        let mut stream = harness.driver.drive(context(&harness));
        assert!(matches!(
            next_outcome(&mut stream).await,
            LoopOutcome::TurnDone
        ));
        let child = dispatched_child(&harness);
        harness.world.children.lock().expect("children").insert(
            child,
            binary_child(
                child,
                &[(
                    "put-1",
                    "artifact_put",
                    "report",
                    BYTES.len() as u64,
                    "application/pdf",
                )],
            ),
        );
        assert!(matches!(
            next_outcome(&mut stream).await,
            LoopOutcome::TurnDone
        ));
        assert!(matches!(
            next_outcome(&mut stream).await,
            LoopOutcome::TurnDone
        ));
        assert!(status::verdicts(&harness.world.run_events()).is_empty());
        drop(stream);

        match corrupt {
            Some(bytes) => harness.blobs.insert(&id, "application/pdf", bytes),
            None => harness.blobs.remove(&id),
        }
        for _ in 0..4 {
            let _ = fresh_tick(&harness).await;
            if verdict(&harness.world.run_events(), "step:report").is_some() {
                break;
            }
        }
        let events = harness.world.run_events();
        let failed = verdict(&events, "step:report").expect("reverified verdict");
        assert!(
            failed.bytes["checks"]
                .as_array()
                .unwrap()
                .iter()
                .any(|seen| { seen["name"] == check && seen["passed"] == false })
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| {
                    event.kind == EventKind::ToolCall
                        && event.bytes.get("call_id").and_then(Value::as_str)
                            == Some("job:artifact:report:1")
                })
                .count(),
            1
        );
    }
}

#[tokio::test]
async fn binary_delivery_passes_the_exact_verified_bytes_to_a_capable_adapter() {
    const BYTES: &[u8] = b"binary-report";
    let id = kian_superagent::job::artifact::sha256_id(BYTES);
    let harness = harness_for(binary_deliver_plan(), vec![online(WORKER, &[])], None);
    harness.blobs.insert(&id, "application/pdf", BYTES);
    let _ = settle_binary(&harness, |child| {
        binary_child(
            child,
            &[(
                "put-1",
                "artifact_put",
                "report",
                BYTES.len() as u64,
                "application/pdf",
            )],
        )
    })
    .await;
    let events = tick_until_verdict(&harness, "notify").await;
    let receipt = events
        .iter()
        .find(|event| event.kind == EventKind::ChannelDelivered)
        .unwrap_or_else(|| panic!("the delivery receipt: {events:#?}"));
    assert_eq!(receipt.bytes["call_id"], "job:deliver:notify:1");
    let attachments = harness.world.attachments.lock().expect("attachments");
    assert_eq!(attachments.len(), 1);
    assert_eq!(
        attachments[0],
        Some(ChannelAttachment {
            media_type: "application/pdf".into(),
            bytes: BYTES.to_vec(),
        })
    );
    let verdict = verdict(&events, "step:notify").expect("delivery verdict");
    assert_eq!(verdict.bytes["job"]["outcome"], "succeeded");
}

#[tokio::test]
async fn a_non_capable_binary_delivery_is_refused_before_intent_or_send() {
    const BYTES: &[u8] = b"binary-report";
    let id = kian_superagent::job::artifact::sha256_id(BYTES);
    let harness = harness_for(binary_deliver_plan(), vec![online(WORKER, &[])], None);
    harness.blobs.insert(&id, "application/pdf", BYTES);
    let _ = settle_binary(&harness, |child| {
        binary_child(
            child,
            &[(
                "put-1",
                "artifact_put",
                "report",
                BYTES.len() as u64,
                "application/pdf",
            )],
        )
    })
    .await;
    let reads = harness.blobs.reads.load(Ordering::Relaxed);
    harness.world.supports_media.store(false, Ordering::Release);
    let events = tick_until_verdict(&harness, "notify").await;
    let verdict = verdict(&events, "step:notify").expect("delivery verdict");
    assert!(
        verdict.bytes["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|check| {
                check["name"] == "delivery_media_unsupported" && check["passed"] == false
            })
    );
    assert!(!events.iter().any(|event| {
        event.kind == EventKind::ToolCall
            && event.bytes.get("call_id").and_then(Value::as_str) == Some("job:deliver:notify:1")
    }));
    assert!(harness.world.sends.lock().expect("sends").is_empty());
    assert_eq!(
        harness.blobs.reads.load(Ordering::Relaxed),
        reads,
        "capability refusal precedes any blob read"
    );
}

#[tokio::test]
async fn a_binary_blob_lost_before_delivery_intent_sends_nothing() {
    const BYTES: &[u8] = b"binary-report";
    let id = kian_superagent::job::artifact::sha256_id(BYTES);
    let harness = harness_for(binary_deliver_plan(), vec![online(WORKER, &[])], None);
    harness.blobs.insert(&id, "application/pdf", BYTES);
    let _ = settle_binary(&harness, |child| {
        binary_child(
            child,
            &[(
                "put-1",
                "artifact_put",
                "report",
                BYTES.len() as u64,
                "application/pdf",
            )],
        )
    })
    .await;
    harness.blobs.remove(&id);
    let events = tick_until_verdict(&harness, "notify").await;
    let failed = verdict(&events, "step:notify").expect("delivery verdict");
    assert!(
        failed.bytes["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|check| { check["name"] == "artifact_unavailable" && check["passed"] == false })
    );
    assert!(!events.iter().any(|event| {
        event.kind == EventKind::ToolCall
            && event.bytes.get("call_id").and_then(Value::as_str) == Some("job:deliver:notify:1")
    }));
    assert!(harness.world.sends.lock().expect("sends").is_empty());
}

#[tokio::test]
async fn a_binary_delivery_retry_reuses_committed_bytes_without_rereading_the_blob() {
    const BYTES: &[u8] = b"binary-report";
    let id = kian_superagent::job::artifact::sha256_id(BYTES);
    let mut plan = binary_deliver_plan();
    plan.steps[1].retries = 1;
    let harness = harness_for(plan, vec![online(WORKER, &[])], None);
    harness.blobs.insert(&id, "application/pdf", BYTES);
    let _ = settle_binary(&harness, |child| {
        binary_child(
            child,
            &[(
                "put-1",
                "artifact_put",
                "report",
                BYTES.len() as u64,
                "application/pdf",
            )],
        )
    })
    .await;
    *harness.world.deliver_error.lock().expect("delivery error") =
        Some(ChannelError::Unavailable("try again".into()));
    let before_delivery = harness.blobs.reads.load(Ordering::Relaxed);
    let first = tick_until_verdict(&harness, "notify").await;
    assert_eq!(
        verdict(&first, "step:notify").expect("first verdict").bytes["job"]["outcome"],
        "failed"
    );
    let reads = harness.blobs.reads.load(Ordering::Relaxed);
    assert!(
        reads > before_delivery,
        "the first delivery verifies the blob before its intent"
    );

    harness.blobs.remove(&id);
    let later = harness.world.now_ms() + 5_000;
    *harness.world.clock.lock().expect("clock") = later;
    for _ in 0..10 {
        let _ = fresh_tick(&harness).await;
        if status::step_verdicts(&harness.world.run_events())
            .iter()
            .any(|verdict| verdict.step == "notify" && verdict.attempt == 2 && verdict.passed)
        {
            break;
        }
    }
    let events = harness.world.run_events();
    assert!(
        status::step_verdicts(&events)
            .iter()
            .any(|verdict| verdict.step == "notify" && verdict.attempt == 2 && verdict.passed)
    );
    assert_eq!(
        harness.blobs.reads.load(Ordering::Relaxed),
        reads,
        "the retry reconstructs exact bytes from the committed intent"
    );
    let attachments = harness.world.attachments.lock().expect("attachments");
    assert_eq!(attachments.len(), 2);
    assert!(attachments.iter().all(|attachment| {
        attachment.as_ref().is_some_and(|attachment| {
            attachment.media_type == "application/pdf" && attachment.bytes == BYTES
        })
    }));
}

#[tokio::test]
async fn structured_output_refusals_settle_invalid_output_without_an_artifact() {
    for (text, expected) in [
        (None, "no non-empty final assistant output"),
        (Some(""), "no non-empty final assistant output"),
        (Some("not json"), "not a single JSON value"),
        (Some(r#"{"value":"wrong"}"#), "type: "),
    ] {
        let (_, events, _) = settle_structured(text, EndReason::Completed).await;
        let verdict = status::verdicts(&events)
            .into_iter()
            .find(|verdict| verdict.step == "report")
            .expect("a step verdict");
        assert_eq!(verdict.outcome, Some(AttemptOutcome::InvalidOutput));
        assert!(!verdict.passed);
        let report = events
            .iter()
            .find(|event| {
                event.kind == EventKind::EvidenceVerdict
                    && event.bytes.get("gate").and_then(Value::as_str) == Some("step:report")
            })
            .and_then(|event| event.bytes.get("checks"))
            .and_then(Value::as_array)
            .and_then(|checks| {
                checks
                    .iter()
                    .find(|check| check["name"] == "report_matches_schema")
            })
            .expect("the schema check");
        assert_eq!(report["passed"], false);
        assert!(
            report["detail"]
                .as_str()
                .is_some_and(|detail| detail.starts_with(expected)),
            "{report}"
        );
        assert!(
            !report["detail"]
                .as_str()
                .is_some_and(|detail| detail.contains("wrong")),
            "the refusal never copies the rejected value"
        );
        assert!(
            events.iter().any(|event| {
                event.kind == EventKind::EvidenceVerdict
                    && event.bytes.get("gate").and_then(Value::as_str) == Some("step:report")
                    && event.bytes["checks"].as_array().is_some_and(|checks| {
                        checks.iter().any(|check| {
                            check["name"] == "artifact_within_cap" && check["passed"] == false
                        })
                    })
            }),
            "invalid output cannot claim an artifact"
        );
        assert!(
            !events.iter().any(|event| {
                event.kind == EventKind::ToolCall
                    && event.bytes.get("call_id").and_then(Value::as_str)
                        == Some("job:artifact:report:1")
            }),
            "invalid structured output never gets an artifact"
        );
    }
}

#[tokio::test]
async fn a_failed_child_with_invalid_schema_output_is_invalid_output() {
    let (_, events, _) = settle_structured(Some("not json"), EndReason::Failed).await;
    let verdict = status::verdicts(&events)
        .into_iter()
        .find(|verdict| verdict.step == "report")
        .expect("a step verdict");
    assert_eq!(verdict.outcome, Some(AttemptOutcome::InvalidOutput));
}

#[tokio::test]
async fn an_unknown_effect_outranks_invalid_structured_output() {
    let job: JobPlan = serde_json::from_value(json!({
        "id": JOB,
        "steps": [{
            "id": "report",
            "prompt": "report a value",
            "requires": ["net.unrestricted"],
            "effect": "write",
            "produces": {"name": "report", "max_bytes": 4096},
            "output_schema": {
                "type": "object",
                "required": ["value"],
                "properties": {"value": {"type": "integer"}},
                "additionalProperties": false
            }
        }]
    }))
    .expect("a valid structured-output write plan");
    let harness = harness_for(job, vec![online(WORKER, &["net.unrestricted"])], None);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let child = dispatched_child(&harness);
    let now = 1_700_000_000_100;
    harness.world.children.lock().expect("children").insert(
        child,
        vec![
            event(
                child,
                1,
                EventKind::InputAdmitted,
                json!({"role": "user", "content": "report a value"}),
                now,
            ),
            event(
                child,
                2,
                EventKind::ToolCall,
                json!({"call_id": "c1", "tool": "write", "args": {}}),
                now + 1,
            ),
            event(
                child,
                3,
                EventKind::AssistantMessage,
                json!({"role": "assistant", "content": {"text": "not json"}}),
                now + 2,
            ),
            event(
                child,
                4,
                EventKind::SessionEnded {
                    reason: EndReason::Completed,
                },
                json!({}),
                now + 3,
            ),
        ],
    );
    for _ in 0..4 {
        if !status::verdicts(&harness.world.run_events()).is_empty() {
            break;
        }
        assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    }
    let events = harness.world.run_events();
    let verdict = status::verdicts(&events)
        .into_iter()
        .find(|verdict| verdict.step == "report")
        .expect("a step verdict");
    assert_eq!(
        verdict.outcome,
        Some(AttemptOutcome::NeedsOperator),
        "an unknown write outranks the schema refusal"
    );
    assert!(!verdict.passed);
    let report = events
        .iter()
        .find(|event| {
            event.kind == EventKind::EvidenceVerdict
                && event.bytes.get("gate").and_then(Value::as_str) == Some("step:report")
        })
        .and_then(|event| event.bytes.get("checks"))
        .and_then(Value::as_array)
        .expect("the step checks");
    assert!(
        report
            .iter()
            .any(|check| { check["name"] == "effect_gate" && check["passed"] == false })
    );
    assert!(
        report
            .iter()
            .any(|check| { check["name"] == "report_matches_schema" && check["passed"] == false })
    );
    assert!(
        status::run_verdict(&events).is_none(),
        "an operator hold has no run verdict"
    );
    assert!(
        !events.iter().any(|event| {
            event.kind == EventKind::ToolCall
                && event.bytes.get("tool").and_then(Value::as_str) == Some(status::ARTIFACT_TOOL)
        }),
        "invalid output commits no artifact"
    );
}

#[tokio::test]
async fn valid_structured_output_preserves_child_bytes_before_the_verdict() {
    let text = "{\n  \"value\": 1.0,\n  \"answer\": \"\\u0061\"\n}\n";
    let (job, events, child_events) = settle_structured(Some(text), EndReason::Completed).await;
    let child_event = child_events
        .iter()
        .find(|event| event.kind == EventKind::AssistantMessage)
        .expect("the child final answer");
    assert_eq!(child_event.bytes["content"]["text"], text);

    let artifact_call = events
        .iter()
        .find(|event| {
            event.kind == EventKind::ToolCall
                && event.bytes.get("call_id").and_then(Value::as_str)
                    == Some("job:artifact:report:1")
        })
        .expect("the artifact intent");
    let artifact = &artifact_call.bytes["args"]["artifact"];
    assert_eq!(artifact["bytes"].as_u64(), Some(text.len() as u64));
    assert_eq!(artifact["sha256"], plan::digest_text(text));
    let artifact_result = events
        .iter()
        .find(|event| {
            event.kind == EventKind::ToolResult
                && event.bytes.get("call_id").and_then(Value::as_str)
                    == Some("job:artifact:report:1")
        })
        .expect("the artifact result");
    let verdict = events
        .iter()
        .find(|event| {
            event.kind == EventKind::EvidenceVerdict
                && event.bytes.get("gate").and_then(Value::as_str) == Some("step:report")
        })
        .expect("the step verdict");
    assert!(
        artifact_call.seq < artifact_result.seq && artifact_result.seq < verdict.seq,
        "the artifact pair settles before the verdict"
    );
    assert!(
        verdict.bytes["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|check| check["name"] == "report_matches_schema" && check["passed"] == true)
    );
    let artifacts = status::artifacts(&events, &job);
    assert_eq!(artifacts.len(), 1);
    assert!(artifacts[0].within_cap);
}

#[tokio::test]
async fn a_publish_step_commits_the_artifact_and_settles_from_its_receipt() {
    let harness = harness_for(publish_plan(), vec![online(WORKER, &["repo.kian"])], None);
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("the children")
        .insert(child, proposal_child(child));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let finished = next_outcome(&mut stream).await;
    assert!(
        matches!(finished, LoopOutcome::Stopped { .. }),
        "the run finished: {finished:?}"
    );

    let events = harness.world.run_events();
    let branch = format!("selfdev/{}", harness.run.0);
    let intent = events
        .iter()
        .find(|event| {
            event.kind == EventKind::ToolCall
                && event.bytes.get("tool").and_then(Value::as_str) == Some("job.publish")
        })
        .expect("a publish intent");
    assert_eq!(intent.bytes["call_id"], json!(PUBLISH_CALL));
    assert_eq!(intent.bytes["args"]["step"], json!("publish"));
    assert_eq!(intent.bytes["args"]["attempt"], json!(1));
    assert_eq!(intent.bytes["args"]["branch"], json!(branch));
    assert_eq!(intent.bytes["args"]["base_commit"], json!("0".repeat(40)));
    assert_eq!(
        intent.bytes["args"]["worktree"],
        json!(format!(
            "/tmp/kian/.agents/worktrees/selfdev-{}",
            harness.run.0
        ))
    );
    assert_eq!(
        intent.bytes["args"]["from"]["sha256"],
        json!(plan::digest_text(PATCH))
    );

    let receipt = events
        .iter()
        .find(|event| {
            event.kind == EventKind::ToolResult
                && event.bytes.get("call_id").and_then(Value::as_str) == Some(PUBLISH_CALL)
        })
        .expect("a publish receipt");
    assert_eq!(receipt.bytes["ok"], json!(true));
    assert_eq!(receipt.bytes["result"]["commit"], json!(PUBLISH_COMMIT));
    assert_eq!(receipt.bytes["result"]["gate"]["exit_code"], json!(0));
    assert_eq!(
        receipt.bytes["result"]["push"]["ref"],
        json!(format!("refs/heads/{branch}"))
    );
    assert_eq!(
        receipt.bytes["result"]["pull_request"]["head"],
        json!(branch)
    );
    assert_eq!(
        receipt.bytes["result"]["pull_request"]["url"],
        json!("https://example.test/pr/1")
    );

    let requests = harness
        .world
        .publish_requests
        .lock()
        .expect("the publish requests")
        .clone();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].patch, PATCH);
    assert!(requests[0].push, "the plan asked for the push");
    assert!(
        requests[0].pull_request,
        "the plan asked for the pull request"
    );
    assert_eq!(
        requests[0]
            .trailers
            .iter()
            .map(|(key, _)| key.as_str())
            .collect::<Vec<_>>(),
        vec![
            "Kian-Run",
            "Kian-Plan-Digest",
            "Kian-Patch-Sha256",
            "Kian-Pack"
        ]
    );

    let verdict = status::verdicts(&events)
        .into_iter()
        .find(|verdict| verdict.step == "publish")
        .expect("a publish verdict");
    assert!(verdict.passed);
    assert_eq!(verdict.outcome, Some(AttemptOutcome::Succeeded));
    assert_eq!(status::publish_receipts(&events).len(), 1);
    let view = status::view(&events).expect("the run's view");
    let rendered = status::render(&view);
    assert!(rendered.contains("pushed"), "{rendered}");
    assert!(
        rendered.contains("pr https://example.test/pr/1"),
        "{rendered}"
    );
}

#[tokio::test]
async fn a_publish_intent_without_a_receipt_waits_for_an_operator() {
    let harness = harness_for(publish_plan(), vec![online(WORKER, &["repo.kian"])], None);
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("the children")
        .insert(child, proposal_child(child));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    {
        let mut log = harness.world.run.lock().expect("the run log");
        log.retain(|event| {
            let publish_result = event.kind == EventKind::ToolResult
                && event.bytes.get("call_id").and_then(Value::as_str) == Some(PUBLISH_CALL);
            let publish_verdict = event.kind == EventKind::EvidenceVerdict
                && event.bytes.get("gate").and_then(Value::as_str) == Some("step:publish");
            !publish_result && !publish_verdict
        });
    }
    let mut restarted = harness.new_driver().drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut restarted).await,
        LoopOutcome::TurnDone
    ));
    let events = harness.world.run_events();
    let verdict = status::verdicts(&events)
        .into_iter()
        .find(|verdict| verdict.step == "publish")
        .expect("a re-derived publish verdict");
    assert_eq!(verdict.outcome, Some(AttemptOutcome::NeedsOperator));
    assert!(!verdict.passed);
}

#[tokio::test]
async fn an_occupied_worktree_needs_an_operator_and_is_never_retried() {
    let harness = harness_for(publish_plan(), vec![online(WORKER, &["repo.kian"])], None);
    *harness
        .world
        .publish_behavior
        .lock()
        .expect("the publish behavior") = PublishBehavior::Occupied;
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("the children")
        .insert(child, proposal_child(child));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let finished = next_outcome(&mut stream).await;
    assert!(
        matches!(finished, LoopOutcome::SoftFailed { .. }),
        "a needs_operator step fails the run: {finished:?}"
    );
    let events = harness.world.run_events();
    let verdict = status::verdicts(&events)
        .into_iter()
        .find(|verdict| verdict.step == "publish")
        .expect("a publish verdict");
    assert_eq!(verdict.outcome, Some(AttemptOutcome::NeedsOperator));
    assert_eq!(
        harness
            .world
            .publish_requests
            .lock()
            .expect("the publish requests")
            .len(),
        1,
        "a publish is never retried"
    );
}

#[tokio::test]
async fn a_timed_out_publish_uses_its_intent_as_the_effect_fact() {
    let mut plan = publish_plan();
    plan.steps[1].timeout_ms = 1_000;
    let harness = harness_for(plan, vec![online(WORKER, &["repo.kian"])], None);
    *harness
        .world
        .publish_behavior
        .lock()
        .expect("the publish behavior") = PublishBehavior::Hang;
    let mut stream = harness.driver.drive(context(&harness));
    for _ in 0..5 {
        assert!(matches!(
            next_outcome(&mut stream).await,
            LoopOutcome::TurnDone
        ));
        if harness
            .world
            .children
            .lock()
            .expect("the children")
            .is_empty()
        {
            let child = dispatched_child(&harness);
            harness
                .world
                .children
                .lock()
                .expect("the children")
                .insert(child, proposal_child(child));
        }
    }
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::SoftFailed { .. }
    ));
    let events = harness.world.run_events();
    let verdict = status::verdicts(&events)
        .into_iter()
        .find(|verdict| verdict.step == "publish")
        .expect("a publish verdict");
    assert_eq!(verdict.outcome, Some(AttemptOutcome::NeedsOperator));
    let payload = events
        .iter()
        .rev()
        .find(|event| {
            event.kind == EventKind::EvidenceVerdict
                && event.bytes["gate"].as_str() == Some("step:publish")
        })
        .expect("publish verdict payload");
    let checks = payload.bytes["checks"].as_array().unwrap();
    assert!(checks.iter().any(|check| check["name"] == "timeout"));
    assert!(
        checks
            .iter()
            .any(|check| check["name"] == "effect_gate" && check["passed"] == false)
    );
}

#[tokio::test]
async fn cancel_before_dispatch_writes_one_cancelled_verdict_and_no_child() {
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    harness
        .world
        .queue_input(json!({"role": "user", "content": "cancel"}));
    let mut stream = harness.driver.drive(context(&harness));

    match next_outcome(&mut stream).await {
        LoopOutcome::Stopped { reason } => {
            assert_eq!(reason, kian_core::seams::TERMINAL_CANCEL_STOP_REASON);
        }
        other => panic!("cancel must be terminal, not {other:?}"),
    }
    let events = harness.world.run_events();
    assert_eq!(run_verdict_count(&harness), 1);
    let verdict = status::run_verdict(&events).expect("a cancelled run verdict");
    assert_eq!(
        verdict.outcome,
        kian_superagent::job::outcome::RunOutcome::Cancelled
    );
    assert_eq!(verdict.payload["job"]["reason"], "cancelled");
    assert_eq!(verdict.payload["job"]["steps"].as_array().unwrap().len(), 2);
    assert!(
        verdict.payload["job"]["steps"]
            .as_array()
            .unwrap()
            .iter()
            .all(|step| step["outcome"] == "skipped")
    );
    assert_eq!(dispatch_count(&harness), 0);
    assert_eq!(admit_count(&harness), 0);
    assert!(alert_count(&harness) == 0);

    harness
        .world
        .queue_input(json!({"role": "user", "content": "cancel"}));
    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::Stopped { .. }
    ));
    assert_eq!(
        run_verdict_count(&harness),
        1,
        "duplicate cancel is a no-op"
    );
}

#[tokio::test]
async fn cancel_detects_the_engine_wrapped_message_shape() {
    // The engine promotes an arbitrary input payload as the *content* of a
    // user message, so a real cancel row reaches the conductor as
    // {"role": "user", "content": {"role": "user", "content": "cancel"}}.
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    harness.world.queue_input(json!({
        "role": "user",
        "content": {"role": "user", "content": "cancel"},
    }));
    let mut stream = harness.driver.drive(context(&harness));
    match next_outcome(&mut stream).await {
        LoopOutcome::Stopped { reason } => {
            assert_eq!(reason, kian_core::seams::TERMINAL_CANCEL_STOP_REASON);
        }
        other => panic!("cancel must be terminal, not {other:?}"),
    }
    let verdict = status::run_verdict(&harness.world.run_events()).expect("a cancelled verdict");
    assert_eq!(
        verdict.outcome,
        kian_superagent::job::outcome::RunOutcome::Cancelled
    );
    assert_eq!(dispatch_count(&harness), 0);
}

#[tokio::test]
async fn cancel_wins_over_a_completed_child_that_was_not_yet_observed() {
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Completed));
    harness
        .world
        .queue_input(json!({"role": "user", "content": "cancel"}));

    match next_outcome(&mut stream).await {
        LoopOutcome::Stopped { reason } => {
            assert_eq!(reason, kian_core::seams::TERMINAL_CANCEL_STOP_REASON);
        }
        other => panic!("cancel must win the race, not {other:?}"),
    }
    let events = harness.world.run_events();
    let step = verdict(&events, "step:fetch").expect("the abandoned attempt verdict");
    assert_eq!(step.bytes["job"]["outcome"], "interrupted");
    assert_eq!(step.bytes["checks"][0]["name"], "cancelled");
    let run = status::run_verdict(&events).expect("run verdict");
    assert_eq!(
        run.outcome,
        kian_superagent::job::outcome::RunOutcome::Cancelled
    );
    assert_eq!(harness.world.sends.lock().expect("sends").len(), 0);
    assert_eq!(
        dispatch_count(&harness),
        1,
        "cancel dispatches no second step"
    );
    let cancels = harness.world.cancels.lock().expect("cancels");
    assert_eq!(cancels.len(), 1);
    assert!(cancels[0].1, "the step verdict precedes the child intent");
}

#[tokio::test]
async fn cancel_settles_a_write_effect_then_its_intent_then_one_run_verdict() {
    let harness = harness_for(
        deadline_agent_plan("write"),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    let input_ts = harness.world.now_ms();
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let child = dispatched_child(&harness);
    harness.world.children.lock().expect("children").insert(
        child,
        vec![
            event(
                child,
                1,
                EventKind::InputAdmitted,
                json!({"role": "user", "content": "running"}),
                input_ts,
            ),
            event(
                child,
                2,
                EventKind::ToolCall,
                json!({"call_id": "c1", "tool": "write", "args": {}}),
                input_ts + 1,
            ),
        ],
    );
    harness
        .world
        .queue_input(json!({"role": "user", "content": "cancel"}));
    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::Stopped { .. }
    ));

    let events = harness.world.run_events();
    let step = verdict(&events, "step:fetch").expect("cut-off step verdict");
    assert_eq!(step.bytes["job"]["outcome"], "needs_operator");
    assert_eq!(step.bytes["checks"][0]["name"], "cancelled");
    assert!(
        step.bytes["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|check| check["name"] == "effect_gate" && check["passed"] == false)
    );
    let run = status::run_verdict(&events).expect("one run verdict");
    assert_eq!(
        run.outcome,
        kian_superagent::job::outcome::RunOutcome::Cancelled
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == EventKind::EvidenceVerdict)
            .filter(|event| event.bytes["gate"] == "run")
            .count(),
        1
    );
    let cancels = harness.world.cancels.lock().expect("cancels");
    assert_eq!(cancels.len(), 1);
    assert!(cancels[0].1);
    assert_eq!(alert_count(&harness), 0);
}

#[tokio::test]
async fn cancel_closes_an_operator_hold_as_cancelled_without_rewriting_the_step() {
    let harness = harness_for(
        deliver_only_plan(true),
        Vec::new(),
        Some(ChannelError::Timeout),
    );
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::SoftFailed { .. }
    ));
    push_event(
        &harness,
        EventKind::SessionEnded {
            reason: EndReason::Failed,
        },
        json!({}),
    );
    drop(stream);

    harness
        .world
        .queue_input(json!({"role": "user", "content": "cancel"}));
    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::Stopped { .. }
    ));
    let events = harness.world.run_events();
    let step = verdict(&events, "step:notify").expect("held step verdict");
    assert_eq!(step.bytes["job"]["outcome"], "needs_operator");
    let run = status::run_verdict(&events).expect("cancelled run verdict");
    assert_eq!(
        run.outcome,
        kian_superagent::job::outcome::RunOutcome::Cancelled
    );
    assert_eq!(run.payload["job"]["reason"], "cancelled");
    assert_eq!(alert_count(&harness), 0);
}

#[tokio::test]
async fn an_accepted_assumption_derives_exactly_one_continuation_attempt() {
    let harness = harness_for(
        effect_hold_plan(),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    enter_effect_hold(&harness).await;
    push_assumption(&harness, 1);

    let outcome = fresh_tick(&harness).await;
    assert!(matches!(outcome, LoopOutcome::TurnDone));
    let dispatches = status::dispatches(&harness.world.run_events());
    assert_eq!(dispatches.len(), 2);
    assert_eq!(dispatches[0].attempt, 1);
    assert_eq!(dispatches[1].attempt, 2);
    assert_eq!(admit_count(&harness), 2);

    push_assumption(&harness, 1);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(
        status::dispatches(&harness.world.run_events()).len(),
        2,
        "a duplicate committed assumption cannot derive a third attempt"
    );

    let second = status::dispatches(&harness.world.run_events())
        .into_iter()
        .find(|record| record.attempt == 2)
        .expect("the continuation dispatch");
    harness.world.children.lock().expect("children").insert(
        second.child,
        child_stream(second.child, EndReason::Completed),
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::Stopped { .. }
    ));
    let verdict = status::run_verdict(&harness.world.run_events()).expect("run verdict");
    assert_eq!(
        verdict.outcome,
        kian_superagent::job::outcome::RunOutcome::Succeeded
    );
}

#[tokio::test]
async fn a_needs_operator_continuation_is_final_effect_unknown() {
    let harness = harness_for(
        effect_hold_plan(),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    enter_effect_hold(&harness).await;
    push_assumption(&harness, 1);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let second = status::dispatches(&harness.world.run_events())
        .into_iter()
        .find(|record| record.attempt == 2)
        .expect("the continuation dispatch");
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(second.child, interrupted_write_child(second.child));

    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    let events = harness.world.run_events();
    let run = status::run_verdict(&events).expect("the final run verdict");
    assert_eq!(
        run.outcome,
        kian_superagent::job::outcome::RunOutcome::Failed
    );
    assert_eq!(run.payload["job"]["reason"], "effect_unknown");
    assert_eq!(run.payload["job"]["failed_step"], "publish");
    assert_eq!(
        status::verdicts(&events)
            .into_iter()
            .filter(|verdict| verdict.step == "publish")
            .count(),
        2,
        "the original verdict and continuation verdict both remain"
    );
}

#[tokio::test]
async fn a_cancel_after_acceptance_closes_the_run_cancelled() {
    let harness = harness_for(
        effect_hold_plan(),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    enter_effect_hold(&harness).await;
    push_assumption(&harness, 1);
    harness
        .world
        .queue_input(json!({"role": "user", "content": "cancel"}));

    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::Stopped { .. }
    ));
    let events = harness.world.run_events();
    let run = status::run_verdict(&events).expect("cancelled run verdict");
    assert_eq!(
        run.outcome,
        kian_superagent::job::outcome::RunOutcome::Cancelled
    );
    assert_eq!(
        status::dispatches(&events).len(),
        1,
        "cancel won before the authorized continuation dispatched"
    );
}

#[tokio::test]
async fn a_cancel_interrupts_an_authorized_continuation_and_closes_cancelled() {
    let harness = harness_for(
        effect_hold_plan(),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    enter_effect_hold(&harness).await;
    push_assumption(&harness, 1);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let second = status::dispatches(&harness.world.run_events())
        .into_iter()
        .find(|record| record.attempt == 2)
        .expect("the continuation dispatch");
    harness.world.children.lock().expect("children").insert(
        second.child,
        vec![event(
            second.child,
            1,
            EventKind::InputAdmitted,
            json!({"role": "user", "content": "writing"}),
            harness.world.now_ms(),
        )],
    );
    harness
        .world
        .queue_input(json!({"role": "user", "content": "cancel"}));

    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::Stopped { .. }
    ));
    let events = harness.world.run_events();
    let run = status::run_verdict(&events).expect("cancelled run verdict");
    assert_eq!(
        run.outcome,
        kian_superagent::job::outcome::RunOutcome::Cancelled
    );
    assert_eq!(
        status::verdicts(&events)
            .into_iter()
            .filter(|verdict| verdict.step == "publish")
            .count(),
        2,
        "the continuation is settled before the cancelled run verdict"
    );
}

#[tokio::test]
async fn a_deadline_during_the_hold_leaves_no_run_verdict() {
    let harness = harness_for(
        effect_hold_plan(),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    enter_effect_hold(&harness).await;
    let input_ts = harness.world.run_events()[0].ts;
    *harness.world.clock.lock().expect("clock") = input_ts + 60_001;

    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert!(status::run_verdict(&harness.world.run_events()).is_none());
    assert_eq!(status::dispatches(&harness.world.run_events()).len(), 1);
}

fn verdict<'a>(events: &'a [Event], gate: &str) -> Option<&'a Event> {
    events.iter().find(|event| {
        event.kind == EventKind::EvidenceVerdict
            && event.bytes.get("gate").and_then(Value::as_str) == Some(gate)
    })
}

#[tokio::test]
async fn a_terminal_end_without_a_verdict_is_failed_not_completed() {
    let harness = harness(Vec::new(), None);
    push_event(
        &harness,
        EventKind::SessionEnded {
            reason: EndReason::Completed,
        },
        json!({}),
    );
    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    assert_eq!(
        status::ended(&harness.world.run_events()),
        Some(kian_superagent::job::outcome::RunOutcome::Failed)
    );
}

#[tokio::test]
async fn a_second_job_marked_input_is_invalid_and_marks_every_step_skipped() {
    let harness = harness(Vec::new(), None);
    let plan = digest_plan();
    push_event(
        &harness,
        EventKind::InputAdmitted,
        json!({
            "role": "user",
            "content": "steer",
            "job": status::marker_payload(JOB, SLOT, "manual", &plan),
        }),
    );
    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    let events = harness.world.run_events();
    let run = status::run_verdict(&events).expect("the invalid-input verdict");
    assert_eq!(run.payload["job"]["reason"], "invalid_job_input");
    assert_eq!(
        run.payload["job"]["steps"],
        json!([
            {"step": "fetch", "outcome": "skipped"},
            {"step": "notify", "outcome": "skipped"}
        ])
    );
    assert_eq!(dispatch_count(&harness), 0);
}

#[tokio::test]
async fn a_marker_not_on_the_first_input_is_invalid() {
    let harness = harness(Vec::new(), None);
    harness.world.run.lock().expect("the run log").clear();
    let now = harness.world.now_ms();
    harness.world.run.lock().expect("the run log").extend([
        event(
            harness.run,
            1,
            EventKind::InputAdmitted,
            json!({"role": "user", "content": "plain first"}),
            now,
        ),
        event(
            harness.run,
            2,
            EventKind::InputAdmitted,
            json!({
                "role": "user",
                "content": "late marker",
                "job": status::marker_payload(JOB, SLOT, "manual", &digest_plan()),
            }),
            now + 1,
        ),
    ]);

    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    let run = status::run_verdict(&harness.world.run_events()).expect("run verdict");
    assert_eq!(run.payload["job"]["reason"], "invalid_job_input");
    assert_eq!(run.payload["job"]["steps"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn optional_failure_keeps_a_run_successful() {
    let harness = harness_for(
        optional_agent_plan(false),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Failed));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    match next_outcome(&mut stream).await {
        LoopOutcome::Stopped { reason } => assert_eq!(reason, JOB_FINISHED_STOP_REASON),
        other => panic!("optional failure must not fail the run: {other:?}"),
    }
    let verdict = status::run_verdict(&harness.world.run_events()).expect("run verdict");
    assert_eq!(
        verdict.outcome,
        kian_superagent::job::outcome::RunOutcome::Succeeded
    );
}

#[tokio::test]
async fn optional_unverified_makes_the_run_unverified() {
    let harness = harness_for(
        optional_agent_plan(true),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Completed));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::Stopped { .. }
    ));
    let verdict = status::run_verdict(&harness.world.run_events()).expect("run verdict");
    assert_eq!(
        verdict.outcome,
        kian_superagent::job::outcome::RunOutcome::Unverified
    );
    assert_eq!(alert_count(&harness), 0, "unverified runs never alert");
}

#[tokio::test]
async fn optional_needs_operator_still_enters_the_operator_hold() {
    let harness = harness_for(
        deliver_only_plan(true),
        Vec::new(),
        Some(ChannelError::Timeout),
    );
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::SoftFailed { .. }
    ));
    assert!(status::run_verdict(&harness.world.run_events()).is_none());
    assert_eq!(alert_count(&harness), 0);
    push_event(
        &harness,
        EventKind::SessionEnded {
            reason: EndReason::Failed,
        },
        json!({}),
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
}

#[tokio::test]
async fn a_retry_can_reuse_the_only_worker_after_its_child_releases() {
    let harness = harness_for(
        retrying_agent_plan(10_000, 100),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Failed));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let settled = status::verdicts(&harness.world.run_events())[0].at_ms;
    *harness.world.clock.lock().expect("clock") = settled + 2_000;
    let mut released = child_stream(child, EndReason::Failed);
    released.push(event(
        child,
        6,
        EventKind::SessionEnded {
            reason: EndReason::Cancelled,
        },
        json!({}),
        settled + 1,
    ));
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, released);

    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let dispatches = status::dispatches(&harness.world.run_events());
    assert_eq!(dispatches.len(), 2, "{dispatches:#?}");
    assert_eq!(dispatches[1].worker, dispatches[0].worker);
}

#[tokio::test]
async fn all_busy_defers_without_a_write_then_settles_no_candidate() {
    let harness = harness_for(
        retrying_agent_plan(10, 50),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(&harness);
    let started = harness.world.now_ms();
    harness.world.children.lock().expect("children").insert(
        child,
        vec![
            event(child, 1, EventKind::SessionCreated, json!({}), started),
            event(
                child,
                2,
                EventKind::InputAdmitted,
                json!({"role": "user", "content": "live"}),
                started,
            ),
            event(
                child,
                3,
                EventKind::ToolCall,
                json!({"call_id": "c1", "tool": "read", "args": {}}),
                started + 1,
            ),
        ],
    );
    *harness.world.clock.lock().expect("clock") = started + 10;
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let timeout = status::verdicts(&harness.world.run_events())[0].at_ms;
    assert_eq!(
        status::verdicts(&harness.world.run_events())[0].outcome,
        Some(AttemptOutcome::TimedOut)
    );

    *harness.world.clock.lock().expect("clock") = timeout + 2_025;
    let before = harness.world.run_events().len();
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert_eq!(
        harness.world.run_events().len(),
        before,
        "a deferred placement writes nothing"
    );

    *harness.world.clock.lock().expect("clock") = timeout + 2_075;
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let verdicts = status::verdicts(&harness.world.run_events());
    assert_eq!(verdicts.len(), 2);
    assert_eq!(verdicts[1].outcome, Some(AttemptOutcome::Failed));
    let event = harness
        .world
        .run_events()
        .into_iter()
        .rfind(|event| {
            event.kind == EventKind::EvidenceVerdict
                && event.bytes.get("gate").and_then(Value::as_str) == Some("step:fetch")
        })
        .expect("the no-candidate verdict");
    assert_eq!(event.bytes["checks"][0]["name"], "no_candidate");
    assert!(
        event.bytes["checks"][0]["detail"]
            .as_str()
            .is_some_and(|detail| detail.contains("all_busy"))
    );
    assert_eq!(dispatch_count(&harness), 1);
}

#[tokio::test]
async fn all_offline_defers_without_a_write_then_settles_no_candidate() {
    let plan: JobPlan = serde_json::from_value(json!({
        "id": JOB,
        "limits": {"deadline_ms": 20_000, "defer_budget_ms": 50},
        "steps": [{
            "id": "fetch",
            "prompt": "fetch",
            "timeout_ms": 1_000,
            "verify": [{"check": "final_message_present"}]
        }]
    }))
    .expect("a valid offline-wait plan");
    let harness = harness_for(plan, vec![offline(WORKER, &["net.unrestricted"])], None);
    let admitted = harness.world.run_events().len();
    let mut stream = harness.driver.drive(context(&harness));

    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert_eq!(
        harness.world.run_events().len(),
        admitted,
        "a deferred offline placement writes nothing"
    );
    assert_eq!(dispatch_count(&harness), 0);

    let due = harness.world.now_ms() + 51;
    *harness.world.clock.lock().expect("clock") = due;
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let verdicts = status::verdicts(&harness.world.run_events());
    assert_eq!(verdicts.len(), 1);
    assert_eq!(verdicts[0].outcome, Some(AttemptOutcome::Failed));
    let event = harness
        .world
        .run_events()
        .into_iter()
        .find(|event| event.kind == EventKind::EvidenceVerdict)
        .expect("the no-candidate verdict");
    assert_eq!(event.bytes["checks"][0]["name"], "no_candidate");
    assert!(
        event.bytes["checks"][0]["detail"]
            .as_str()
            .is_some_and(|detail| detail.starts_with("all_offline:"))
    );
    assert_eq!(dispatch_count(&harness), 0);
}

#[tokio::test]
async fn the_deadline_starts_at_the_first_job_input_not_session_creation() {
    let harness = harness_for(
        deadline_agent_plan("read"),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    let now = harness.world.now_ms();
    {
        let mut events = harness.world.run.lock().expect("run log");
        let input = events.pop().expect("the admitted run");
        events.push(event(
            harness.run,
            1,
            EventKind::SessionCreated,
            json!({}),
            now - 10_000,
        ));
        let mut input = input;
        input.seq = 2;
        input.ts = now;
        events.push(input);
    }
    *harness.world.clock.lock().expect("clock") = now + 999;
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let child = dispatched_child(&harness);
    assert_eq!(dispatch_count(&harness), 1);
    harness.world.children.lock().expect("children").insert(
        child,
        vec![event(
            child,
            1,
            EventKind::InputAdmitted,
            json!({"role": "user", "content": "live"}),
            now + 999,
        )],
    );
    *harness.world.clock.lock().expect("clock") = now + 1_000;
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(
        status::verdicts(&harness.world.run_events())[0].outcome,
        Some(AttemptOutcome::TimedOut)
    );
    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    let run = status::run_verdict(&harness.world.run_events()).expect("run verdict");
    assert_eq!(run.payload["job"]["reason"], "deadline_exceeded");
}

#[tokio::test]
async fn a_deadline_with_a_possible_write_effect_enters_the_operator_hold() {
    let harness = harness_for(
        deadline_agent_plan("write"),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    let input_ts = harness.world.now_ms();
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let child = dispatched_child(&harness);
    harness.world.children.lock().expect("children").insert(
        child,
        vec![
            event(
                child,
                1,
                EventKind::InputAdmitted,
                json!({"role": "user", "content": "live"}),
                input_ts,
            ),
            event(
                child,
                2,
                EventKind::ToolCall,
                json!({"call_id": "c1", "tool": "write", "args": {}}),
                input_ts + 1,
            ),
        ],
    );
    *harness.world.clock.lock().expect("clock") = input_ts + 1_000;
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(
        status::verdicts(&harness.world.run_events())[0].outcome,
        Some(AttemptOutcome::NeedsOperator)
    );
    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    let events = harness.world.run_events();
    assert!(status::run_verdict(&events).is_none());
    let step = status::verdicts(&events)
        .into_iter()
        .find(|verdict| verdict.step == "fetch")
        .expect("the held timeout verdict");
    assert_eq!(step.outcome, Some(AttemptOutcome::NeedsOperator));
    push_event(
        &harness,
        EventKind::SessionEnded {
            reason: EndReason::Failed,
        },
        json!({}),
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
}

#[derive(Clone, Copy)]
enum TimeoutChildFacts {
    Running,
    ToolCall,
    Receipt,
}

async fn assert_timeout_cutoff(
    effect: &str,
    child_facts: Option<TimeoutChildFacts>,
    expected: AttemptOutcome,
) {
    let harness = harness_for(
        deadline_agent_plan(effect),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    let input_ts = harness.world.now_ms();
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let child = dispatched_child(&harness);
    if let Some(facts) = child_facts {
        let mut events = vec![event(
            child,
            1,
            EventKind::InputAdmitted,
            json!({"role": "user", "content": "running"}),
            input_ts,
        )];
        match facts {
            TimeoutChildFacts::Running => {}
            TimeoutChildFacts::ToolCall => events.push(event(
                child,
                2,
                EventKind::ToolCall,
                json!({"call_id": "c1", "tool": "write", "args": {}}),
                input_ts + 1,
            )),
            TimeoutChildFacts::Receipt => events.push(event(
                child,
                2,
                EventKind::ChannelDelivered,
                json!({
                    "call_id": "job:deliver:fetch:1",
                    "channel": "mock-im",
                    "target": {"handle": "owner"},
                    "parts_sent": 1,
                    "parts_total": 1
                }),
                input_ts + 1,
            )),
        }
        harness
            .world
            .children
            .lock()
            .expect("children")
            .insert(child, events);
    }
    *harness.world.clock.lock().expect("clock") = input_ts + 1_000;
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));

    let events = harness.world.run_events();
    let verdict = status::verdicts(&events)
        .into_iter()
        .find(|verdict| verdict.step == "fetch")
        .expect("the cutoff verdict");
    assert_eq!(verdict.outcome, Some(expected));
    let payload = events
        .iter()
        .rev()
        .find(|event| {
            event.kind == EventKind::EvidenceVerdict
                && event.bytes["gate"].as_str() == Some("step:fetch")
        })
        .expect("the timeout verdict payload");
    assert!(
        payload.bytes["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|check| check["name"] == "timeout")
    );
    assert!(
        payload.bytes["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|check| check["name"] == "effect_gate")
    );
    let cancels = harness.world.cancels.lock().expect("cancels");
    assert_eq!(cancels.len(), 1);
    assert!(
        cancels[0].1,
        "the attempt verdict must commit before the child-cancel intent"
    );
}

#[tokio::test]
async fn timeout_classification_uses_terminal_child_facts_and_the_effect_gate() {
    assert_timeout_cutoff(
        "read",
        Some(TimeoutChildFacts::Running),
        AttemptOutcome::TimedOut,
    )
    .await;
    assert_timeout_cutoff(
        "write",
        Some(TimeoutChildFacts::ToolCall),
        AttemptOutcome::NeedsOperator,
    )
    .await;
    assert_timeout_cutoff(
        "write",
        Some(TimeoutChildFacts::Receipt),
        AttemptOutcome::NeedsOperator,
    )
    .await;
    assert_timeout_cutoff(
        "write",
        Some(TimeoutChildFacts::Running),
        AttemptOutcome::TimedOut,
    )
    .await;
    assert_timeout_cutoff("write", None, AttemptOutcome::NeedsOperator).await;
}

#[tokio::test]
async fn a_committed_child_end_wins_over_the_timeout_cutoff() {
    let harness = harness_for(
        deadline_agent_plan("write"),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, EndReason::Completed));
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(
        status::verdicts(&harness.world.run_events())[0].outcome,
        Some(AttemptOutcome::Succeeded)
    );
    assert!(
        harness.world.cancels.lock().expect("cancels").is_empty(),
        "an already terminal child needs no cancellation obligation"
    );
}

#[tokio::test]
async fn ambiguous_child_cancel_parks_and_retries_the_same_intent() {
    let harness = harness_for(
        deadline_agent_plan("read"),
        vec![online(WORKER, &["net.unrestricted"])],
        None,
    );
    let input_ts = harness.world.now_ms();
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let child = dispatched_child(&harness);
    harness.world.children.lock().expect("children").insert(
        child,
        vec![event(
            child,
            1,
            EventKind::InputAdmitted,
            json!({"role": "user", "content": "running"}),
            input_ts,
        )],
    );
    *harness
        .world
        .cancel_failures
        .lock()
        .expect("cancel failures") = 1;
    *harness.world.clock.lock().expect("clock") = input_ts + 1_000;
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert!(
        status::run_verdict(&harness.world.run_events()).is_none(),
        "an ambiguous admission cannot settle the run"
    );
    let first = harness.world.cancels.lock().expect("cancels").clone();
    assert_eq!(first.len(), 1);
    let first_key = kian_core::control::InterruptIntent::job_child_cancel_idempotency_key(
        &first[0].0.run,
        &first[0].0.step,
        first[0].0.attempt,
        first[0].0.target_epoch,
    );

    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    let cancels = harness.world.cancels.lock().expect("cancels").clone();
    assert_eq!(cancels.len(), 2);
    let second_key = kian_core::control::InterruptIntent::job_child_cancel_idempotency_key(
        &cancels[1].0.run,
        &cancels[1].0.step,
        cancels[1].0.attempt,
        cancels[1].0.target_epoch,
    );
    assert_eq!(first_key, second_key);
    assert!(status::run_verdict(&harness.world.run_events()).is_some());
}

#[tokio::test]
async fn child_cancel_port_converges_on_already_terminal_no_child_and_dedupe() {
    let world = World::new();
    let port = FakeCancelPort(Arc::clone(&world));
    let child = SessionId::new();
    let request = ChildCancelRequest {
        run: format!("{JOB}@{SLOT}"),
        step: "fetch".to_string(),
        attempt: 1,
        child,
        target_epoch: Some(1),
        requested_by: "job".to_string(),
        requested_at_ms: 10,
        reason: "timeout".to_string(),
    };

    assert_eq!(
        port.cancel(request.clone()).await,
        Ok(ChildCancelOutcome::SatisfiedNoChild)
    );
    world.children.lock().expect("children").insert(
        child,
        vec![
            event(
                child,
                1,
                EventKind::InputAdmitted,
                json!({"role": "user", "content": "running"}),
                1,
            ),
            event(
                child,
                2,
                EventKind::SessionEnded {
                    reason: EndReason::Completed,
                },
                json!({}),
                2,
            ),
        ],
    );
    assert_eq!(
        port.cancel(request.clone()).await,
        Ok(ChildCancelOutcome::AlreadyTerminal)
    );

    world.children.lock().expect("children").insert(
        child,
        vec![event(
            child,
            1,
            EventKind::InputAdmitted,
            json!({"role": "user", "content": "running"}),
            1,
        )],
    );
    assert_eq!(
        port.cancel(request.clone()).await,
        Ok(ChildCancelOutcome::Accepted)
    );
    assert_eq!(
        port.cancel(request).await,
        Ok(ChildCancelOutcome::Deduplicated)
    );
}

#[tokio::test]
async fn a_typed_spawn_binding_refusal_is_recorded_as_binding_conflict() {
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    harness.deps.spawner.install_binding_admission(
        Arc::new(BoundAfterPrecheck(std::sync::atomic::AtomicUsize::new(0))),
        BTreeMap::new(),
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let events = harness.world.run_events();
    let step = verdict(&events, "step:fetch").expect("a refused dispatch verdict");
    assert_eq!(step.bytes["checks"][0]["name"], "binding_conflict");
    assert_eq!(step.bytes["job"]["outcome"], "failed");
}

#[tokio::test]
async fn a_bound_worker_defers_before_committing_a_dispatch() {
    let plan: JobPlan = serde_json::from_value(json!({
        "id": JOB,
        "limits": {"deadline_ms": 20_000, "defer_budget_ms": 50},
        "steps": [{
            "id": "fetch",
            "prompt": "fetch",
            "timeout_ms": 1_000,
            "verify": [{"check": "final_message_present"}]
        }]
    }))
    .expect("a valid deferral plan");
    let harness = harness_for(plan, vec![online(WORKER, &["net.unrestricted"])], None);
    harness
        .deps
        .spawner
        .install_binding_admission(Arc::new(AlwaysBound), BTreeMap::new());
    let admitted = harness.world.run_events().len();
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(
        harness.world.run_events().len(),
        admitted,
        "a bound worker is not committed and not settled by the conductor"
    );
    assert!(verdict(&harness.world.run_events(), "step:fetch").is_none());

    *harness.world.clock.lock().expect("clock") = harness.world.now_ms() + 51;
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let events = harness.world.run_events();
    let step = verdict(&events, "step:fetch").expect("the no-candidate verdict");
    assert_eq!(step.bytes["checks"][0]["name"], "no_candidate");
    assert!(
        step.bytes["checks"][0]["detail"]
            .as_str()
            .is_some_and(|detail| detail.starts_with("all_busy:"))
    );
}

#[tokio::test]
async fn a_changed_dispatch_identity_fails_with_child_identity_conflict() {
    let harness = harness(vec![online(WORKER, &["net.unrestricted"])], None);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    {
        let mut events = harness.world.run.lock().expect("run log");
        let started = events
            .iter_mut()
            .find(|event| event.kind == EventKind::ThreadStarted)
            .expect("dispatch record");
        started.bytes["task"] = json!({"role": "user", "content": "different task"});
    }
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let events = harness.world.run_events();
    let step = verdict(&events, "step:fetch").expect("identity conflict verdict");
    assert_eq!(step.bytes["checks"][0]["name"], "child_identity_conflict");
    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    let run = status::run_verdict(&harness.world.run_events()).expect("run verdict");
    assert_eq!(run.payload["job"]["reason"], "child_identity_conflict");
}

#[tokio::test]
async fn a_receipt_without_its_result_is_repaired_without_resending() {
    let harness = harness_for(deliver_only_plan(false), Vec::new(), None);
    let call_id = "job:deliver:notify:1";
    push_event(
        &harness,
        EventKind::ToolCall,
        json!({
            "tool": "reply",
            "call_id": call_id,
            "args": {
                "channel": "mock-im",
                "target": {"handle": "owner"},
                "content": {"text": "hello"}
            }
        }),
    );
    push_event(
        &harness,
        EventKind::ChannelDelivered,
        json!({
            "call_id": call_id,
            "attempt": 1,
            "channel": "mock-im",
            "target": {"handle": "owner"},
            "policy": "job",
            "parts_sent": 1,
            "parts_total": 1,
            "truncated": false,
            "detail": {"message_id": "already-sent"}
        }),
    );
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert!(
        harness.world.sends.lock().expect("sends").is_empty(),
        "a receipt is a commit point; it is never resent"
    );
    let events = harness.world.run_events();
    assert!(events.iter().any(|event| {
        event.kind == EventKind::ToolResult
            && event.bytes.get("call_id").and_then(Value::as_str) == Some(call_id)
            && event.bytes.get("ok").and_then(Value::as_bool) == Some(true)
    }));
    assert_eq!(
        status::verdicts(&events)[0].outcome,
        Some(AttemptOutcome::Succeeded)
    );
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::Stopped { .. }
    ));
}

#[tokio::test]
async fn delivery_receipts_must_correlate_with_the_attempt_and_be_complete() {
    let call_id = "job:deliver:notify:1";
    let cases = [
        (
            "wrong call id",
            json!({
                "call_id": "job:deliver:notify:2",
                "attempt": 1,
                "channel": "mock-im",
                "target": {"handle": "owner"},
                "parts_sent": 1,
                "parts_total": 1
            }),
        ),
        (
            "wrong attempt",
            json!({
                "call_id": call_id,
                "attempt": 2,
                "channel": "mock-im",
                "target": {"handle": "owner"},
                "parts_sent": 1,
                "parts_total": 1
            }),
        ),
        (
            "wrong target",
            json!({
                "call_id": call_id,
                "attempt": 1,
                "channel": "mock-im",
                "target": {"handle": "someone-else"},
                "parts_sent": 1,
                "parts_total": 1
            }),
        ),
        (
            "partial receipt",
            json!({
                "call_id": call_id,
                "attempt": 1,
                "channel": "mock-im",
                "target": {"handle": "owner"},
                "parts_sent": 1,
                "parts_total": 2
            }),
        ),
    ];

    for (label, receipt) in cases {
        let harness = harness_for(deliver_only_plan(false), Vec::new(), None);
        push_event(
            &harness,
            EventKind::ToolCall,
            json!({
                "tool": "reply",
                "call_id": call_id,
                "args": {
                    "channel": "mock-im",
                    "target": {"handle": "owner"},
                    "content": {"text": "hello"}
                }
            }),
        );
        push_event(&harness, EventKind::ChannelDelivered, receipt);
        assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
        let verdicts = status::verdicts(&harness.world.run_events());
        assert_eq!(verdicts.len(), 1, "{label}");
        assert!(!verdicts[0].passed, "{label}");
        assert!(
            harness.world.sends.lock().expect("sends").is_empty(),
            "{label}: a non-correlated receipt never triggers a send"
        );
        assert!(
            matches!(fresh_tick(&harness).await, LoopOutcome::SoftFailed { .. }),
            "{label}"
        );
    }
}

#[tokio::test]
async fn an_ok_result_without_a_receipt_is_not_delivery_evidence() {
    let harness = harness_for(deliver_only_plan(false), Vec::new(), None);
    let call_id = "job:deliver:notify:1";
    push_event(
        &harness,
        EventKind::ToolResult,
        json!({
            "call_id": call_id,
            "ok": true,
            "result": {"message_id": "unproven"}
        }),
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(
        status::verdicts(&harness.world.run_events())[0].outcome,
        Some(AttemptOutcome::NeedsOperator)
    );
    assert!(harness.world.sends.lock().expect("sends").is_empty());
}

#[tokio::test]
async fn a_failed_result_after_a_receipt_invalidates_the_delivery() {
    let harness = harness_for(deliver_only_plan(false), Vec::new(), None);
    let call_id = "job:deliver:notify:1";
    push_event(
        &harness,
        EventKind::ToolCall,
        json!({
            "tool": "reply",
            "call_id": call_id,
            "args": {
                "channel": "mock-im",
                "target": {"handle": "owner"},
                "content": {"text": "hello"}
            }
        }),
    );
    push_event(
        &harness,
        EventKind::ChannelDelivered,
        json!({
            "call_id": call_id,
            "attempt": 1,
            "channel": "mock-im",
            "target": {"handle": "owner"},
            "parts_sent": 1,
            "parts_total": 1
        }),
    );
    push_event(
        &harness,
        EventKind::ToolResult,
        json!({
            "call_id": call_id,
            "ok": false,
            "disposition": "delivery_failed"
        }),
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(
        status::verdicts(&harness.world.run_events())[0].outcome,
        Some(AttemptOutcome::Failed)
    );
    assert!(harness.world.sends.lock().expect("sends").is_empty());
}

#[tokio::test]
async fn a_receipt_append_failure_never_writes_ok_or_succeeds() {
    let harness = harness_for(deliver_only_plan(false), Vec::new(), None);
    let call_id = "job:deliver:notify:1";
    harness
        .world
        .fail_next_emit(format!("{:?}:{call_id}", EventKind::ChannelDelivered));
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let events = harness.world.run_events();
    assert!(!events.iter().any(|event| {
        event.kind == EventKind::ChannelDelivered
            || event.kind == EventKind::EvidenceVerdict
            || event.kind == EventKind::ToolResult
                && event.bytes.get("ok").and_then(Value::as_bool) == Some(true)
    }));
    assert_eq!(harness.world.sends.lock().expect("sends").len(), 1);

    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let events = harness.world.run_events();
    let step = verdict(&events, "step:notify").expect("unknown-effect verdict");
    assert_eq!(step.bytes["job"]["outcome"], "needs_operator");
    assert_eq!(harness.world.sends.lock().expect("sends").len(), 1);
}

#[tokio::test]
async fn an_artifact_result_without_a_call_is_paired_then_failed() {
    let harness = harness_for(proposal_plan(), vec![online(WORKER, &["repo.kian"])], None);
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, proposal_child(child));
    let orphan = json!({
        "step": "patch",
        "name": "patch",
        "media": "text",
        "bytes": PATCH.len(),
        "sha256": plan::digest_text(PATCH),
        "ref": {"session": child.0.to_string(), "seq": 2},
        "producer": {"run": format!("{JOB}@{SLOT}"), "step": "patch", "attempt": 1}
    });
    push_event(
        &harness,
        EventKind::ToolResult,
        json!({
            "call_id": "job:artifact:patch:1",
            "ok": true,
            "result": {"artifact": orphan}
        }),
    );

    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let events = harness.world.run_events();
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event.kind == EventKind::ToolCall
                    && event.bytes.get("call_id").and_then(Value::as_str)
                        == Some("job:artifact:patch:1")
            })
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event.kind == EventKind::ToolResult
                    && event.bytes.get("call_id").and_then(Value::as_str)
                        == Some("job:artifact:patch:1")
            })
            .count(),
        1
    );
    assert_eq!(status::verdicts(&events).len(), 0);

    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let events = harness.world.run_events();
    let step = verdict(&events, "step:patch").expect("artifact verdict");
    assert_eq!(step.bytes["job"]["outcome"], "failed");
    assert!(
        step.bytes["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|check| { check["name"] == "artifact_unavailable" && check["passed"] == false })
    );
}

#[tokio::test]
async fn artifact_bytes_are_verified_and_a_corrupt_pair_is_recorded_once() {
    let harness = harness_for(proposal_plan(), vec![online(WORKER, &["repo.kian"])], None);
    let mut stream = harness.driver.drive(context(&harness));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let child = dispatched_child(&harness);
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, proposal_child(child));
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    {
        let mut events = harness.world.run.lock().expect("run log");
        let call = events
            .iter_mut()
            .find(|event| {
                event.kind == EventKind::ToolCall
                    && event.bytes.get("call_id").and_then(Value::as_str)
                        == Some("job:artifact:patch:1")
            })
            .expect("artifact call");
        call.bytes["args"]["artifact"]["sha256"] = Value::String(
            "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff".to_string(),
        );
    }

    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    assert_eq!(status::verdicts(&harness.world.run_events()).len(), 0);
    assert!(matches!(
        next_outcome(&mut stream).await,
        LoopOutcome::TurnDone
    ));
    let events = harness.world.run_events();
    let step = verdict(&events, "step:patch").expect("corrupt artifact verdict");
    assert_eq!(step.bytes["job"]["outcome"], "failed");
    assert!(
        step.bytes["checks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|check| {
                check["name"] == "artifact_digest_mismatch" && check["passed"] == false
            })
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| {
                event.kind == EventKind::ToolCall
                    && event.bytes.get("call_id").and_then(Value::as_str)
                        == Some("job:artifact:patch:1")
            })
            .count(),
        1
    );
}

#[test]
fn publish_ok_judges_the_receipt_not_the_intent() {
    let branch = "selfdev/abc";
    let good = json!({
        "ok": true,
        "result": {
            "branch": branch,
            "worktree": "/tmp/w",
            "commit": PUBLISH_COMMIT,
            "gate": {"command": "g", "exit_code": 0, "digest": "sha256:00", "output_tail": ""}
        }
    });
    assert!(check_publish_ok(&good, branch, true, false, false).passed);

    let short = json!({
        "ok": true,
        "result": {"branch": branch, "worktree": "/tmp/w", "commit": "0123",
                   "gate": {"exit_code": 0}}
    });
    assert!(!check_publish_ok(&short, branch, true, false, false).passed);

    let foreign = json!({
        "ok": true,
        "result": {"branch": "main", "worktree": "/tmp/w", "commit": PUBLISH_COMMIT,
                   "gate": {"exit_code": 0}}
    });
    assert!(!check_publish_ok(&foreign, branch, true, false, false).passed);

    let failed_gate = json!({
        "ok": true,
        "result": {"branch": branch, "worktree": "/tmp/w", "commit": PUBLISH_COMMIT,
                   "gate": {"exit_code": 1}}
    });
    assert!(!check_publish_ok(&failed_gate, branch, true, false, false).passed);
    assert!(
        check_publish_ok(&failed_gate, branch, false, false, false).passed,
        "a plan that runs no gate is judged without one"
    );

    let unpushed = check_publish_ok(&good, branch, true, true, false);
    assert!(!unpushed.passed);
    assert!(
        unpushed
            .detail
            .unwrap_or_default()
            .contains("carries no push"),
        "a plan that asks for a push is judged by its push"
    );
    let unopened = check_publish_ok(&good, branch, true, false, true);
    assert!(!unopened.passed);

    let pushed = json!({
        "ok": true,
        "result": {
            "branch": branch,
            "worktree": "/tmp/w",
            "commit": PUBLISH_COMMIT,
            "gate": {"exit_code": 0},
            "push": {"remote": "origin", "ref": format!("refs/heads/{branch}")},
            "pull_request": {"base": "main", "head": branch, "url": "https://example.test/pr/1"}
        }
    });
    assert!(check_publish_ok(&pushed, branch, true, true, true).passed);
    let foreign_ref = json!({
        "ok": true,
        "result": {
            "branch": branch,
            "worktree": "/tmp/w",
            "commit": PUBLISH_COMMIT,
            "gate": {"exit_code": 0},
            "push": {"remote": "origin", "ref": "refs/heads/main"}
        }
    });
    assert!(!check_publish_ok(&foreign_ref, branch, true, true, false).passed);
    let foreign_head = json!({
        "ok": true,
        "result": {
            "branch": branch,
            "worktree": "/tmp/w",
            "commit": PUBLISH_COMMIT,
            "gate": {"exit_code": 0},
            "push": {"remote": "origin", "ref": format!("refs/heads/{branch}")},
            "pull_request": {"base": "main", "head": "main"}
        }
    });
    assert!(!check_publish_ok(&foreign_head, branch, true, true, true).passed);

    let refused = json!({"ok": false, "error": "the patch does not apply: nope"});
    let outcome = check_publish_ok(&refused, branch, true, false, false);
    assert!(!outcome.passed);
    assert!(
        outcome
            .detail
            .unwrap_or_default()
            .contains("does not apply")
    );
}

fn parallel_read_plan(count: usize, max_parallel: u32) -> JobPlan {
    let steps: Vec<Value> = (0..count)
        .map(|index| {
            json!({
                "id": format!("read-{index}"),
                "prompt": format!("read {index}"),
                "verify": [{"check": "final_message_present"}]
            })
        })
        .collect();
    serde_json::from_value(json!({
        "id": JOB,
        "limits": {"max_parallel": max_parallel},
        "steps": steps,
    }))
    .expect("a parallel read plan")
}

fn retrying_read_plan(count: usize, max_parallel: u32) -> JobPlan {
    let steps: Vec<Value> = (0..count)
        .map(|index| {
            json!({
                "id": format!("read-{index}"),
                "prompt": format!("read {index}"),
                "retries": 1,
                "timeout_ms": 1_000,
                "verify": [{"check": "final_message_present"}]
            })
        })
        .collect();
    serde_json::from_value(json!({
        "id": JOB,
        "limits": {"max_parallel": max_parallel},
        "steps": steps,
    }))
    .expect("a retrying parallel read plan")
}

fn parallel_deadline_plan(count: usize) -> JobPlan {
    let steps: Vec<Value> = (0..count)
        .map(|index| {
            json!({
                "id": format!("read-{index}"),
                "prompt": format!("read {index}"),
                "verify": [{"check": "final_message_present"}]
            })
        })
        .collect();
    serde_json::from_value(json!({
        "id": JOB,
        "limits": {"max_parallel": 2, "deadline_ms": 60_000},
        "steps": steps,
    }))
    .expect("a parallel deadline plan")
}

fn mixed_parallel_plan(write_first: bool) -> JobPlan {
    let read = json!({
        "id": "read",
        "prompt": "read",
        "verify": [{"check": "final_message_present"}]
    });
    let write = json!({
        "id": "write",
        "prompt": "write",
        "effect": "write",
        "verify": [{"check": "final_message_present"}]
    });
    let steps = if write_first {
        vec![write, read]
    } else {
        vec![read, write]
    };
    serde_json::from_value(json!({
        "id": JOB,
        "limits": {"max_parallel": 2},
        "steps": steps,
    }))
    .expect("a mixed read/write plan")
}

fn dependent_parallel_plan() -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "limits": {"max_parallel": 3},
        "steps": [
            {
                "id": "read-0",
                "prompt": "read zero",
                "verify": [{"check": "final_message_present"}]
            },
            {
                "id": "read-1",
                "prompt": "read one",
                "depends_on": ["read-0"],
                "verify": [{"check": "final_message_present"}]
            },
            {
                "id": "read-2",
                "prompt": "read two",
                "verify": [{"check": "final_message_present"}]
            }
        ]
    }))
    .expect("a dependent parallel plan")
}

fn deliver_and_read_plan() -> JobPlan {
    serde_json::from_value(json!({
        "id": JOB,
        "limits": {"max_parallel": 2},
        "steps": [
            {
                "id": "send",
                "action": "deliver",
                "channel": "mock-im",
                "target": {"handle": "owner"},
                "content": {"text": "hello"},
                "verify": [{
                    "check": "delivery_receipt",
                    "channel": "mock-im",
                    "target": {"handle": "owner"}
                }]
            },
            {
                "id": "read",
                "prompt": "read",
                "verify": [{"check": "final_message_present"}]
            }
        ]
    }))
    .expect("a deliver/read plan")
}

fn put_child(harness: &Harness, child: SessionId, ended: EndReason) {
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, child_stream(child, ended));
}

fn put_live_child(harness: &Harness, child: SessionId) {
    let now = harness.world.now_ms();
    harness.world.children.lock().expect("children").insert(
        child,
        vec![event(
            child,
            1,
            EventKind::InputAdmitted,
            json!({"role": "user", "content": "work"}),
            now,
        )],
    );
}

fn put_failed_released_child(harness: &Harness, child: SessionId) {
    let mut events = child_stream(child, EndReason::Failed);
    events.push(event(
        child,
        6,
        EventKind::ThreadCompleted,
        json!({"status": "completed"}),
        harness.world.now_ms(),
    ));
    harness
        .world
        .children
        .lock()
        .expect("children")
        .insert(child, events);
}

fn advance_clock(harness: &Harness, delta_ms: u64) {
    let mut clock = harness.world.clock.lock().expect("clock");
    *clock = clock.saturating_add(delta_ms);
}

#[tokio::test]
async fn independent_reads_overlap_within_the_effective_ceiling() {
    let plan = parallel_read_plan(3, 2);
    let harness = harness_for(
        plan,
        vec![online("worker-a", &[]), online("worker-b", &[])],
        None,
    );

    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let dispatches = status::dispatches(&harness.world.run_events());
    assert_eq!(dispatches.len(), 2, "the cap admits exactly two roots");
    assert_eq!(dispatches[0].step, "read-0");
    assert_eq!(dispatches[1].step, "read-1");
    assert_ne!(
        dispatches[0].worker, dispatches[1].worker,
        "reservations consume distinct workers before either child exists"
    );
    assert_eq!(
        dispatches
            .iter()
            .map(|record| record.step.as_str())
            .collect::<Vec<_>>(),
        vec!["read-0", "read-1"],
        "candidate order is plan declaration order"
    );

    put_child(&harness, dispatches[0].child, EndReason::Completed);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let dispatches = status::dispatches(&harness.world.run_events());
    assert_eq!(dispatches.len(), 3);
    assert_eq!(dispatches[2].step, "read-2");
    assert_eq!(
        step_verdict_count(&harness),
        1,
        "the tick settles one read and uses the freed slot for the next"
    );
}

#[tokio::test]
async fn a_dependent_read_waits_for_success_while_independent_reads_overlap() {
    let harness = harness_for(
        dependent_parallel_plan(),
        vec![
            online("worker-a", &[]),
            online("worker-b", &[]),
            online("worker-c", &[]),
        ],
        None,
    );

    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let dispatches = status::dispatches(&harness.world.run_events());
    assert_eq!(
        dispatches
            .iter()
            .map(|record| record.step.as_str())
            .collect::<Vec<_>>(),
        vec!["read-0", "read-2"],
        "the dependent step waits while both independent roots start"
    );

    put_child(&harness, dispatches[0].child, EndReason::Completed);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let dispatches = status::dispatches(&harness.world.run_events());
    assert_eq!(dispatches.len(), 3);
    assert_eq!(dispatches[2].step, "read-1");
}

#[tokio::test]
async fn max_parallel_one_keeps_declaration_order_and_serial_dispatch() {
    let harness = harness_for(
        parallel_read_plan(2, 1),
        vec![online("worker-a", &[]), online("worker-b", &[])],
        None,
    );

    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(dispatch_count(&harness), 1);
    assert_eq!(
        status::dispatches(&harness.world.run_events())[0].step,
        "read-0"
    );

    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(
        dispatch_count(&harness),
        1,
        "the sole slot stays occupied while the first attempt is outstanding"
    );

    let child = status::dispatches(&harness.world.run_events())[0].child;
    put_child(&harness, child, EndReason::Completed);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(
        step_verdict_count(&harness),
        1,
        "the serial tick commits only the settlement"
    );
    assert_eq!(
        dispatch_count(&harness),
        1,
        "the next step waits for the following serial tick"
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let dispatches = status::dispatches(&harness.world.run_events());
    assert_eq!(
        dispatches
            .iter()
            .map(|record| record.step.as_str())
            .collect::<Vec<_>>(),
        vec!["read-0", "read-1"]
    );
}

#[tokio::test]
async fn write_effect_steps_are_exclusive_and_block_reads() {
    for write_first in [true, false] {
        let harness = harness_for(
            mixed_parallel_plan(write_first),
            vec![online("worker-a", &[]), online("worker-b", &[])],
            None,
        );
        assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
        let dispatches = status::dispatches(&harness.world.run_events());
        let expected = if write_first { "write" } else { "read" };
        assert_eq!(
            dispatches.len(),
            1,
            "a write cannot overlap a read in either declaration order"
        );
        assert_eq!(dispatches[0].step, expected);
    }
}

#[tokio::test]
async fn a_delivery_intent_occupies_an_exclusive_slot_before_observation() {
    let harness = harness_for(deliver_and_read_plan(), vec![online("worker-a", &[])], None);
    push_event(
        &harness,
        EventKind::ToolCall,
        json!({
            "tool": "reply",
            "call_id": "job:deliver:send:1",
            "args": {
                "channel": "mock-im",
                "target": {"handle": "owner"},
                "content": {"text": "hello"}
            }
        }),
    );

    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    assert_eq!(
        dispatch_count(&harness),
        0,
        "an outstanding deliver intent blocks every other start"
    );
    assert!(
        harness.world.sends.lock().expect("sends").is_empty(),
        "observation does not resend an unresolved intent"
    );
    assert_eq!(
        status::verdicts(&harness.world.run_events())
            .into_iter()
            .find(|verdict| verdict.step == "send")
            .and_then(|verdict| verdict.outcome),
        Some(AttemptOutcome::NeedsOperator)
    );
}

#[tokio::test]
async fn a_never_started_reservation_consumes_a_worker_and_slot() {
    let harness = harness_for(
        parallel_read_plan(3, 2),
        vec![online("worker-a", &[])],
        None,
    );

    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(dispatch_count(&harness), 1);
    assert!(
        harness.world.children.lock().expect("children").is_empty(),
        "the first reservation has no child stream yet"
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(
        dispatch_count(&harness),
        1,
        "NeverStarted is not free capacity and a second read cannot reuse the worker"
    );
}

#[tokio::test]
async fn every_completed_attempt_is_settled_and_retries_wait_for_the_next_tick() {
    let harness = harness_for(
        retrying_read_plan(2, 2),
        vec![online("worker-a", &[]), online("worker-b", &[])],
        None,
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let first = status::dispatches(&harness.world.run_events());
    assert_eq!(first.len(), 2);
    for record in &first {
        put_failed_released_child(&harness, record.child);
    }

    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(
        step_verdict_count(&harness),
        2,
        "one tick settles every in-flight attempt"
    );
    assert_eq!(
        dispatch_count(&harness),
        2,
        "a settlement is never followed by its own retry in the same tick"
    );

    advance_clock(&harness, 2_000);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let dispatches = status::dispatches(&harness.world.run_events());
    assert_eq!(dispatches.len(), 4);
    assert_eq!(
        dispatches[2..]
            .iter()
            .map(|record| (record.step.as_str(), record.attempt))
            .collect::<Vec<_>>(),
        vec![("read-0", 2), ("read-1", 2)],
        "due retries are dispatched in plan declaration order on the next tick"
    );
}

#[tokio::test]
async fn simultaneous_failures_keep_declaration_order_in_the_run_verdict() {
    let harness = harness_for(
        parallel_read_plan(2, 2),
        vec![online("worker-a", &[]), online("worker-b", &[])],
        None,
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let dispatches = status::dispatches(&harness.world.run_events());
    for record in &dispatches {
        put_child(&harness, record.child, EndReason::Failed);
    }

    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    let events = harness.world.run_events();
    assert_eq!(step_verdict_count(&harness), 2);
    let run = status::run_verdict(&events).expect("run verdict");
    assert_eq!(run.payload["job"]["failed_step"], "read-0");
    assert_eq!(run.payload["job"]["reason"], "step_failed");
}

#[tokio::test]
async fn abandoned_live_children_keep_slots_and_workers_after_timeout_settlement() {
    let harness = harness_for(
        retrying_read_plan(3, 2),
        vec![online("worker-a", &[]), online("worker-b", &[])],
        None,
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let first = status::dispatches(&harness.world.run_events());
    assert_eq!(first.len(), 2);
    for record in &first {
        put_live_child(&harness, record.child);
    }

    advance_clock(&harness, 2_000);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(
        step_verdict_count(&harness),
        2,
        "timeout settles both in-flight attempts"
    );
    assert_eq!(
        dispatch_count(&harness),
        2,
        "two abandoned live children still occupy both slots"
    );

    advance_clock(&harness, 2_000);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(
        dispatch_count(&harness),
        2,
        "the live children keep both work slots and workers after settlement"
    );
}

#[tokio::test]
async fn the_run_deadline_settles_every_in_flight_attempt_then_the_run() {
    let harness = harness_for(
        parallel_deadline_plan(2),
        vec![online("worker-a", &[]), online("worker-b", &[])],
        None,
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let first = status::dispatches(&harness.world.run_events());
    assert_eq!(first.len(), 2);
    for record in &first {
        put_live_child(&harness, record.child);
    }

    advance_clock(&harness, 60_000);
    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    let events = harness.world.run_events();
    let step_verdicts = status::verdicts(&events)
        .into_iter()
        .filter(|verdict| verdict.step.starts_with("read-"))
        .collect::<Vec<_>>();
    assert_eq!(step_verdicts.len(), 2);
    assert!(
        step_verdicts
            .iter()
            .all(|verdict| verdict.outcome == Some(AttemptOutcome::TimedOut))
    );
    assert_eq!(harness.world.cancels.lock().expect("cancels").len(), 2);
    let run = status::run_verdict(&events).expect("deadline run verdict");
    assert_eq!(run.payload["job"]["reason"], "deadline_exceeded");
}

#[tokio::test]
async fn a_waiting_cross_run_gate_uses_no_slot_and_fails_at_the_defer_bound() {
    let harness = harness_for(
        cross_run_agent_plan(100, 2),
        vec![online("worker-a", &[]), online("worker-b", &[])],
        None,
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert_eq!(
        dispatch_count(&harness),
        0,
        "a pending lookup is not an attempt"
    );
    assert_eq!(
        harness
            .world
            .run_events()
            .iter()
            .filter(|event| event.kind == EventKind::ChannelDelivered)
            .count(),
        1,
        "an independent deliver step runs while the lookup waits"
    );

    advance_clock(&harness, 100);
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let events = harness.world.run_events();
    let dependency = status::step_verdicts(&events)
        .into_iter()
        .filter(|verdict| verdict.step == "consume")
        .collect::<Vec<_>>();
    assert_eq!(dependency.len(), 1);
    assert_eq!(dependency[0].outcome, Some(AttemptOutcome::Failed));
    assert_eq!(
        dependency[0].checks.as_ref().unwrap()[0]["name"],
        "dependency_failed"
    );
    assert_eq!(
        dependency[0].checks.as_ref().unwrap()[0]["detail"],
        "run_not_found"
    );

    assert!(matches!(
        fresh_tick(&harness).await,
        LoopOutcome::SoftFailed { .. }
    ));
    assert_eq!(
        status::step_verdicts(&harness.world.run_events())
            .into_iter()
            .filter(|verdict| verdict.step == "consume")
            .count(),
        1,
        "the failed dependency is terminal and is not retried"
    );
    let run = status::run_verdict(&harness.world.run_events()).expect("run verdict");
    assert_eq!(run.payload["job"]["reason"], "dependency_failed");
}

#[tokio::test]
async fn a_satisfied_exact_cross_run_gate_dispatches_the_consumer() {
    let harness = harness_for(
        cross_run_agent_plan(100, 0),
        vec![online("worker-a", &[]), online("worker-b", &[])],
        None,
    );
    seed_upstream(
        &harness,
        kian_superagent::job::outcome::RunOutcome::Succeeded,
        AttemptOutcome::Succeeded,
    );
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    let events = harness.world.run_events();
    assert_eq!(dispatch_count(&harness), 1);
    let started = events
        .iter()
        .find(|event| event.kind == EventKind::ThreadStarted)
        .expect("consumer dispatch");
    assert_eq!(started.bytes["job"]["step"], "consume");
    assert!(
        status::step_verdicts(&events)
            .iter()
            .all(|verdict| verdict.step != "consume")
    );
}

#[tokio::test]
async fn a_stalled_lookup_read_is_bounded_by_the_conductor_tick() {
    let harness = harness_for(
        cross_run_agent_plan(100, 0),
        vec![online("worker-a", &[]), online("worker-b", &[])],
        None,
    );
    harness.world.lookup_hangs.store(true, Ordering::Release);
    let started = std::time::Instant::now();
    assert!(matches!(fresh_tick(&harness).await, LoopOutcome::TurnDone));
    assert!(
        started.elapsed() < std::time::Duration::from_secs(1),
        "a stalled lookup must be cancelled at the tick ceiling"
    );
    assert_eq!(dispatch_count(&harness), 0);
}
