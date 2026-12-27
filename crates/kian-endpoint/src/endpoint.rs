//! `Endpoint` — the KiandProto endpoint-side connection loop
//! (DESIGN §4.3).
//!
//! Accepts commands over a stream transport, executes them via a
//! configurable [`ExecBackend`] under a concurrency cap, returns results
//! and emits heartbeats. The endpoint keeps **zero session state**
//! (brain–hand separation): a connection holds only its in-flight
//! command ids; when the connection ends, nothing about it survives —
//! reconnects start from a clean handshake. Session logs live in Kian's
//! EventStore; delivery retries across disconnects are **server-side**
//! (bundle, `kian-exec`) — the endpoint drops undeliverable results with
//! a warning.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::net::TcpListener;
use tokio::sync::{Semaphore, mpsc};
use uuid::Uuid;

use std::path::PathBuf;

use kian_core::agent::{AgentCommand, AgentKind};
use kian_core::fs::{FsCommand, FsResult};
use kian_core::seams::{ExecBackend, ExecCommand, ExecResult};

use crate::agent::AgentSettings;
use crate::dedupe::{Claim, OwnerGuard, ResultCache};
use crate::proto::{CommandError, CommandId, EndpointFrame, PROTOCOL_VERSION, ServerFrame};

/// Concurrency cap applied when [`Endpoint::new`] is not followed by
/// [`Endpoint::with_max_concurrent`].
pub const DEFAULT_MAX_CONCURRENT: usize = 8;

/// Default heartbeat interval when neither the builder nor the server's
/// welcome message overrides it.
pub const DEFAULT_HEARTBEAT: Duration = Duration::from_secs(30);

/// How long a cancel for an id that has not arrived yet is remembered
/// (v6, ADR-130). Long enough to cover a re-dispatch or an out-of-order
/// write, short enough that a stale id cannot cancel a later unrelated run.
const EARLY_CANCEL_TTL: Duration = Duration::from_secs(300);
/// Hard cap on remembered early cancels (oldest pruned first).
const EARLY_CANCEL_MAX: usize = 512;

/// Endpoint-side failures. Transport loss is *expected* (intermittent
/// endpoint presence is the norm, DESIGN §4.3) and never fatal to the
/// endpoint process — the accept loop simply waits for the next
/// connection.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum EndpointError {
    #[error("transport closed")]
    TransportClosed,
    #[error("protocol violation: {0}")]
    Protocol(String),
    #[error("protocol version mismatch: endpoint={endpoint} server={server}")]
    VersionMismatch { endpoint: u32, server: u32 },
    /// v1: the server typed-refused the registration. Terminal reasons
    /// (`version_mismatch`, `bad_token`, `duplicate_static`) stop the
    /// register supervisor; the daemon logs one actionable line and exits
    /// non-zero instead of retrying in a loop.
    #[error(
        "registration refused: {}{}",
        .reason.as_str(),
        .detail.as_deref().map(|d| format!(": {d}")).unwrap_or_default()
    )]
    RegisterRejected {
        reason: crate::proto::RefusalReason,
        detail: Option<String>,
    },
}

/// What the endpoint announced in its [`EndpointFrame::Hello`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HelloInfo {
    pub endpoint_id: String,
    pub max_concurrent: u32,
}

/// One heartbeat the endpoint successfully sent, as seen by an optional
/// observer installed via [`Endpoint::with_heartbeat_tap`] (additive
/// builder hook): a hosting daemon logs liveness at its own
/// level without the library choosing one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeartbeatInfo {
    pub endpoint_id: String,
    pub ts_ms: u64,
    pub inflight: u32,
}

/// Observer invoked after each heartbeat frame has been sent — both the
/// periodic emitter's beats and ping answers. Called inline on the
/// connection task: it must not block.
pub type HeartbeatTap = Arc<dyn Fn(HeartbeatInfo) + Send + Sync>;

/// An execution endpoint: identity + executor + concurrency cap.
///
/// Cheap to share: `serve`, `embed` and every spawned connection hold the
/// same `Arc<Endpoint>`, so the semaphore caps concurrency **across all
/// connections**, not per connection.
pub struct Endpoint {
    endpoint_id: String,
    executor: Arc<dyn ExecBackend>,
    /// Root the v2 filesystem commands are resolved under (ADR-023).
    workspace_root: PathBuf,
    max_concurrent: usize,
    heartbeat: Duration,
    heartbeat_tap: Option<HeartbeatTap>,
    semaphore: Arc<Semaphore>,
    /// Recorded results (ADR-037), when the caller opted in: a duplicate
    /// dispatch is answered from here instead of being executed again.
    result_cache: Option<Arc<ResultCache>>,
    /// Worker-local agent adapter policy (v4, ADR-125).
    agent_settings: Arc<AgentSettings>,
    /// One semaphore per adapter (ADR-128 T1): a run waits for its own
    /// adapter slot, so a slow adapter cannot hold a global slot.
    agent_gates: HashMap<AgentKind, Arc<Semaphore>>,
    /// One-shot stop signal per in-flight agent command (v6, ADR-130).
    agent_cancels: std::sync::Mutex<HashMap<CommandId, tokio::sync::oneshot::Sender<()>>>,
    /// Cancels that arrived before their command (bounded by
    /// [`EARLY_CANCEL_TTL`] and [`EARLY_CANCEL_MAX`]).
    early_cancels: std::sync::Mutex<VecDeque<(CommandId, Instant)>>,
}

impl Endpoint {
    /// New endpoint with [`DEFAULT_MAX_CONCURRENT`] and
    /// [`DEFAULT_HEARTBEAT`].
    pub fn new(endpoint_id: impl Into<String>, executor: Arc<dyn ExecBackend>) -> Self {
        Self {
            endpoint_id: endpoint_id.into(),
            executor,
            workspace_root: PathBuf::from("."),
            max_concurrent: DEFAULT_MAX_CONCURRENT,
            heartbeat: DEFAULT_HEARTBEAT,
            heartbeat_tap: None,
            semaphore: Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT)),
            result_cache: None,
            agent_settings: Arc::new(AgentSettings::default()),
            agent_gates: HashMap::new(),
            agent_cancels: std::sync::Mutex::new(HashMap::new()),
            early_cancels: std::sync::Mutex::new(VecDeque::new()),
        }
    }

    /// Install the worker-local agent policy (v4, ADR-125): binary
    /// overrides, disabled adapters, the run timeout default and the probe
    /// bound. The policy never adds an adapter.
    #[must_use]
    pub fn with_agents(mut self, settings: AgentSettings) -> Self {
        let mut gates = HashMap::new();
        for kind in AgentKind::ALL {
            gates.insert(
                kind,
                Arc::new(Semaphore::new(settings.max_concurrent(kind))),
            );
        }
        self.agent_settings = Arc::new(settings);
        self.agent_gates = gates;
        self
    }

    /// The adapter policy this endpoint launches under.
    #[must_use]
    pub fn agent_settings(&self) -> &AgentSettings {
        &self.agent_settings
    }

    fn prune_early_cancels(&self, now: Instant) {
        let mut early = self.early_cancels.lock().unwrap();
        while let Some((_, at)) = early.front() {
            if now.saturating_duration_since(*at) < EARLY_CANCEL_TTL {
                break;
            }
            early.pop_front();
        }
        while early.len() > EARLY_CANCEL_MAX {
            early.pop_front();
        }
    }

    fn remember_early_cancel(&self, id: CommandId) {
        let now = Instant::now();
        self.prune_early_cancels(now);
        let mut early = self.early_cancels.lock().unwrap();
        if let Some(entry) = early.iter_mut().find(|(early_id, _)| *early_id == id) {
            entry.1 = now;
            return;
        }
        early.push_back((id, now));
        while early.len() > EARLY_CANCEL_MAX {
            early.pop_front();
        }
    }

    fn take_early_cancel(&self, id: CommandId) -> bool {
        let now = Instant::now();
        self.prune_early_cancels(now);
        let mut early = self.early_cancels.lock().unwrap();
        if let Some(position) = early.iter().position(|(early_id, _)| *early_id == id) {
            early.remove(position);
            true
        } else {
            false
        }
    }

    fn register_agent_cancel(&self, id: CommandId) -> tokio::sync::oneshot::Receiver<()> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.agent_cancels.lock().unwrap().insert(id, tx);
        rx
    }

    fn unregister_agent_cancel(&self, id: CommandId) {
        self.agent_cancels.lock().unwrap().remove(&id);
    }

    /// Deliver one `agent_cancel` (v6, ADR-130). Idempotent: an id with no
    /// registered run is remembered for [`EARLY_CANCEL_TTL`], so a cancel that
    /// overtakes its command still stops the run; a duplicate cancel for an
    /// already-settled id is dropped.
    fn cancel_agent(&self, id: CommandId) {
        let sender = self.agent_cancels.lock().unwrap().remove(&id);
        match sender {
            Some(sender) => {
                let _ = sender.send(());
                tracing::info!(command_id = %id, "agent cancel delivered");
            }
            None => {
                self.remember_early_cancel(id);
                tracing::info!(
                    command_id = %id,
                    "agent cancel for an unknown id; remembered until the command arrives"
                );
            }
        }
    }

    /// Answer a re-dispatched command id from the recorded result instead
    /// of executing it again (ADR-037). Without a cache the endpoint keeps
    /// its historical at-least-once behavior: every dispatch executes.
    #[must_use]
    pub fn with_result_cache(mut self, cache: Arc<ResultCache>) -> Self {
        self.result_cache = Some(cache);
        self
    }

    /// Root the v2 filesystem commands resolve under. Defaults to the
    /// process working directory; the daemon's `--workspace-root` sets it.
    #[must_use]
    pub fn with_workspace_root(mut self, root: impl Into<PathBuf>) -> Self {
        self.workspace_root = root.into();
        self
    }

    /// Cap concurrent executions (across all connections). Must be called
    /// before serving/embedding; must be at least 1.
    pub fn with_max_concurrent(mut self, max_concurrent: usize) -> Self {
        assert!(
            max_concurrent >= 1,
            "max_concurrent must be at least 1 (0 would deadlock every command)"
        );
        self.max_concurrent = max_concurrent;
        self.semaphore = Arc::new(Semaphore::new(max_concurrent));
        self
    }

    /// Default heartbeat interval; the server's welcome may override it
    /// per connection.
    pub fn with_heartbeat(mut self, heartbeat: Duration) -> Self {
        self.heartbeat = heartbeat;
        self
    }

    /// Install a heartbeat observer (additive builder hook).
    /// Called for every heartbeat frame successfully sent — both the
    /// periodic emitter's beats and ping answers.
    pub fn with_heartbeat_tap(mut self, tap: HeartbeatTap) -> Self {
        self.heartbeat_tap = Some(tap);
        self
    }

    pub fn endpoint_id(&self) -> &str {
        &self.endpoint_id
    }

    pub fn max_concurrent(&self) -> usize {
        self.max_concurrent
    }

    /// Serve the stream transport: accept TCP connections until the
    /// listener fails. Each connection is an independent
    /// [`Endpoint::run_connection`]; a peer that disconnects and comes
    /// back is handled by simply accepting again — the endpoint holds no
    /// per-connection state to restore (zero session state).
    pub async fn serve(self: Arc<Self>, listener: TcpListener) -> std::io::Result<()> {
        loop {
            let (stream, peer) = listener.accept().await?;
            tracing::debug!(%peer, endpoint = %self.endpoint_id, "connection accepted");
            let (inbound_tx, inbound) = mpsc::channel(64);
            let (outbound, outbound_rx) = mpsc::channel(64);
            crate::tcp::attach(stream, inbound_tx, outbound_rx);
            tokio::spawn(self.clone().run_connection(inbound, outbound));
        }
    }

    /// Embed: run one connection loop against an in-process peer and
    /// return the server-side handle. This is the "SDK embedded in any
    /// process" access form (the peer will be `kian-exec`'s client half
    /// in bundle; today it doubles as the in-process mock for tests).
    pub fn embed(self: &Arc<Self>) -> ServerPeer {
        let (inbound_tx, inbound) = mpsc::channel(64);
        let (outbound, outbound_rx) = mpsc::channel(64);
        tokio::spawn(self.clone().run_connection(inbound, outbound));
        ServerPeer::new(inbound_tx, outbound_rx)
    }

    /// One framed connection: handshake → heartbeat emitter + command
    /// dispatch until the peer goes away or says bye. Transport-agnostic
    /// extension point: any transport that can produce inbound
    /// [`ServerFrame`]s and accept outbound [`EndpointFrame`]s lands here
    /// (TCP via [`crate::tcp`], in-process via [`Endpoint::embed`]).
    pub async fn run_connection(
        self: Arc<Self>,
        mut inbound: mpsc::Receiver<ServerFrame>,
        outbound: mpsc::Sender<EndpointFrame>,
    ) -> Result<(), EndpointError> {
        // Handshake: announce ourselves, then require a matching welcome.
        outbound
            .send(EndpointFrame::Hello {
                v: PROTOCOL_VERSION,
                endpoint_id: self.endpoint_id.clone(),
                max_concurrent: self.max_concurrent as u32,
            })
            .await
            .map_err(|_| EndpointError::TransportClosed)?;
        let heartbeat = match inbound.recv().await {
            Some(ServerFrame::Welcome { v, heartbeat_ms }) => {
                if v != PROTOCOL_VERSION {
                    return Err(EndpointError::VersionMismatch {
                        endpoint: PROTOCOL_VERSION,
                        server: v,
                    });
                }
                heartbeat_ms
                    .map(Duration::from_millis)
                    .unwrap_or(self.heartbeat)
            }
            Some(other) => {
                return Err(EndpointError::Protocol(format!(
                    "first frame must be welcome, got {other:?}"
                )));
            }
            None => return Err(EndpointError::TransportClosed),
        };
        self.run_steady(inbound, outbound, heartbeat, None).await
    }

    /// The steady state both handshake modes share (v1): heartbeat
    /// emitter + command dispatch until the peer goes away, says bye, or
    /// — in register mode — the local shutdown fires, in which case
    /// in-flight commands finish first and a worker `bye` closes the
    /// connection gracefully.
    pub(crate) async fn run_steady(
        self: Arc<Self>,
        mut inbound: mpsc::Receiver<ServerFrame>,
        outbound: mpsc::Sender<EndpointFrame>,
        heartbeat: Duration,
        shutdown: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> Result<(), EndpointError> {
        let mut shutdown = shutdown;

        // Per-connection in-flight counter (reported in heartbeats).
        let inflight = Arc::new(AtomicUsize::new(0));
        // Shutdown flag for the heartbeat emitter.
        let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
        {
            let outbound = outbound.clone();
            let endpoint_id = self.endpoint_id.clone();
            let inflight = inflight.clone();
            let tap = self.heartbeat_tap.clone();
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(heartbeat);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        _ = tick.tick() => {
                            let info = HeartbeatInfo {
                                endpoint_id: endpoint_id.clone(),
                                ts_ms: now_ms(),
                                inflight: inflight.load(Ordering::SeqCst) as u32,
                            };
                            let frame = EndpointFrame::Heartbeat {
                                endpoint_id: info.endpoint_id.clone(),
                                ts_ms: info.ts_ms,
                                inflight: info.inflight,
                            };
                            if outbound.send(frame).await.is_err() {
                                break; // peer gone
                            }
                            if let Some(tap) = tap.as_ref() {
                                tap(info);
                            }
                        }
                        _ = shutdown_rx.changed() => break,
                    }
                }
            });
        }

        let result = loop {
            tokio::select! {
                frame = inbound.recv() => match frame {
                    Some(ServerFrame::Command { id, cmd }) => {
                        self.spawn_execution(id, cmd, &outbound, &inflight).await;
                    }
                    Some(ServerFrame::FsCommandFrame { id, cmd }) => {
                        self.spawn_fs(id, cmd, &outbound, &inflight).await;
                    }
                    Some(ServerFrame::AgentCommandFrame { id, cmd }) => {
                        self.spawn_agent(id, cmd, &outbound, &inflight).await;
                    }
                    Some(ServerFrame::AgentCancel { id }) => {
                        self.cancel_agent(id);
                    }
                    Some(ServerFrame::Ping) => {
                        let info = HeartbeatInfo {
                            endpoint_id: self.endpoint_id.clone(),
                            ts_ms: now_ms(),
                            inflight: inflight.load(Ordering::SeqCst) as u32,
                        };
                        let frame = EndpointFrame::Heartbeat {
                            endpoint_id: info.endpoint_id.clone(),
                            ts_ms: info.ts_ms,
                            inflight: info.inflight,
                        };
                        if outbound.send(frame).await.is_err() {
                            break Err(EndpointError::TransportClosed);
                        }
                        if let Some(tap) = self.heartbeat_tap.as_ref() {
                            tap(info);
                        }
                    }
                    Some(ServerFrame::Welcome { .. }) => {
                        break Err(EndpointError::Protocol("duplicate welcome".into()));
                    }
                    // v1: a rejection after the handshake is unexpected (the
                    // server closes right after a refusal) — a typed error,
                    // never a panic.
                    Some(ServerFrame::Rejected { reason, .. }) => {
                        break Err(EndpointError::Protocol(format!(
                            "rejected after handshake: {}",
                            serde_json::to_value(reason)
                                .map(|v| v.to_string())
                                .unwrap_or_else(|_| "?".into())
                        )));
                    }
                    Some(ServerFrame::Bye) => break Ok(()),
                    None => break Ok(()), // peer went away — expected, not an error
                },
                // Register mode only: local shutdown (SIGTERM/SIGINT) —
                // handled after the loop as a graceful drain + worker bye.
                fired = shutdown_fired(&mut shutdown) => {
                    if fired { break Ok(()); }
                }
            }
        };
        let _ = shutdown_tx.send(true);
        // Graceful leave (v1, register mode): finish in-flight commands,
        // then close with a worker `bye`. The caller (the register
        // supervisor / the daemon) bounds this drain.
        if matches!(&result, Ok(())) && shutdown.as_ref().is_some_and(|rx| *rx.borrow()) {
            while inflight.load(Ordering::SeqCst) > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tracing::info!(
                endpoint = %self.endpoint_id,
                "drained; sending bye"
            );
            let _ = outbound.send(EndpointFrame::Bye).await;
        }
        result
    }

    /// Acquire a concurrency permit and spawn the execution of one
    /// command. The permit is held until the result has been delivered
    /// (or dropped with a warning after connection loss).
    ///
    /// A duplicate command id is served from the result record instead of
    /// being executed again (ADR-037): a hit answers immediately, and a
    /// duplicate of a still-running execution waits for that one result.
    async fn spawn_execution(
        self: &Arc<Self>,
        id: CommandId,
        cmd: ExecCommand,
        outbound: &mpsc::Sender<EndpointFrame>,
        inflight: &Arc<AtomicUsize>,
    ) {
        let owner = match self.result_cache.as_ref() {
            Some(cache) => match cache.claim(id) {
                Claim::Cached(frame) => {
                    tracing::info!(
                        command_id = %id,
                        "re-dispatch answered from the recorded result; not executing again"
                    );
                    let _ = outbound.send(frame).await;
                    return;
                }
                Claim::Follower(mut rx) => {
                    tracing::info!(
                        command_id = %id,
                        "duplicate dispatch joined the running execution"
                    );
                    // Never block this connection on another execution: the
                    // duplicate's frame flies from its own task when the
                    // owner lands it (correlation is by command id).
                    let outbound = outbound.clone();
                    tokio::spawn(async move {
                        if let Ok(frame) = rx.recv().await {
                            let _ = outbound.send(frame).await;
                        }
                    });
                    return;
                }
                Claim::Owner(guard) => Some((Arc::clone(cache), guard)),
            },
            None => None,
        };
        // Awaiting here applies backpressure: while saturated, this
        // connection stops reading further commands until a permit frees.
        let permit = match self.semaphore.clone().acquire_owned().await {
            Ok(permit) => permit,
            Err(_) => return, // semaphore never closed; unreachable
        };
        let executor = self.executor.clone();
        let outbound = outbound.clone();
        let inflight = inflight.clone();
        inflight.fetch_add(1, Ordering::SeqCst);
        tokio::spawn(async move {
            let frame = match executor.exec(cmd).await {
                Ok(result) => EndpointFrame::command_ok(id, result),
                Err(error) => EndpointFrame::command_failed(id, error.into()),
            };
            if let Some((cache, mut guard)) = owner {
                cache.record(id, frame.clone()).await;
                guard.disarm();
            }
            inflight.fetch_sub(1, Ordering::SeqCst);
            if outbound.send(frame).await.is_err() {
                tracing::warn!(
                    command_id = %id,
                    "connection lost before result was delivered; delivery retries are server-side"
                );
            }
            drop(permit); // hold the permit through delivery
        });
    }

    /// Execute one filesystem command under the workspace root and answer
    /// with the v2 result frame. The permit is held until the result has
    /// been delivered (same backpressure discipline as `exec`), and the
    /// same ADR-037 record answers a duplicate id.
    async fn spawn_fs(
        self: &Arc<Self>,
        id: CommandId,
        cmd: FsCommand,
        outbound: &mpsc::Sender<EndpointFrame>,
        inflight: &Arc<AtomicUsize>,
    ) {
        let owner = match self.result_cache.as_ref() {
            Some(cache) => match cache.claim(id) {
                Claim::Cached(frame) => {
                    tracing::info!(
                        command_id = %id,
                        "re-dispatch answered from the recorded result; not executing again"
                    );
                    let _ = outbound.send(frame).await;
                    return;
                }
                Claim::Follower(mut rx) => {
                    tracing::info!(
                        command_id = %id,
                        "duplicate dispatch joined the running execution"
                    );
                    // Never block this connection on another execution: the
                    // duplicate's frame flies from its own task when the
                    // owner lands it (correlation is by command id).
                    let outbound = outbound.clone();
                    tokio::spawn(async move {
                        if let Ok(frame) = rx.recv().await {
                            let _ = outbound.send(frame).await;
                        }
                    });
                    return;
                }
                Claim::Owner(guard) => Some((Arc::clone(cache), guard)),
            },
            None => None,
        };
        let permit = match self.semaphore.clone().acquire_owned().await {
            Ok(permit) => permit,
            Err(_) => return,
        };
        let root = self.workspace_root.clone();
        let outbound = outbound.clone();
        let inflight = inflight.clone();
        inflight.fetch_add(1, Ordering::SeqCst);
        tokio::spawn(async move {
            let frame =
                match tokio::task::spawn_blocking(move || crate::fs::execute(&root, &cmd)).await {
                    Ok(Ok(result)) => EndpointFrame::fs_ok(id, result),
                    Ok(Err(error)) => EndpointFrame::fs_failed(id, error),
                    Err(e) => EndpointFrame::fs_failed(
                        id,
                        CommandError {
                            code: crate::proto::ErrorCode::Io,
                            message: format!("fs worker join failed: {e}"),
                        },
                    ),
                };
            if let Some((cache, mut guard)) = owner {
                cache.record(id, frame.clone()).await;
                guard.disarm();
            }
            inflight.fetch_sub(1, Ordering::SeqCst);
            if outbound.send(frame).await.is_err() {
                tracing::warn!(command_id = %id, "fs result dropped: connection closed");
            }
            drop(permit);
        });
    }

    /// Run one delegated local agent under the worker-local adapter policy
    /// (v4, ADR-125). Same permit, backpressure and ADR-037 record
    /// discipline as the other two families: an agent run is **not**
    /// idempotent, so the recorded result is the only replay protection.
    async fn spawn_agent(
        self: &Arc<Self>,
        id: CommandId,
        cmd: AgentCommand,
        outbound: &mpsc::Sender<EndpointFrame>,
        inflight: &Arc<AtomicUsize>,
    ) {
        let owner = match self.result_cache.as_ref() {
            Some(cache) => match cache.claim(id) {
                Claim::Cached(frame) => {
                    tracing::info!(
                        command_id = %id,
                        "re-dispatch answered from the recorded result; not running the agent again"
                    );
                    let _ = outbound.send(frame).await;
                    return;
                }
                Claim::Follower(mut rx) => {
                    tracing::info!(
                        command_id = %id,
                        "duplicate agent dispatch joined the running run"
                    );
                    let outbound = outbound.clone();
                    tokio::spawn(async move {
                        if let Ok(frame) = rx.recv().await {
                            let _ = outbound.send(frame).await;
                        }
                    });
                    return;
                }
                Claim::Owner(guard) => Some((Arc::clone(cache), guard)),
            },
            None => None,
        };
        let kind = AgentKind::parse(&cmd.agent);
        let timeout_ms =
            kian_core::agent::clamp_timeout_ms(cmd.timeout_ms, self.agent_settings.timeout_ms);
        if self.take_early_cancel(id) {
            tracing::info!(command_id = %id, "agent run cancelled before it was dispatched");
            finish_agent_cancelled(id, owner, outbound).await;
            return;
        }
        if let Some(policy) = self.agent_settings.policy.as_ref()
            && let Some(refusal) = policy.refusal(kind, &cmd, timeout_ms)
        {
            tracing::info!(
                command_id = %id,
                code = ?refusal.code,
                "agent run refused by the worker run policy"
            );
            finish_agent_refused(id, refusal, owner, outbound).await;
            return;
        }
        let mut cancel_rx = self.register_agent_cancel(id);
        let started = Instant::now();
        let mut adapter_permit = None;
        let mut cancelled_now = false;
        if let Some(kind) = kind
            && let Some(gate) = self.agent_gates.get(&kind).cloned()
        {
            let acquired = tokio::select! {
                biased;
                _ = &mut cancel_rx => None,
                waited = tokio::time::timeout(Duration::from_millis(timeout_ms), gate.acquire_owned()) => {
                    Some(waited)
                }
            };
            match acquired {
                None => cancelled_now = true,
                Some(Ok(Ok(permit))) => adapter_permit = Some(permit),
                _ => {
                    self.unregister_agent_cancel(id);
                    let frame = EndpointFrame::agent_ok(
                        id,
                        kian_core::agent::AgentResult {
                            text: String::new(),
                            exit_code: None,
                            timed_out: true,
                            stderr_tail: Some(format!(
                                "timed out waiting for an {} adapter slot",
                                kind.as_str()
                            )),
                            text_truncated: false,
                            session_id: None,
                            usage: None,
                            partial: false,
                            cancelled: false,
                            refused: None,
                        },
                    );
                    if let Some((cache, mut guard)) = owner {
                        cache.record(id, frame.clone()).await;
                        guard.disarm();
                    }
                    if outbound.send(frame).await.is_err() {
                        tracing::warn!(command_id = %id, "agent result dropped: connection closed");
                    }
                    return;
                }
            }
        }
        if cancelled_now {
            self.unregister_agent_cancel(id);
            finish_agent_cancelled(id, owner, outbound).await;
            return;
        }
        let permit = tokio::select! {
            biased;
            _ = &mut cancel_rx => {
                cancelled_now = true;
                None
            }
            acquired = self.semaphore.clone().acquire_owned() => acquired.ok(),
        };
        let Some(permit) = permit else {
            self.unregister_agent_cancel(id);
            if cancelled_now {
                finish_agent_cancelled(id, owner, outbound).await;
            }
            return;
        };
        let mut cmd = cmd;
        cmd.timeout_ms = Some(
            timeout_ms
                .saturating_sub(started.elapsed().as_millis() as u64)
                .max(1),
        );
        let endpoint = Arc::clone(self);
        let settings = Arc::clone(&self.agent_settings);
        let outbound = outbound.clone();
        let inflight = inflight.clone();
        let progress_outbound = outbound.clone();
        let (progress_tx, mut progress_rx) =
            tokio::sync::mpsc::unbounded_channel::<crate::agent::ProgressEvent>();
        tokio::spawn(async move {
            while let Some(event) = progress_rx.recv().await {
                let frame =
                    EndpointFrame::agent_progress(id, event.seq, event.phase, event.text, now_ms());
                if progress_outbound.send(frame).await.is_err() {
                    break;
                }
            }
        });
        inflight.fetch_add(1, Ordering::SeqCst);
        tokio::spawn(async move {
            let frame = match kind {
                Some(kind) => {
                    match crate::agent::run_with_progress(
                        kind,
                        &cmd,
                        &settings,
                        Some(progress_tx.clone()),
                        Some(cancel_rx),
                    )
                    .await
                    {
                        Ok(result) => EndpointFrame::agent_ok(id, result),
                        Err(error) => EndpointFrame::agent_failed(id, error.into()),
                    }
                }
                None => EndpointFrame::agent_failed(
                    id,
                    CommandError {
                        code: crate::proto::ErrorCode::Spawn,
                        message: format!(
                            "unknown agent {:?} (use codex | claude | dsh | hermes | kimi | pi)",
                            cmd.agent
                        ),
                    },
                ),
            };
            endpoint.unregister_agent_cancel(id);
            drop(adapter_permit);
            if let Some((cache, mut guard)) = owner {
                cache.record(id, frame.clone()).await;
                guard.disarm();
            }
            inflight.fetch_sub(1, Ordering::SeqCst);
            if outbound.send(frame).await.is_err() {
                tracing::warn!(
                    command_id = %id,
                    "connection lost before the agent result was delivered; delivery retries are server-side"
                );
            }
            drop(permit);
        });
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or_default()
}

/// Resolve when the optional shutdown watch flips to `true`. A dropped
/// sender (no shutdown source) never fires — the endpoint's hello-mode
/// behavior is unchanged.
async fn shutdown_fired(shutdown: &mut Option<tokio::sync::watch::Receiver<bool>>) -> bool {
    match shutdown {
        Some(rx) => match rx.changed().await {
            // Sender dropped: no further shutdown signals exist.
            Err(_) => std::future::pending().await,
            Ok(()) => *rx.borrow_and_update(),
        },
        None => std::future::pending().await,
    }
}

/// The server-side half of one connection: send [`ServerFrame`]s, receive
/// [`EndpointFrame`]s. In-process mock of the bundle `kian-exec` client;
/// also the reference client for the TCP transport ([`crate::tcp::connect`]).
#[derive(Debug)]
pub struct ServerPeer {
    outbound: mpsc::Sender<ServerFrame>,
    inbound: mpsc::Receiver<EndpointFrame>,
}

impl ServerPeer {
    pub(crate) fn new(
        outbound: mpsc::Sender<ServerFrame>,
        inbound: mpsc::Receiver<EndpointFrame>,
    ) -> Self {
        Self { outbound, inbound }
    }

    /// Complete the handshake: read the endpoint's hello, answer welcome.
    /// `heartbeat` optionally directs the endpoint's heartbeat cadence
    /// for this connection.
    pub async fn handshake(
        &mut self,
        heartbeat: Option<Duration>,
    ) -> Result<HelloInfo, EndpointError> {
        match self.inbound.recv().await {
            Some(EndpointFrame::Hello {
                v,
                endpoint_id,
                max_concurrent,
            }) => {
                if v != PROTOCOL_VERSION {
                    return Err(EndpointError::VersionMismatch {
                        endpoint: v,
                        server: PROTOCOL_VERSION,
                    });
                }
                self.send(ServerFrame::Welcome {
                    v: PROTOCOL_VERSION,
                    heartbeat_ms: heartbeat.map(|d| d.as_millis() as u64),
                })
                .await?;
                Ok(HelloInfo {
                    endpoint_id,
                    max_concurrent,
                })
            }
            Some(other) => Err(EndpointError::Protocol(format!(
                "first frame must be hello, got {other:?}"
            ))),
            None => Err(EndpointError::TransportClosed),
        }
    }

    /// Send one raw frame (handshake escape hatch for adversarial tests).
    pub async fn send(&mut self, frame: ServerFrame) -> Result<(), EndpointError> {
        self.outbound
            .send(frame)
            .await
            .map_err(|_| EndpointError::TransportClosed)
    }

    /// Execute one command and await its result (heartbeats flow past).
    pub async fn execute(
        &mut self,
        cmd: ExecCommand,
    ) -> Result<Result<ExecResult, CommandError>, EndpointError> {
        let id = Uuid::new_v4();
        self.send(ServerFrame::Command { id, cmd }).await?;
        while let Some(frame) = self.inbound.recv().await {
            if frame.command_id() == Some(id) {
                return match frame.outcome() {
                    Ok(result) => Ok(Ok(result.clone())),
                    Err(error) => Ok(Err(error.clone())),
                };
            }
            // Heartbeats and results of other commands flow past.
        }
        Err(EndpointError::TransportClosed)
    }

    /// Execute one filesystem command and await its result (heartbeats and
    /// other frames flow past). Test/embedding helper for v2.
    pub async fn execute_fs(
        &mut self,
        cmd: FsCommand,
    ) -> Result<Result<FsResult, CommandError>, EndpointError> {
        let id = Uuid::new_v4();
        self.send(ServerFrame::FsCommandFrame { id, cmd }).await?;
        while let Some(frame) = self.inbound.recv().await {
            if let Some((fid, result, error)) = frame.fs_result_parts() {
                if fid != id {
                    tracing::warn!(command_id = %fid, "fs result for a different command; ignoring");
                    continue;
                }
                return match (result, error) {
                    (Some(result), None) => Ok(Ok(result)),
                    (None, Some(error)) => Ok(Err(error)),
                    _ => Err(EndpointError::Protocol(
                        "fs result carries neither result nor error".into(),
                    )),
                };
            }
        }
        Err(EndpointError::TransportClosed)
    }

    /// Next frame from the endpoint, whatever it is; `None` once the
    /// endpoint closed the connection.
    pub async fn next_frame(&mut self) -> Option<EndpointFrame> {
        self.inbound.recv().await
    }

    /// Next heartbeat as `(endpoint_id, inflight)`.
    pub async fn next_heartbeat(&mut self) -> Option<(String, u32)> {
        loop {
            match self.inbound.recv().await? {
                EndpointFrame::Heartbeat {
                    endpoint_id,
                    inflight,
                    ..
                } => return Some((endpoint_id, inflight)),
                _ => continue,
            }
        }
    }

    /// Graceful close: say bye. The endpoint closes its side; subsequent
    /// [`ServerPeer::next_frame`] calls return `None` once it has.
    pub async fn bye(&mut self) -> Result<(), EndpointError> {
        self.send(ServerFrame::Bye).await
    }
}

/// Settle an agent run the server cancelled before the adapter ever started
/// Settle a run the worker policy declined (v7, ADR-132). Nothing was
/// spawned, so every outcome member stays at its "never ran" value; the
/// reason is typed and the result is recorded in the endpoint cache like any
/// other settlement, so a re-dispatch answers the same refusal.
async fn finish_agent_refused(
    id: CommandId,
    refusal: kian_core::agent::AgentRefusal,
    owner: Option<(Arc<ResultCache>, OwnerGuard)>,
    outbound: &mpsc::Sender<EndpointFrame>,
) {
    let frame = EndpointFrame::agent_ok(
        id,
        kian_core::agent::AgentResult {
            text: String::new(),
            exit_code: None,
            timed_out: false,
            stderr_tail: None,
            text_truncated: false,
            session_id: None,
            usage: None,
            partial: false,
            cancelled: false,
            refused: Some(refusal),
        },
    );
    if let Some((cache, mut guard)) = owner {
        cache.record(id, frame.clone()).await;
        guard.disarm();
    }
    if outbound.send(frame).await.is_err() {
        tracing::warn!(command_id = %id, "agent refusal dropped: connection closed");
    }
}

/// (v6, ADR-130). The result is recorded in the endpoint cache, so a
/// re-dispatch of the same id answers with it instead of starting the agent.
async fn finish_agent_cancelled(
    id: CommandId,
    owner: Option<(Arc<ResultCache>, OwnerGuard)>,
    outbound: &mpsc::Sender<EndpointFrame>,
) {
    let frame = EndpointFrame::agent_ok(
        id,
        kian_core::agent::AgentResult {
            text: String::new(),
            exit_code: None,
            timed_out: false,
            stderr_tail: None,
            text_truncated: false,
            session_id: None,
            usage: None,
            partial: false,
            cancelled: true,
            refused: None,
        },
    );
    if let Some((cache, mut guard)) = owner {
        cache.record(id, frame.clone()).await;
        guard.disarm();
    }
    if outbound.send(frame).await.is_err() {
        tracing::warn!(command_id = %id, "agent result dropped: connection closed");
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use futures::future::BoxFuture;
    use kian_core::seams::{ExecBackend, ExecCommand, ExecError, ExecResult};
    use tokio::sync::watch;

    use super::{DEFAULT_MAX_CONCURRENT, Endpoint, HeartbeatInfo, HeartbeatTap};
    use crate::endpoint::ServerPeer;
    use crate::proto::{EndpointFrame, ErrorCode, PROTOCOL_VERSION, ServerFrame};

    fn cmd(argv: &[&str]) -> ExecCommand {
        ExecCommand {
            argv: argv.iter().map(|s| s.to_string()).collect(),
            env: Default::default(),
            cwd: None,
            timeout_ms: None,
        }
    }

    fn ok_result(payload: &str) -> ExecResult {
        ExecResult {
            exit_code: Some(0),
            stdout: payload.into(),
            stderr: String::new(),
            timed_out: false,
            redactions: Vec::new(),
        }
    }

    /// Executor that gates every execution on a shared watch flag and
    /// tracks concurrent + peak executions.
    #[derive(Clone)]
    struct GateExecutor {
        running: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
        gate: watch::Receiver<bool>,
    }

    impl ExecBackend for GateExecutor {
        fn exec(&self, _cmd: ExecCommand) -> BoxFuture<'static, Result<ExecResult, ExecError>> {
            let running = self.running.clone();
            let peak = self.peak.clone();
            let mut gate = self.gate.clone();
            Box::pin(async move {
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                // Returns immediately when the gate is already open.
                let _ = gate.wait_for(|open| *open).await;
                running.fetch_sub(1, Ordering::SeqCst);
                Ok(ok_result("gated"))
            })
        }
    }

    #[derive(Clone)]
    struct FailExecutor;

    impl ExecBackend for FailExecutor {
        fn exec(&self, _cmd: ExecCommand) -> BoxFuture<'static, Result<ExecResult, ExecError>> {
            Box::pin(async { Err(ExecError::Timeout) })
        }
    }

    async fn until(what: &str, cond: impl Fn() -> bool) {
        for _ in 0..500 {
            if cond() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("condition not reached within 5s: {what}");
    }

    async fn assert_eventually_closed(peer: &mut ServerPeer) {
        let mut frames = 0;
        loop {
            if peer.next_frame().await.is_none() {
                return;
            }
            frames += 1;
            assert!(frames < 100, "peer still receiving frames after bye");
        }
    }

    /// The in-process pair test (card acceptance): connect (handshake),
    /// observe a heartbeat, execute a command, receive the result, close
    /// with bye.
    #[tokio::test]
    async fn in_process_pair_connect_heartbeat_execute_result() {
        let running = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let (_gate_tx, gate_rx) = watch::channel(true); // gate open: exec runs through
        let executor = GateExecutor {
            running,
            peak,
            gate: gate_rx,
        };
        let endpoint = Arc::new(Endpoint::new("dev-box", Arc::new(executor)));

        let mut peer = endpoint.embed();
        let hello = peer
            .handshake(Some(Duration::from_millis(50)))
            .await
            .unwrap();
        assert_eq!(hello.endpoint_id, "dev-box");
        assert_eq!(hello.max_concurrent, DEFAULT_MAX_CONCURRENT as u32);

        // The heartbeat emitter ticks immediately after the handshake.
        let (endpoint_id, inflight) = peer.next_heartbeat().await.unwrap();
        assert_eq!(endpoint_id, "dev-box");
        assert_eq!(inflight, 0);

        let outcome = peer.execute(cmd(&["echo", "hi"])).await.unwrap();
        assert_eq!(outcome.unwrap(), ok_result("gated"));

        peer.bye().await.unwrap();
        assert_eventually_closed(&mut peer).await;
    }

    /// Disconnect (peer dropped mid-command) and reconnect: the endpoint
    /// is immediately usable, holds no poisoned state, and the orphaned
    /// command's permit is still respected (execution belongs to the
    /// executor, not the connection).
    #[tokio::test]
    async fn disconnect_reconnect_resumes_with_zero_state() {
        let (gate_tx, gate_rx) = watch::channel(false); // first command blocks
        let running = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let executor = GateExecutor {
            running: running.clone(),
            peak: peak.clone(),
            gate: gate_rx,
        };
        let endpoint =
            Arc::new(Endpoint::new("dev-box", Arc::new(executor)).with_max_concurrent(2));

        let mut peer = endpoint.embed();
        peer.handshake(None).await.unwrap();
        let orphan = tokio::spawn(async move { peer.execute(cmd(&["sleep", "10"])).await });
        until("first command starts executing", || {
            running.load(Ordering::SeqCst) == 1
        })
        .await;
        orphan.abort(); // drops the peer → connection closes mid-flight

        // Reconnect on the same endpoint: clean handshake, command works.
        let mut peer2 = endpoint.embed();
        peer2.handshake(None).await.unwrap();
        let second = tokio::spawn(async move { peer2.execute(cmd(&["echo", "again"])).await });
        until("second command starts executing", || {
            running.load(Ordering::SeqCst) == 2
        })
        .await;
        gate_tx.send(true).unwrap(); // release both gated executions

        let outcome = second.await.unwrap().unwrap().unwrap();
        assert_eq!(outcome.stdout, "gated");
        assert_eq!(peak.load(Ordering::SeqCst), 2); // cap held across the reconnect
    }

    /// Four parallel commands against a cap of two: exactly two execute
    /// concurrently (peak == 2), the rest wait for permits, all results
    /// come back.
    #[tokio::test]
    async fn concurrency_cap_enforced_under_parallel_commands() {
        let (gate_tx, gate_rx) = watch::channel(false);
        let running = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let executor = GateExecutor {
            running: running.clone(),
            peak: peak.clone(),
            gate: gate_rx,
        };
        let endpoint = Arc::new(Endpoint::new("capped", Arc::new(executor)).with_max_concurrent(2));

        // One connection per command: the cap must hold across connections.
        let mut peers: Vec<_> = (0..4).map(|_| endpoint.embed()).collect();
        for peer in &mut peers {
            peer.handshake(None).await.unwrap();
        }
        let handles: Vec<_> = peers
            .into_iter()
            .map(|mut peer| tokio::spawn(async move { peer.execute(cmd(&["work"])).await }))
            .collect();

        until("two commands start executing", || {
            running.load(Ordering::SeqCst) == 2
        })
        .await;
        // Give any over-cap execution ample time to (wrongly) start.
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            running.load(Ordering::SeqCst),
            2,
            "cap must hold: exactly two concurrent executions"
        );

        gate_tx.send(true).unwrap();
        for handle in handles {
            let outcome = handle.await.unwrap().unwrap().unwrap();
            assert_eq!(outcome.stdout, "gated");
        }
        assert_eq!(peak.load(Ordering::SeqCst), 2);
    }

    /// Executor failures flow back honestly as command errors — never as
    /// silent successes (constraint 7 spirit).
    #[tokio::test]
    async fn executor_error_flows_back_as_command_error() {
        let endpoint = Arc::new(Endpoint::new("failing", Arc::new(FailExecutor)));
        let mut peer = endpoint.embed();
        peer.handshake(None).await.unwrap();
        let outcome = peer.execute(cmd(&["boom"])).await.unwrap();
        let error = outcome.expect_err("executor error must flow back");
        assert_eq!(error.code, ErrorCode::Timeout);
    }

    /// A welcome with a wrong protocol version closes the connection.
    #[tokio::test]
    async fn version_mismatch_closes_connection() {
        let endpoint = Arc::new(Endpoint::new("vcheck", Arc::new(FailExecutor)));
        let mut peer = endpoint.embed();
        match peer.next_frame().await.unwrap() {
            EndpointFrame::Hello { .. } => {}
            other => panic!("expected hello, got {other:?}"),
        }
        peer.send(ServerFrame::Welcome {
            v: PROTOCOL_VERSION + 1,
            heartbeat_ms: None,
        })
        .await
        .unwrap();
        assert!(peer.next_frame().await.is_none(), "endpoint must close");
    }

    /// The heartbeat tap (additive hook) observes every beat the
    /// emitter successfully sends — identity, timestamp, in-flight count.
    #[tokio::test]
    async fn heartbeat_tap_observes_periodic_beats() {
        use std::sync::Mutex;

        let beats: Arc<Mutex<Vec<HeartbeatInfo>>> = Arc::new(Mutex::new(Vec::new()));
        let seen = beats.clone();
        let tap: HeartbeatTap = Arc::new(move |info| seen.lock().unwrap().push(info));
        let endpoint =
            Arc::new(Endpoint::new("tap-box", Arc::new(FailExecutor)).with_heartbeat_tap(tap));
        let mut peer = endpoint.embed();
        peer.handshake(Some(Duration::from_millis(20)))
            .await
            .unwrap();
        until("two taps observed", || beats.lock().unwrap().len() >= 2).await;
        let observed = beats.lock().unwrap().clone();
        assert!(
            observed.iter().all(|b| b.endpoint_id == "tap-box"),
            "every beat carries the endpoint id"
        );
        assert!(
            observed.iter().all(|b| b.ts_ms > 0),
            "every beat carries a wall-clock timestamp"
        );
        assert!(
            observed.iter().all(|b| b.inflight == 0),
            "idle endpoint reports zero in-flight"
        );
        peer.bye().await.unwrap();
    }

    /// Executor that counts executions (the dedupe assertions need it);
    /// optionally gates them so a duplicate can arrive mid-execution.
    #[derive(Clone)]
    struct CountingExecutor {
        calls: Arc<AtomicUsize>,
        gate: Option<watch::Receiver<bool>>,
    }

    impl CountingExecutor {
        fn plain() -> Self {
            Self {
                calls: Arc::new(AtomicUsize::new(0)),
                gate: None,
            }
        }

        fn gated(gate: watch::Receiver<bool>) -> Self {
            Self {
                calls: Arc::new(AtomicUsize::new(0)),
                gate: Some(gate),
            }
        }
    }

    impl ExecBackend for CountingExecutor {
        fn exec(&self, _cmd: ExecCommand) -> BoxFuture<'static, Result<ExecResult, ExecError>> {
            let calls = self.calls.clone();
            let mut gate = self.gate.clone();
            Box::pin(async move {
                if let Some(gate) = gate.as_mut() {
                    let _ = gate.wait_for(|open| *open).await;
                }
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(ok_result("once"))
            })
        }
    }

    async fn result_for(peer: &mut ServerPeer, id: uuid::Uuid) -> EndpointFrame {
        loop {
            let frame = peer.next_frame().await.expect("endpoint stays open");
            if frame.command_id() == Some(id) {
                return frame;
            }
        }
    }

    /// ADR-037: a duplicate dispatch of the same command id is answered
    /// from the recorded result — the command runs exactly once.
    #[tokio::test]
    async fn duplicate_command_id_executes_once() {
        let executor = CountingExecutor::plain();
        let calls = executor.calls.clone();
        let dir = std::env::temp_dir().join(format!("kian-endpoint-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let cache = crate::dedupe::ResultCache::load(
            dir.join("results.jsonl"),
            crate::dedupe::CacheOptions::default(),
        );
        let endpoint =
            Arc::new(Endpoint::new("dev-box", Arc::new(executor)).with_result_cache(cache));
        let mut peer = endpoint.embed();
        peer.handshake(None).await.unwrap();

        let id = uuid::Uuid::new_v4();
        peer.send(ServerFrame::Command {
            id,
            cmd: cmd(&["echo", "hi"]),
        })
        .await
        .unwrap();
        let first = result_for(&mut peer, id).await;
        peer.send(ServerFrame::Command {
            id,
            cmd: cmd(&["echo", "hi"]),
        })
        .await
        .unwrap();
        let second = result_for(&mut peer, id).await;

        assert_eq!(first, second, "both dispatches get the same recorded frame");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "a re-dispatched command id must not execute again"
        );
        peer.bye().await.unwrap();
    }

    /// ADR-037: a duplicate that arrives while the first execution is still
    /// running joins it — one execution, two result frames, and the
    /// connection keeps serving other frames meanwhile.
    #[tokio::test]
    async fn duplicate_while_running_joins_the_execution() {
        let (gate_tx, gate_rx) = watch::channel(false);
        let executor = CountingExecutor::gated(gate_rx);
        let calls = executor.calls.clone();
        let dir = std::env::temp_dir().join(format!("kian-endpoint-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let cache = crate::dedupe::ResultCache::load(
            dir.join("results.jsonl"),
            crate::dedupe::CacheOptions::default(),
        );
        let endpoint =
            Arc::new(Endpoint::new("dev-box", Arc::new(executor)).with_result_cache(cache));
        let mut peer = endpoint.embed();
        peer.handshake(None).await.unwrap();

        let id = uuid::Uuid::new_v4();
        peer.send(ServerFrame::Command {
            id,
            cmd: cmd(&["echo", "hi"]),
        })
        .await
        .unwrap();
        // The duplicate lands while the first execution is still gated.
        peer.send(ServerFrame::Command {
            id,
            cmd: cmd(&["echo", "hi"]),
        })
        .await
        .unwrap();
        gate_tx.send(true).unwrap();

        let first = result_for(&mut peer, id).await;
        let second = result_for(&mut peer, id).await;
        assert_eq!(first, second, "the duplicate receives the same frame");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the duplicate must join the running execution, not start another"
        );
        peer.bye().await.unwrap();
    }

    fn agent_cmd(prompt: &str) -> kian_core::agent::AgentCommand {
        kian_core::agent::AgentCommand {
            agent: "hermes".into(),
            prompt: prompt.into(),
            cwd: None,
            timeout_ms: Some(10_000),
            session_id: None,
            priority: 0,
        }
    }

    /// ADR-130: a cancel that arrives before its agent command still settles
    /// the run as cancelled (the tombstone answers it) and never reaches the
    /// adapter gate — this endpoint declares no agents, so a run that got
    /// past the tombstone would fail with a declaration error instead.
    #[tokio::test]
    async fn agent_cancel_before_the_command_settles_cancelled() {
        let executor = CountingExecutor::plain();
        let endpoint = Arc::new(Endpoint::new("dev-box", Arc::new(executor)));
        let mut peer = endpoint.embed();
        peer.handshake(None).await.unwrap();

        let id = uuid::Uuid::new_v4();
        peer.send(ServerFrame::AgentCancel { id }).await.unwrap();
        peer.send(ServerFrame::AgentCommandFrame {
            id,
            cmd: agent_cmd("hello"),
        })
        .await
        .unwrap();

        match result_for(&mut peer, id).await {
            EndpointFrame::AgentResultFrame { result, error, .. } => {
                assert!(error.is_none(), "unexpected error: {error:?}");
                let result = result.expect("a cancelled run still settles a result");
                assert!(result.cancelled);
                assert!(result.text.is_empty());
                assert!(!result.timed_out);
                assert_eq!(result.exit_code, None);
            }
            other => panic!("expected an agent result, got {other:?}"),
        }
        peer.bye().await.unwrap();
    }

    /// ADR-132: the run policy is evaluated before the adapter gate, so a
    /// refused command settles a typed result on a worker that declares
    /// nothing. An allowed command still reaches the gate and fails there —
    /// proof that the refusal was the policy, not the declaration check.
    #[tokio::test]
    async fn a_policy_refusal_settles_before_the_adapter_gate() {
        let executor = CountingExecutor::plain();
        let mut settings = crate::agent::AgentSettings::default();
        // Point hermes at a binary that cannot exist: if the policy did not
        // refuse first, the run would fail at spawn instead.
        settings
            .bins
            .insert("hermes".into(), "/nonexistent/kian-hermes".into());
        settings.policy = Some(crate::agent::RunPolicy {
            allow: vec![kian_core::agent::AgentKind::Claude],
            cwd_roots: Vec::new(),
            max_timeout_ms: None,
        });
        let endpoint = Arc::new(Endpoint::new("dev-box", Arc::new(executor)).with_agents(settings));
        let mut peer = endpoint.embed();
        peer.handshake(None).await.unwrap();

        let refused_id = uuid::Uuid::new_v4();
        peer.send(ServerFrame::AgentCommandFrame {
            id: refused_id,
            cmd: agent_cmd("hello"),
        })
        .await
        .unwrap();
        match result_for(&mut peer, refused_id).await {
            EndpointFrame::AgentResultFrame { result, error, .. } => {
                assert!(
                    error.is_none(),
                    "a refusal is a result, not an error: {error:?}"
                );
                let result = result.expect("a refusal settles a result");
                let refusal = result.refused.expect("the reason is typed");
                assert_eq!(
                    refusal.code,
                    kian_core::agent::AgentRefusalCode::AgentNotAllowed
                );
                assert!(result.text.is_empty());
                assert!(!result.timed_out);
                assert!(!result.partial);
                assert!(!result.cancelled);
                assert_eq!(result.exit_code, None);
                assert!(result.stderr_tail.is_none());
            }
            other => panic!("expected an agent result, got {other:?}"),
        }

        // The same command re-dispatched under the same id answers from the
        // recorded result and still never launches anything.
        peer.send(ServerFrame::AgentCommandFrame {
            id: refused_id,
            cmd: agent_cmd("hello"),
        })
        .await
        .unwrap();
        match result_for(&mut peer, refused_id).await {
            EndpointFrame::AgentResultFrame { result, error, .. } => {
                assert!(error.is_none());
                let refusal = result.unwrap().refused.expect("the refusal is recorded");
                assert_eq!(
                    refusal.code,
                    kian_core::agent::AgentRefusalCode::AgentNotAllowed
                );
            }
            other => panic!("expected an agent result, got {other:?}"),
        }
        peer.bye().await.unwrap();
    }

    /// ADR-130: the tombstone is idempotent and bounded — a second cancel
    /// for the same id is a no-op, and expired entries are pruned.
    #[tokio::test]
    async fn early_cancel_tombstones_are_idempotent_and_pruned() {
        let executor = CountingExecutor::plain();
        let endpoint = Arc::new(Endpoint::new("dev-box", Arc::new(executor)));

        let id = uuid::Uuid::new_v4();
        endpoint.remember_early_cancel(id);
        endpoint.remember_early_cancel(id);
        assert_eq!(
            endpoint.early_cancels.lock().unwrap().len(),
            1,
            "a repeated id is one tombstone"
        );
        assert!(endpoint.take_early_cancel(id), "first claim wins");
        assert!(
            !endpoint.take_early_cancel(id),
            "the claim is consumed once"
        );

        let fresh = uuid::Uuid::new_v4();
        endpoint.remember_early_cancel(fresh);
        let now = std::time::Instant::now();
        // Tombstones are appended in time order, so an expired one is at the
        // front; backdate one and prove only that entry is dropped.
        endpoint.early_cancels.lock().unwrap().push_front((
            uuid::Uuid::new_v4(),
            now - super::EARLY_CANCEL_TTL - Duration::from_secs(1),
        ));
        endpoint.prune_early_cancels(now);
        assert!(
            endpoint.take_early_cancel(fresh),
            "the fresh tombstone survives"
        );
        assert!(
            endpoint.early_cancels.lock().unwrap().is_empty(),
            "the expired tombstone is dropped and the fresh one is consumed"
        );
    }
}
