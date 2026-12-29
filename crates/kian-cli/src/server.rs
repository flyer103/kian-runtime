//! Server assembly and the iron-rule boundary.
//!
//! [`Server`] owns everything the HTTP layer must NOT touch directly:
//! the plugin `Ctx` activations (via their [`Disposer`]), the sqlite
//! [`EventStore`], and the execution [`Engine`]. It deliberately sits
//! *behind* the [`ControlPlane`] trait implemented here: `api` handlers
//! can only write the inbox and read projections/events through it
//! (AGENTS.md constraint 9 — the layered iron rule).
//!
//! Startup order is load-bearing:
//! 1. load + validate `kian.yaml` (fail-closed),
//! 2. activate plugins (`kian_plugins![...]`) and resolve the loop,
//! 3. open the event store,
//! 4. build the engine,
//! 5. **run the inbox rebuild** so NoLostWork holds across restarts
//!    (constraint 6) before the listener accepts traffic.

use std::sync::Arc;

use futures::future::BoxFuture;
use kian_core::events::{Event, EventKind};
use kian_core::model::{Budgets, SessionId};
use kian_core::state::SessionState;
use kian_exec::ExecStore;
use kian_llm::provider::OpenAiCompatConfig;
use kian_loop::react::{ReActConfig, ReActLoop};
use kian_orchestrator::recovery::PolicyTable;
use kian_orchestrator::{BudgetOutcome, Engine, EngineConfig, EngineError, InterruptOutcome};
use kian_plugin::{Ctx as PluginCtx, Disposer, PluginError};
use kian_store::EventStore;

use crate::api::{
    BudgetWireOutcome, ConfirmWireOutcome, ControlError, ControlPlane, EventStreamMetrics,
    JobStatusError, PendingView,
};
use crate::bundle::{BundleRuntime, WorkerBoardError};
use crate::config::ServeConfig;
use crate::host::HostChannels;
use crate::memory::{MemoryAssembly, MemoryLoopDriver, render_transcript};
use crate::ops::{
    DreamAdmitReceipt, MemoryRotateReceipt, MockSendReceipt, OpsError, OpsPlane, ResetReceipt,
    WakeReceipt,
};
use crate::plugins::{LocalToolsPlugin, OpenAiCompatPlugin, ReActPlugin, RemoteExecPlugin};
use crate::superagent::ServeLoopDriver;
use crate::webhook::{WebhookError, WebhookLimits, WebhookPlane};
use crate::worker_release::ReleaseWorkerReceipt;

#[path = "job_metrics.rs"]
mod job_metrics;

/// Everything assembling `kian serve` can fail with. All of them refuse
/// to start — none degrade to defaults.
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    #[error("config: {0}")]
    Config(#[from] crate::config::ConfigError),
    #[error("plugins: {0}")]
    Plugin(#[from] PluginError),
    #[error("assembly: {0}")]
    Assembly(String),
    #[error("store: {0}")]
    Store(#[from] kian_store::StoreError),
    #[error("engine: {0}")]
    Engine(#[from] EngineError),
}

/// The assembled single-machine server.
pub struct Server {
    engine: Arc<Engine<crate::superagent::SharedLoopDriver>>,
    store: EventStore,
    /// The config-declared default agent budgets pinned into every
    /// `session/created` this server creates (ADR-055): the projection's
    /// authoritative base, replayable from the stream alone.
    default_budgets: Budgets,
    /// The normalized config price book used by the read-only job-status
    /// projection. Pricing is deployment config, never event state.
    job_price_book: Option<crate::pricing::PriceBook>,
    sse_poll_ms: u64,
    /// Recovery-sweep period. Equals `drain.heartbeat_interval_ms`;
    /// see [`Server::serve`] for the documented bound.
    recovery_tick_ms: u64,
    /// The shared pg pool under postgres mode: the wake-transport
    /// listener's dedicated connection is checked out of this pool in
    /// [`Server::serve`]. `None` under sqlite (no transport — the
    /// in-process wake registry is the whole story).
    pg_pool: Option<sqlx::postgres::PgPool>,
    /// The assembled bundle runtime (present iff the `superagent:`
    /// section is configured): mock channels, metrics surfaces, the
    /// webhook hand-off. The kernel names no bundle type -
    /// [`BundleRuntime`] is the only surface it keeps (ADR-109).
    bundle: Option<Arc<dyn BundleRuntime>>,
    /// The assembled agent-memory plan (present iff a `memory:`
    /// section is configured): the scope, the caps and the shared
    /// dream driver the `memory_dream` ops method and the `memory`
    /// metrics fragment read.
    memory: Option<Arc<MemoryAssembly>>,
    /// The assembled project-instructions plan (ADR-137): present unless
    /// `instructions.enabled` is false. Discovery runs at every **new**
    /// session's creation, before the memory index, and admits nothing
    /// until a file is discovered.
    instructions: Option<Arc<crate::instructions::InstructionsPlan>>,
    /// ADR-038: the session bootstrap installed by the internal creators
    /// (resident boot, worker spawn, cron dispatch): the project
    /// instructions row, then the memory index. `None` only when neither
    /// is configured — every creator then runs byte-identically.
    session_bootstrap: Option<Arc<dyn kian_core::seams::SessionBootstrap>>,
    /// The webhook receiver secret (present iff a `type: github`
    /// channel is configured — the route is configured). Env-only:
    /// `KIAN_GITHUB_WEBHOOK_SECRET`, fail-closed at assembly.
    webhook_secret: Option<String>,
    /// The receiver limits from the (single) github section.
    webhook_limits: WebhookLimits,
    /// This assembly's recorded startup sequence (the test hook).
    startup_order: crate::superagent::StartupOrder,
    /// The snapshot maintenance plan (READ-MODEL §9, P1): present iff
    /// `read_model.snapshots.enabled`. [`Server::serve`] spawns its
    /// ticker — the builder runs outside every drain, under a
    /// per-session maintenance lease.
    snapshot_maintenance: Option<SnapshotMaintenance>,
    /// The view maintenance plan (READ-MODEL §6/§9, P2a): present iff
    /// `read_model.views.enabled`. [`Server::serve`] spawns its ticker
    /// — the rebuilder runs outside every drain under the `views:all`
    /// maintenance lease.
    views_maintenance: Option<ViewsMaintenance>,
    /// The artifact retention plan (ADR-056, ADR-059, P3b): present iff
    /// the `artifacts:` section is configured. [`Server::serve`] spawns
    /// its GC ticker — strict mtime retention, outside every drain, and
    /// never a failure path for a request (a reclaimed blob only
    /// degrades an old result's fidelity; replay keeps the preview).
    artifact_maintenance: Option<ArtifactMaintenance>,
    /// The off-peak deferral plan (ADR-060): present iff the defer:
    /// section is configured. serve arms the due-wake ticker and the cron
    /// planner only then; absent refuses API defer requests, forbids a
    /// cron schedule declaring defer: off_peak at load time, and changes
    /// no admission bytes.
    defer: Option<DeferRuntime>,
    /// The child inactivity maintenance plan (MULTIAGENT-MODEL §5.3:587,
    /// plan pin P5): present iff the superagent bundle configures
    /// `superagent.multiagent` limits. [`Server::serve`] spawns its
    /// ticker — interrupt-only, outside every drain; absent arms no
    /// timer at all (M8: feature-off changes nothing).
    child_timeout_maintenance: Option<ChildTimeoutMaintenance>,
    /// ADR-040 phase 2: the runtime rotation planner (None = the Router
    /// does not rotate between restarts).
    resident_rotation: Option<Arc<crate::rotation::RuntimeRotation>>,
    /// The worker binding release plan (ADR-035): present iff worker
    /// binding is configured (an `endpoints:`/`workers:` section opens
    /// the durable command queue). The `release_worker` ops method needs
    /// the queue gate; [`Server::serve`] arms the reclaim ticker only
    /// when `after_ms > 0` (feature-off arms no timer).
    worker_release: Option<WorkerReleaseMaintenance>,
    /// Whether observability reads on this server (/metrics aggregates)
    /// may consult fresh materialized views (READ-MODEL §6; a disabled
    /// gate hides every view).
    views_enabled: bool,
    /// The fan-in event-stream metrics (READ-MODEL §4.2, P3): the
    /// shared counters the `/metrics` `event_stream` fragment reports
    /// and every open `GET /events` connection bumps.
    event_stream: Arc<EventStreamMetrics>,
    /// Whether `GET /events` (the fan-in stream) is mounted —
    /// `api.event_stream.enabled`, default true. Disabled mounts no
    /// route: the path 404s.
    event_stream_enabled: bool,
    /// `confirmation.ttl_ms` (CONFIRMATION-MODEL §8): 0 = no expiry. The
    /// TTL is a liveness overlay computed at read/answer time — never
    /// stored.
    confirmation_ttl_ms: u64,
    /// Keeps the plugin-registered services alive for the server's
    /// lifetime; dropping it would unregister them (disposer).
    _plugin_disposer: Disposer,
    /// The mounted sidecars (PLUGIN-SPEC §13.1, P3b): the runners (one
    /// process per instance, for the server lifetime — R11) and their
    /// handler registrations. `None` (the `sidecars:` section absent)
    /// mounts nothing and changes nothing — byte-identical (§13.3).
    /// Dropping it stops every runner (`bye`, bounded grace, group
    /// kill — §7.5).
    sidecars: Option<crate::sidecars::SidecarMount>,
    /// Port (a′) — the API-borne `admit/pre` observation (PLUGIN-SPEC
    /// §4 row (a′), observe-only by construction at `origin:"api"`):
    /// the bus `submit`/`queue`/`steer` consult before
    /// `engine.admit`. A stop answered here is discarded by the bus
    /// (§3.4.3 — no refusal wire exists); only the observation lands.
    hooks: kian_plugin::hooks::HookBus,
}

/// The serve-side snapshot builder plan (READ-MODEL §5/§9).
#[derive(Clone)]
struct SnapshotMaintenance {
    build: kian_orchestrator::SnapshotBuildConfig,
    interval_ms: u64,
    holder: String,
}

/// The serve-side view rebuilder plan (READ-MODEL §6/§9, P2a).
/// `board_enabled` (R17 C4, pin P3-1) is the conjunction
/// `superagent.board.enabled && read_model.views.enabled` — the
/// machinery switch already gated the plan's existence, so this field
/// only composes the two; the task-board arm of the rebuild publishes
/// nothing while it is false.
#[derive(Clone)]
struct ViewsMaintenance {
    interval_ms: u64,
    holder: String,
    board_enabled: bool,
}

/// The serve-side artifact retention plan (ADR-056, ADR-059, P3b):
/// present iff the `artifacts:` section is configured. GC runs on its
/// own ticker, outside every drain; the read path never depends on it.
#[derive(Clone)]
struct ArtifactMaintenance {
    store: Arc<kian_store::ArtifactStore>,
    interval_ms: u64,
    max_bytes: u64,
    retention_days: u64,
}

/// The serve-side off-peak deferral plan (ADR-060): present iff the
/// defer: section is configured. The calendar is a pure read; correctness
/// never depends on the sweep — a durable row's eligible_at is the hard
/// gate and the ticker only shortens the wait.
#[derive(Clone)]
struct DeferRuntime {
    calendar: crate::defer::DeferCalendar,
    sweep_interval_ms: u64,
}

/// The serve-side child inactivity plan (MULTIAGENT-MODEL §5.3, pin
/// P5): the walk root (the resident Router session) and the delegation
/// bounds. [`Server::serve`] derives the tick period from
/// `child_timeout_ms` (a quarter of the bound, clamped to [1s, 60s]).
#[derive(Clone)]
struct ChildTimeoutMaintenance {
    root: Arc<kian_superagent::ResidentBinding>,
    limits: kian_superagent::MultiagentLimits,
}

/// The serve-side worker release plan (ADR-035): the durable command
/// queue (the "machine still working" gate) and the reclaim grace. A
/// zero grace disables only the automatic reclaim; the explicit
/// `release_worker` verb stays available.
#[derive(Clone)]
struct WorkerReleaseMaintenance {
    exec_store: ExecStore,
    after_ms: u64,
}

/// ADR-100: reconcile the host's channel contribution with the declared
/// channels, fail-closed in every direction.
///
/// * every declared extension type must be claimed (the kernel host claims
///   none, so the kernel binary refuses an extension type at startup);
/// * a host may not shadow an in-tree adapter type;
/// * every contributed adapter must be declared, so routing, consumers and the
///   untrusted set have a configured name to hang on.
fn claim_host_channels(
    superagent: Option<&crate::config::SuperAgentConfig>,
    contribution: crate::host::ChannelContribution,
) -> Result<HostChannels, ServeError> {
    let Some(sa) = superagent else {
        if contribution.adapters.is_empty() {
            return Ok(HostChannels::default());
        }
        return Err(ServeError::Assembly(
            "the extension host contributes channels but the config has no `superagent:` section (channels are a super-agent bundle capability)".into(),
        ));
    };
    for (name, channel) in &sa.channels {
        let extension_type =
            !crate::config::KNOWN_CHANNEL_TYPES.contains(&channel.channel_type.as_str());
        if contribution.adapters.contains_key(name) {
            if !extension_type {
                return Err(ServeError::Assembly(format!(
                    "the extension host contributes channel `{name}`, which the config declares as in-tree type `{}` (a host may not shadow an in-tree adapter)",
                    channel.channel_type
                )));
            }
        } else if extension_type {
            return Err(ServeError::Assembly(format!(
                "superagent.channels `{name}` declares extension type `{}` but the extension host does not provide it (the kernel binary claims no extension channel types)",
                channel.channel_type
            )));
        }
    }
    for name in contribution.adapters.keys() {
        if !sa.channels.contains_key(name) {
            return Err(ServeError::Assembly(format!(
                "the extension host contributes channel `{name}` but `superagent.channels` does not declare it (a channel is configured before it is mounted)"
            )));
        }
    }
    // ADR-103: an extension channel type may only carry the answer surface
    // when its host declares the type answer-capable. The kernel knows its own
    // types; everything else is the host's statement to make.
    for name in &sa.confirm_answers.channels {
        let Some(channel) = sa.channels.get(name) else {
            // Config validation already rejects an undeclared answer channel.
            continue;
        };
        let extension_type =
            !crate::config::KNOWN_CHANNEL_TYPES.contains(&channel.channel_type.as_str());
        if extension_type && !contribution.answer_types.contains(&channel.channel_type) {
            return Err(ServeError::Assembly(format!(
                "superagent.confirm_answers references channel `{name}` of extension type `{}`, but the extension host does not declare it answer-capable",
                channel.channel_type
            )));
        }
    }
    Ok(HostChannels {
        adapters: contribution.adapters,
        trusted: contribution.trusted,
        voice: contribution.voice,
    })
}

impl Server {
    /// Full assembly from a config file (fail-closed on every step).
    pub async fn from_config_file(
        path: impl AsRef<std::path::Path>,
    ) -> Result<(Self, ServeConfig), ServeError> {
        let config = ServeConfig::load(path)?;
        let server = Self::from_config(config.clone()).await?;
        Ok((server, config))
    }

    /// Full assembly from an already-loaded config.
    ///
    /// Startup order is load-bearing: config → providers →
    /// plugins → store → engine → **inbox rebuild** → superagent
    /// services (registry rebuild, subscription consumers, watchdog) →
    /// the caller binds the listener. The subscription engine is never
    /// started before `startup_rebuild` returned (asserted by
    /// `tests/superagent_serve.rs` via [`Server::startup_order`]).
    pub async fn from_config(config: ServeConfig) -> Result<Self, ServeError> {
        Self::from_config_with(config, Arc::new(crate::host::KernelHost)).await
    }

    /// Full assembly with an out-of-tree extension host (ADR-098).
    ///
    /// The host contributes tool providers before the single tool slot is
    /// built; the mounted tool list of every compiled agent is derived from
    /// their schemas, so a contributed tool is always reachable. Every other
    /// step is identical to [`Self::from_config`], which is this function with
    /// [`crate::host::KernelHost`].
    pub async fn from_config_with(
        config: ServeConfig,
        host: Arc<dyn crate::host::ExtensionHost>,
    ) -> Result<Self, ServeError> {
        // ADR-098: the host's schemas drive the mounted tool list, so a host
        // cannot advertise a tool the loop may not call.
        let mut config = config;
        let host_tools = host.tools(&config)?;
        let mut extension_tools = Vec::new();
        for tools in &host_tools {
            for schema in tools.schemas() {
                if !extension_tools.contains(&schema.name) {
                    extension_tools.push(schema.name);
                }
            }
        }
        config.extension_tools = extension_tools;
        // ADR-100: the host's channel adapters are claimed below, once the
        // super-agent section is in hand (every contributed name must be
        // declared there).
        let host_channels = host.channels(&config)?;

        // ADR-105: a host may own the drain through the narrow port. A
        // session has exactly one driver, so the contribution and the
        // built-in bundle are mutually exclusive — never a silent preference.
        let host_loop = host.loop_driver(&config)?;
        if host_loop.is_some() && config.superagent.is_some() {
            return Err(ServeError::Assembly(
                concat!(
                    "the extension host contributes an external loop driver, but the ",
                    "config declares the `superagent:` bundle — a session has exactly ",
                    "one driver; remove the section or the host contribution"
                )
                .into(),
            ));
        }

        // The startup-order log for THIS assembly (test hook).
        let startup_order = crate::superagent::new_startup_order();

        // -- 1. providers: resolve secrets from the environment ----------
        // (fail-closed: a configured provider without its key refuses to
        // start; secrets never live in kian.yaml)
        let mut providers = Vec::new();
        for (name, pcfg) in &config.providers {
            let api_key = std::env::var(&pcfg.api_key_env).map_err(|_| {
                ServeError::Assembly(format!(
                    "provider `{name}`: environment variable `{}` (api key) is not set",
                    pcfg.api_key_env
                ))
            })?;
            providers.push(OpenAiCompatConfig {
                name: name.clone(),
                base_url: pcfg.base_url.clone(),
                api_key,
                chat_completions_path: pcfg.chat_completions_path.clone(),
                connect_timeout_ms: pcfg.connect_timeout_ms,
                idle_timeout_ms: pcfg.idle_timeout_ms,
                max_request_bytes: pcfg.max_request_bytes,
            });
        }

        // -- 2. plugin activation (ADR-004: static, compile-time) --------
        let policy = Arc::new(config.policy()?.table());
        let superagent_cfg = config.superagent.as_ref();
        let host_channels = claim_host_channels(superagent_cfg, host_channels)?;
        let has_remote = !config.endpoints.is_empty() || config.workers.is_some();

        // The exec store opens before activation (plugin apply is sync).
        // one server, one database — under `event_store: postgres`
        // the event store and the exec store share ONE pg pool, opened
        // here before either adopts it. The URL is env-only (the
        // secrets rule); config validation already refused the default
        // drain.holder for postgres (condition (c)).
        let pg_pool = if config.storage.is_postgres() {
            let url_env = &config
                .storage
                .postgres
                .as_ref()
                .expect("validated: postgres mode requires the section")
                .url_env;
            let url = std::env::var(url_env)
                .ok()
                .filter(|v| !v.trim().is_empty())
                .ok_or_else(|| {
                    ServeError::Assembly(format!(
                        "storage.event_store: postgres but environment variable `{url_env}` \
                         (the database URL) is not set — URLs are env-only, never a config value"
                    ))
                })?;
            let pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(16)
                .connect(&url)
                .await
                .map_err(|e| ServeError::Assembly(format!("postgres pool ({url_env}): {e}")))?;
            Some(pool)
        } else {
            None
        };
        let exec_store = if has_remote {
            let store = match pg_pool.as_ref() {
                Some(pool) => ExecStore::from_pg_pool(pool.clone())
                    .await
                    .map_err(|e| ServeError::Assembly(format!("exec store: {e}")))?,
                None => ExecStore::open(&config.storage.sqlite)
                    .await
                    .map_err(|e| ServeError::Assembly(format!("exec store: {e}")))?,
            };
            Some(store)
        } else {
            None
        };

        let mut ctx = PluginCtx::new();
        // The hook bus (PLUGIN-SPEC §1/§4): one instance for the whole
        // process, created before the plugins activate so the loop
        // plugins can resolve it and mount their ports (§13.1: "the
        // bus registers its ports when the driver/wrapper is
        // constructed"). The same instance is the Server's port (a)
        // and carries the §8/§9 sidecar runtime, installed after the
        // inbox rebuild.
        let hooks = kian_plugin::hooks::HookBus::new();
        let _bus_provide = ctx
            .provide::<kian_plugin::hooks::HookBus>(Arc::new(hooks.clone()))
            .map_err(|e| ServeError::Assembly(format!("hook bus provide: {e}")))?;
        // the exec secret hygiene pair, built once and shared
        // by the local tool surface and the remote-exec queue:
        //
        // - the redactor's known values are the *configured* secrets —
        //   every env name kian.yaml itself names (provider keys, the
        //   github send token + webhook secret, lark credentials, the
        //   postgres URL) plus operator-listed extras. Unset names are
        //   skipped by the redactor itself.
        // - the env policy is fail-closed on an unknown mode; the
        //   default (`inherit`) keeps today's behavior.
        let mut secret_env_names: Vec<String> = config
            .providers
            .values()
            .map(|p| p.api_key_env.clone())
            .collect();
        secret_env_names.push("KIAN_GITHUB_TOKEN".into());
        secret_env_names.push("KIAN_GITHUB_WEBHOOK_SECRET".into());
        secret_env_names.extend(host.secret_env_names(&config));
        if let Some(pg) = config.storage.postgres.as_ref() {
            secret_env_names.push(pg.url_env.clone());
        }
        secret_env_names.extend(config.tools.exec_redact.env_names.clone());
        let exec_redactor = if config.tools.exec_redact.enabled {
            kian_core::secrets::SecretRedactor::from_env_names(&secret_env_names)
        } else {
            // Explicit config opt-out: fully disabled (no patterns).
            kian_core::secrets::SecretRedactor::default()
        };
        // The memory redactor (kian-91, review M-1): note text passes
        // the secret redactor before append. It shares the exec
        // redactor's configured secret names but is NOT bound to the
        // exec opt-out — that config is about byte-exact exec OUTPUT;
        // memory notes are durable claims, so pattern scanning stays on
        // (the safe default for a surface with no configured names).
        let memory_redactor = kian_core::secrets::SecretRedactor::from_env_names(&secret_env_names);
        let exec_env_policy = config
            .tools
            .exec_env
            .to_policy()
            .map_err(ServeError::Config)?;
        // ADR-056 (P2): the artifact runtime — absent `artifacts:` section =
        // spill off, and the assembled tool set stays byte-identical.
        // ADR-059 (P3b): the same section arms the serve-side retention
        // ticker, so a long-running server reclaims by its configured
        // bounds without an operator command.
        let (artifact_store, artifact_runtime, artifact_maintenance) =
            match config.artifacts.as_ref() {
                Some(artifacts) => {
                    let dir = artifacts
                        .resolve_dir(&config.storage)
                        .map_err(|e| ServeError::Assembly(format!("artifacts: {e}")))?;
                    let store = Arc::new(kian_store::ArtifactStore::open(dir).map_err(|e| {
                        ServeError::Assembly(format!("artifacts: open store: {e}"))
                    })?);
                    let runtime = kian_orchestrator::ArtifactRuntime::new(
                        (*store).clone(),
                        artifacts.inline_max_bytes,
                    );
                    let maintenance = ArtifactMaintenance {
                        store: Arc::clone(&store),
                        interval_ms: artifacts.gc.interval_ms,
                        max_bytes: artifacts.gc.max_bytes,
                        retention_days: artifacts.gc.retention_days,
                    };
                    (Some(store), Some(runtime), Some(maintenance))
                }
                None => (None, None, None),
            };
        // ADR-060: the off-peak planner. Absent defer: section = deferral
        // off: API defer requests are refused (-32602), a cron schedule may
        // not declare defer: off_peak (load-time error), and no due-wake
        // ticker is armed.
        let defer_runtime = match config.defer.as_ref() {
            Some(defer) => {
                let book = Arc::new(
                    config
                        .price_book()
                        .map_err(|e| ServeError::Assembly(format!("defer: price book: {e}")))?,
                );
                Some(DeferRuntime {
                    calendar: defer.calendar(book),
                    sweep_interval_ms: defer.sweep_interval_ms,
                })
            }
            None => None,
        };
        // Bundle-edge tools mounted beside the local tools. ADR-056: the
        // artifact reader when spill is on. ADR-098: the tools the extension
        // host contributes (an out-of-tree host reads its own config entries).
        // ADR-104: the media tools are host-contributed too. They need the
        // content-addressed store the spill path built, so they arrive through
        // the dedicated `media` contribution rather than `tools`. ADR-062
        // (P5b): the provider is kept beside the mounted one so the
        // channel-edge processor can call the same OCR/ASR surface the model
        // can call.
        let mut media_tools_ref: Option<Arc<dyn kian_core::seams::ToolProvider>> = None;
        let mut bundle_tools: Vec<Arc<dyn kian_core::seams::ToolProvider>> = Vec::new();
        if let Some(store) = artifact_store.as_ref() {
            bundle_tools.push(Arc::new(crate::artifacts::ArtifactReadTool::new(
                Arc::clone(store),
            )));
        }
        bundle_tools.extend(host_tools);
        // ADR-104: the host mounts its media tools provider against the store
        // assembled above; the provider's schemas join the agent tool list
        // exactly like the kernel's own `media:` mount did.
        let host_media = match artifact_store.as_ref() {
            Some(store) => host.media(&config, Arc::clone(store))?,
            None => None,
        };
        // ADR-104: `media:` is a claim on a provider the kernel does not ship.
        // A process whose host supplies none (the kernel binary) cannot honor
        // it, so assembly refuses rather than silently serving without the
        // media edge the block promised.
        if config.media.is_some() {
            if artifact_store.is_none() {
                return Err(ServeError::Assembly(
                    "media: is configured but the config has no `artifacts:` section: the media provider stores its blobs in the artifact store".into(),
                ));
            }
            if host_media.is_none() {
                return Err(ServeError::Assembly(
                    "media: is configured but no media tools provider was contributed — the kernel binary ships none; serve through an extension host that implements ExtensionHost::media, or remove the block".into(),
                ));
            }
        }
        if let Some(media_tools) = host_media {
            for schema in media_tools.schemas() {
                if !config.extension_tools.contains(&schema.name) {
                    config.extension_tools.push(schema.name);
                }
            }
            bundle_tools.push(Arc::clone(&media_tools));
            media_tools_ref = Some(media_tools);
        }
        let mut plugins = kian_plugin::kian_plugins![
            OpenAiCompatPlugin { providers },
            LocalToolsPlugin {
                root: config.tools.root.clone().into(),
                exec_timeout_ms: config.tools.exec_timeout_ms,
                env_policy: exec_env_policy,
                redactor: exec_redactor.clone(),
                extras: bundle_tools,
            },
        ];
        // ADR-062 (P5b): the channel-edge media processor shares the media
        // tools and the artifact store assembled above. Absent `media:` =
        // None, and every channel pump keeps its exact bytes.
        let media_edge = match (media_tools_ref.as_ref(), artifact_store.as_ref()) {
            (Some(tools), Some(store)) => Some(Arc::new(crate::media_edge::MediaEdge::new(
                Arc::clone(tools),
                Arc::clone(store),
            ))),
            _ => None,
        };
        // ADR-035: the release path (ops verb + reclaim tick) reads the
        // same durable queue to gate on live command rows, so keep one
        // clone before the remote-exec plugin takes ownership.
        let release_exec_store = exec_store.clone();
        if let Some(store) = exec_store {
            plugins.register(RemoteExecPlugin {
                store,
                endpoints: config.endpoints.clone(),
                workers: config.workers.clone(),
                holder: config.drain.holder.clone(),
                redactor: exec_redactor,
            });
        }
        // The event store opens before activation too: the
        // completion bridge (inside the superagent plugin) reads
        // session projections and committed `tool/call` events.
        let store = match pg_pool.as_ref() {
            Some(pool) => EventStore::from_pg_pool(pool.clone()).await?,
            None => EventStore::open(&config.storage.sqlite).await?,
        };
        // ADR-113: the extension host owns the reference bundle assembly; the
        // kernel refuses a superagent: section that no host assembles.
        let rearm_store = store.clone();
        let rotation_stream: Arc<crate::bundle::RotationStreamFn> = Arc::new(move |session| {
            Box::pin(crate::rotation::resident_stream(
                rearm_store.clone(),
                session,
            ))
        });
        let mut bundle: Option<Box<dyn crate::bundle::BundleAssembly>> = if superagent_cfg.is_some()
        {
            // ADR-119: the harness mounts are the host's contribution; the
            // kernel keeps the grammar, the selection and the marker bytes.
            let host_harnesses = host.harnesses(&config, &hooks)?;
            host.assemble(crate::bundle::BundleSeamInput {
                config: &config,
                store: &store,
                artifact_store: artifact_store.as_ref(),
                media_edge: media_edge.as_ref(),
                hooks: &hooks,
                startup_order: &startup_order,
                channels: &host_channels,
                redactor: &memory_redactor,
                plugins: &mut plugins,
                ctx: &mut ctx,
                rotation_stream: &rotation_stream,
                harnesses: Some(&host_harnesses),
            })
            .await?
        } else {
            None
        };
        if superagent_cfg.is_some() && bundle.is_none() {
            return Err(ServeError::Assembly(
                "the config declares the superagent: bundle but the extension host supplies no bundle assembly".into(),
            ));
        }
        if superagent_cfg.is_none() {
            // built-in mode: exactly the loop plugin.
            plugins.register(ReActPlugin {
                agent: config.agent_def(),
                policy: Arc::clone(&policy) as Arc<PolicyTable>,
                config: ReActConfig {
                    slot: kian_core::model::SlotName(config.drain.slot.clone()),
                    max_iterations: config.drain.max_iterations,
                    budget_scope: kian_loop::BudgetScope::Lifetime,
                    vision: kian_loop::VisionBudget::default(),
                    max_request_bytes: config.request_byte_bounds(),
                    permissions: config.agent.permissions.clone(),
                },
                gate: config.agent.evidence_gate.clone(),
            });
        }
        // ADR-107: the host may register an assembly plugin (a capability
        // bundle's contribution) between the kernel's own registrations and
        // activation. The kernel's host contributes none. The handle sees the
        // same registry and store the in-tree assembly uses.
        host.contribute(&mut crate::host::AssemblyContext {
            config: &config,
            ctx: &mut ctx,
            plugins: &mut plugins,
            store: &store,
        })?;
        let plugin_disposer = plugins.activate(&mut ctx)?;

        // -- 3. driver resolution -----------------------------------------
        let mut driver: Arc<ServeLoopDriver> = if let Some(b) = bundle.as_ref() {
            Arc::new(ServeLoopDriver::Host(b.driver(&ctx)?))
        } else if let Some(external) = host_loop {
            // ADR-105: the host owns the drain; the engine keeps every
            // semantic around it (fencing, end write, recovery).
            Arc::new(ServeLoopDriver::External(Arc::new(
                kian_orchestrator::ExtensionLoop::new(external),
            )))
        } else {
            let loop_ = ctx
                .resolve::<ReActLoop>()
                .ok_or_else(|| ServeError::Assembly("react-loop plugin did not register".into()))?;
            Arc::new(ServeLoopDriver::Plain(loop_))
        };
        // The memory assembly (a `memory:` section): ordinary sessions
        // keep the exact plain-loop handle above — the router only
        // adds the dream side for streams carrying a dream request
        // (config-gated; with no section the driver is untouched).
        let memory = match &config.memory {
            Some(section) => {
                let dream = build_dream_driver(
                    &config,
                    section,
                    &ctx,
                    Arc::clone(&policy),
                    memory_redactor.clone(),
                    store.clone(),
                )?;
                let caps = section.dreamer.caps();
                let scope = section.scope.clone();
                // P2 (kian-101): `memory.session` configures
                // creation-time injection. Absent = injection off (the
                // plan is None, sessions byte-identical, I9). The uuid
                // shape was validated; the parse here is the same
                // fail-closed rule, never a silent skip.
                let inject = match &section.session {
                    Some(session) => {
                        let source = kian_core::model::SessionId(
                            uuid::Uuid::parse_str(session).map_err(|_| {
                                ServeError::Assembly(format!(
                                    "memory.session `{session}` is not a uuid \
                                     (the source memory session)"
                                ))
                            })?,
                        );
                        let caps = section
                            .inject
                            .as_ref()
                            .map_or_else(kian_memory::MemoryIndexConfig::default, |i| i.caps());
                        Some(crate::memory::InjectPlan::new(
                            source,
                            caps,
                            memory_redactor.clone(),
                        ))
                    }
                    None => None,
                };
                let assembly =
                    Arc::new(MemoryAssembly::new(scope, caps, Arc::clone(&dream), inject));
                // ADR-038: the memory driver wraps whichever assembly is
                // in force — the built-in plain loop or the super-agent
                // three-way driver. Dream sessions still route to the
                // dream driver; everything else is unchanged.
                let inner: Arc<
                    dyn kian_core::seams::LoopDriver<Ctx = kian_orchestrator::DrainCtx>,
                > = match driver.as_ref() {
                    ServeLoopDriver::Plain(plain) => Arc::clone(plain)
                        as Arc<dyn kian_core::seams::LoopDriver<Ctx = kian_orchestrator::DrainCtx>>,
                    ServeLoopDriver::Memory(memory_driver) => {
                        // Already wrapped (a duplicate section cannot
                        // exist — validation refuses it): keep it.
                        memory_driver.plain().clone()
                    }
                    ServeLoopDriver::External(external) => Arc::clone(external)
                        as Arc<dyn kian_core::seams::LoopDriver<Ctx = kian_orchestrator::DrainCtx>>,
                    ServeLoopDriver::Host(host_driver) => Arc::clone(host_driver)
                        as Arc<dyn kian_core::seams::LoopDriver<Ctx = kian_orchestrator::DrainCtx>>,
                };
                let router = Arc::new(MemoryLoopDriver::new(inner, dream));
                driver = Arc::new(ServeLoopDriver::Memory(router));
                Some(assembly)
            }
            None => None,
        };
        // ADR-105/ADR-108: erase the assembled variant into the one
        // object-safe driver handle the engine names - the kernel never
        // mentions a bundle-owned driver type in its engine handles.
        let driver = crate::superagent::SharedLoopDriver::new(driver);

        // -- 4. engine ------------------------------------------------------
        let engine_config = EngineConfig {
            holder: config.drain.holder.clone(),
            lease_ttl_ms: config.drain.lease_ttl_ms,
            heartbeat_interval_ms: config.drain.heartbeat_interval_ms,
        };
        // READ-MODEL §5 (P1): the read-model config routes
        // projection/recovery state reads through the verified-snapshot
        // loader when enabled (the honest full-derivation fallback is
        // built into the loader — the wire never changes).
        let read_model = kian_orchestrator::ReadModelConfig {
            snapshots_enabled: config.read_model.snapshots.enabled,
            tail_cap: config.read_model.snapshots.tail_cap,
        };
        let snapshot_maintenance =
            config
                .read_model
                .snapshots
                .enabled
                .then(|| SnapshotMaintenance {
                    build: kian_orchestrator::SnapshotBuildConfig {
                        min_events: config.read_model.snapshots.min_events,
                        keep_n: config.read_model.snapshots.keep_n,
                        lease_ttl_ms: kian_orchestrator::DEFAULT_LEASE_TTL_MS,
                    },
                    interval_ms: config.read_model.snapshots.interval_ms,
                    holder: config.drain.holder.clone(),
                });
        // (R17 C4, pin P3-1): the task-board switch, converted
        // fail-closed (a `gating: true` already refused the parse).
        // `None` superagent section = the block's default = off.
        let board_enabled = superagent_cfg
            .map(|sa| sa.board_config())
            .transpose()
            .map_err(ServeError::Config)?
            .is_some_and(|board| board.enabled);
        // READ-MODEL §6 (P2a): the view maintenance plan — present iff
        // `read_model.views.enabled`. [`Server::serve`] spawns its
        // ticker; the rebuilder runs outside every drain under the
        // `views:all` maintenance lease. The gate also decides whether
        // the /metrics aggregates may consult views (a disabled gate
        // hides every view — honest full derivation). The task board
        // rides the same ticker behind the composed board switch.
        let views_maintenance = config.read_model.views.enabled.then(|| ViewsMaintenance {
            interval_ms: config.read_model.views.interval_ms,
            holder: config.drain.holder.clone(),
            board_enabled,
        });
        let views_enabled = config.read_model.views.enabled;
        let event_stream_enabled = config.api.event_stream.enabled;
        let engine = Engine::new_with_read_model_and_artifacts(
            store.clone(),
            Arc::new(driver),
            engine_config,
            read_model,
            artifact_runtime,
        );

        // The bundle's inbox port learns the engine (the cycle
        // breaker closes here, before any wake can fire).
        if let Some(b) = bundle.as_ref() {
            b.install_inbox(&ctx, Arc::clone(&engine))?;
        }

        // ADR-113: the host-assembled bundle resolves the job catalog it owns
        // (JOB-MODEL §7.1a). The cron scheduler, ticker included, is the
        // bundle's too (ADR-115): the kernel owns no scheduling policy.
        let bundle_fields = bundle
            .as_ref()
            .map(|b| b.server_fields(&ctx))
            .unwrap_or_default();

        // ADR-137: the project-instructions plan. `enabled: false` (or an
        // unresolvable root) discovers nothing; the walk itself runs per
        // session creation, on the blocking pool, off the drain path. The
        // redactor is the memory redactor — instructions are a prompt, so
        // the exec-output opt-out does not apply.
        let instructions = crate::instructions::InstructionsPlan::assemble(
            &config.instructions,
            &config.tools.root,
            memory_redactor.clone(),
        )
        .map(Arc::new);

        let session_bootstrap: Option<Arc<dyn kian_core::seams::SessionBootstrap>> =
            if memory.is_some() || instructions.is_some() {
                Some(Arc::new(MemorySessionBootstrap {
                    memory: memory.clone(),
                    instructions: instructions.clone(),
                    store: store.clone(),
                    engine: Arc::clone(&engine),
                })
                    as Arc<dyn kian_core::seams::SessionBootstrap>)
            } else {
                None
            };
        // ADR-040 phase 2: the runtime rotation planner. Armed only when
        // the superagent Router sets `rotate_after_events`; it holds the
        // boot profile (cloned per rotation), the memory-index seam, the
        // mounted residency inbox and the shared live-resident binding.
        let resident_rotation = match bundle.as_ref() {
            Some(b) => b.resident_rotation(&ctx, session_bootstrap.as_ref())?,
            None => None,
        };
        // ADR-113: a host-assembled bundle supplies the Server fields it owns.
        let (webhook_secret, webhook_limits, child_timeout_plan) = (
            bundle_fields.webhook_secret.clone(),
            bundle_fields.webhook_limits.clone(),
            bundle_fields.child_timeout.clone(),
        );
        let default_budgets = config.agent_def().budgets;
        let job_price_book = config.price_book().map_err(ServeError::Config)?;
        let job_price_book = job_price_book.has_prices().then_some(job_price_book);
        let server = Self {
            engine,
            store,
            default_budgets,
            job_price_book,
            sse_poll_ms: config.sse.poll_interval_ms,
            recovery_tick_ms: config.drain.heartbeat_interval_ms,
            pg_pool: pg_pool.clone(),
            bundle: None,
            memory,
            instructions,
            session_bootstrap,
            webhook_secret,
            webhook_limits,
            startup_order: Arc::clone(&startup_order),
            snapshot_maintenance,
            views_maintenance,
            artifact_maintenance,
            defer: defer_runtime,
            // The one process-wide hook bus (provided to the plugin ctx
            // above; the §8/§9 sidecar runtime mounts on it after the
            // inbox rebuild).
            hooks,
            // The child inactivity plan is armed only when the
            // superagent bundle configures `superagent.multiagent`
            // limits — C5's config surface feeds this via
            // [`Server::with_child_timeout`]; while that surface is
            // absent the ticker stays unarmed (M8: feature-off arms
            // nothing).
            child_timeout_maintenance: None,
            resident_rotation,
            worker_release: release_exec_store.map(|exec_store| WorkerReleaseMaintenance {
                exec_store,
                after_ms: config
                    .workers
                    .as_ref()
                    .map_or(crate::config::DEFAULT_WORKER_RELEASE_AFTER_MS, |w| {
                        w.release_after_ms
                    }),
            }),
            views_enabled,
            event_stream: Arc::new(EventStreamMetrics::new()),
            event_stream_enabled,
            confirmation_ttl_ms: config.confirmation.ttl_ms,
            _plugin_disposer: plugin_disposer,
            sidecars: None,
        };
        // (R15-C5): arm the child inactivity ticker with the same
        // converted limits the bundle carries — the plan's root is
        // the live Router session (pin P5's walk root). An absent
        // block arms nothing (M8).
        let server = match child_timeout_plan {
            Some((root, limits)) => server.with_child_timeout(root, limits),
            None => server,
        };

        // -- 5. NoLostWork: inbox rebuild BEFORE anything else runs ------
        let sessions = server.engine.startup_rebuild().await?;
        tracing::info!(sessions, "startup inbox rebuild complete");
        crate::superagent::record_rebuild_done(&startup_order);
        if let Some(bundle) = bundle.as_ref() {
            bundle.initialize(&ctx).await?;
        }

        // -- 5.5 sidecars mount (PLUGIN-SPEC §13.1): strictly after the
        //       inbox rebuild, never in a plugin's synchronous apply.
        //       Per-instance fail-closed validation (§6.2), the widening
        //       boot check (§8.2), runner spawn + handler registration,
        //       and the §8/§9 runtime on the bus. Absent section = no
        //       mount, byte-identical (§13.3).
        let sidecars = crate::sidecars::mount(&config, &server.hooks, &secret_env_names)?;
        let mut server = server;
        server.sidecars = sidecars;

        // -- 6. superagent services start (registry → subscriptions →
        //       watchdog → router bootstrap), strictly AFTER the rebuild.
        let runtime: Option<Arc<dyn BundleRuntime>> = if let Some(b) = bundle.take() {
            b.start(
                &ctx,
                crate::bundle::BundleStartInput {
                    engine: &server.engine,
                    store: &server.store,
                    startup_order: &startup_order,
                    session_bootstrap: server.session_bootstrap.as_ref(),
                },
            )
            .await?
        } else {
            None
        };
        let mut server = server;
        server.bundle = runtime;

        Ok(server)
    }

    /// This assembly's session bootstrap (the test hook of the ADR-038 /
    /// ADR-137 creation path): present iff a `memory:` section is configured
    /// or `instructions:` is enabled.
    #[must_use]
    pub fn session_bootstrap(&self) -> Option<&Arc<dyn kian_core::seams::SessionBootstrap>> {
        self.session_bootstrap.as_ref()
    }

    /// This assembly's recorded startup sequence (the acceptance
    /// hook: subscription/watchdog starts must follow
    /// `startup_rebuild_done`).
    pub fn startup_order(&self) -> Vec<&'static str> {
        self.startup_order
            .lock()
            .expect("startup order lock")
            .clone()
    }

    /// The assembled bundle handle (present iff a `superagent:`
    /// section assembled this server). Embedders and the e2e tests
    /// reach the mock channels (delivery capture) through this — the
    /// same handle the ops plane's `mock_channel_send` uses. The trait
    /// names no bundle type; [`BundleRuntime::as_any`] recovers the
    /// concrete one for a caller that owns it.
    pub fn bundle_runtime(&self) -> Option<&Arc<dyn BundleRuntime>> {
        self.bundle.as_ref()
    }

    /// Whether the assembled server armed the read-model views maintenance
    /// plan (READ-MODEL section 6/9): present iff views are enabled.
    pub fn views_maintenance_armed(&self) -> bool {
        self.views_maintenance.is_some()
    }

    /// The board switch carried by the armed views plan; None when the plan is
    /// absent (views off). READ-MODEL section 7.1: board publication needs both.
    pub fn views_plan_board_enabled(&self) -> Option<bool> {
        self.views_maintenance
            .as_ref()
            .map(|plan| plan.board_enabled)
    }

    /// Whether the assembled server armed the child-inactivity ticker (R15 C6):
    /// present iff the config carries multiagent limits.
    pub fn child_inactivity_ticker_armed(&self) -> bool {
        self.child_timeout_maintenance.is_some()
    }

    /// The HTTP router for this server. The control-plane handlers see
    /// only the [`ControlPlane`] trait object — never the engine or
    /// store. The merged `/metrics` route (observability) lives in
    /// this module, not `api`: it reads counters and derives the cache
    /// report from the store, which the iron-rule handler module must
    /// not even name. The `/ops/rpc` plane (operator actions:
    /// `wake_now`, `recovery_budget_reset`, `release_worker`) is merged here too, behind
    /// its own [`OpsPlane`] trait — the control plane's built-in wire
    /// surface stays untouched.
    pub fn router(self: &Arc<Self>) -> axum::Router {
        let plane: Arc<dyn ControlPlane> = self.clone();
        let ops: Arc<dyn OpsPlane> = self.clone();
        let router = crate::api::router_with_event_stream(
            plane,
            self.sse_poll_ms,
            Arc::clone(&self.event_stream),
            self.event_stream_enabled,
        )
        .merge(metrics_router(self.clone()))
        .merge(health_router())
        .merge(crate::ops::router(ops));
        // the fourth surface — the inbound webhook receiver,
        // mounted **only** when the route is configured (a `type:
        // github` channel exists; assembly already refused to start
        // without the env-only secret). The wire surface, the ops
        // plane and the metrics route are untouched.
        let router = match self.webhook_secret.clone() {
            Some(secret) => {
                let webhook: Arc<dyn WebhookPlane> = self.clone();
                router.merge(crate::webhook::router(
                    webhook,
                    secret,
                    self.webhook_limits.clone(),
                ))
            }
            None => router,
        };
        // the fifth surface — the read-only live worker board
        // [WORKER-MODEL §2.1, API-CONTRACT §5.6, ADR-134]. The route is
        // always present so its absence answer is a *code* an operator can
        // read, not a mistyped-path 404: a kernel-only server (no
        // capability bundle) has no honest board and says
        // `worker_board_unavailable` rather than a believable empty one.
        router.merge(workers_router(self.clone()))
    }

    /// Arms the child inactivity maintenance ticker (MULTIAGENT-MODEL
    /// §5.3:587, pin P5): `root` is the walk root (the resident Router
    /// session), `limits` the delegation bounds. Called by assembly
    /// when the superagent bundle configures `superagent.multiagent`;
    /// while that config surface is absent the ticker stays unarmed —
    /// feature-off arms no timer, admits no interrupt, reads no stream
    /// (M8).
    pub fn with_child_timeout(
        mut self,
        root: Arc<kian_superagent::ResidentBinding>,
        limits: kian_superagent::MultiagentLimits,
    ) -> Self {
        self.child_timeout_maintenance = Some(ChildTimeoutMaintenance { root, limits });
        self
    }

    /// Serves on `addr` until the process is stopped.
    ///
    /// Also spawns the recovery-detection ticker (DESIGN §13
    /// availability target): every `recovery_tick_ms` the engine sweeps
    /// expired leases and wakes `running` sessions whose drain owner
    /// died — including killed-mid-turn sessions whose inbox is empty
    /// (the startup inbox scan cannot see those). Constant relationship
    /// (documented, not tuned): the tick equals
    /// `drain.heartbeat_interval_ms`, so detection is bounded by
    /// `last_heartbeat + lease_ttl_ms + heartbeat_interval_ms` — the
    /// designed "lease TTL + heartbeat interval" bound plus at most one
    /// heartbeat of kill-to-last-heartbeat skew. Safety does not depend
    /// on the timing: the takeover claim's epoch fences any lingering
    /// old owner's writes (NoSplitBrainWrite, ADR-005).
    pub async fn serve(self: Arc<Self>, addr: std::net::SocketAddr) -> Result<(), ServeError> {
        self.serve_with_shutdown(addr, std::future::pending()).await
    }

    /// How long a shutdown waits for every in-flight drain to write its own
    /// end (ADR-077). The cut itself is immediate; the bound only covers the
    /// end-write append and one heartbeat step, and stays far below systemd's
    /// default TimeoutStopSec (90 s) so a stuck drain cannot delay the stop.
    const SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

    /// [`Server::serve`] with a stop future (ADR-077): once `shutdown`
    /// resolves, the engine stops claiming, every in-flight drain is cut and
    /// settles in its own end write, the listener stops accepting, and the
    /// call returns after every drain released its ownership (bounded by
    /// [`Self::SHUTDOWN_GRACE`]).
    ///
    /// The drain cut happens before the last connection closes so the process
    /// never exits holding an un-ended claim: the crash-loop counter (ADR-041)
    /// must only see real crashes.
    pub async fn serve_with_shutdown<F>(
        self: Arc<Self>,
        addr: std::net::SocketAddr,
        shutdown: F,
    ) -> Result<(), ServeError>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| ServeError::Assembly(format!("cannot bind {addr}: {e}")))?;
        tracing::info!(%addr, "kian serve listening");
        {
            let engine = Arc::clone(&self.engine);
            let tick = std::time::Duration::from_millis(self.recovery_tick_ms.max(1));
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(tick);
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    ticker.tick().await;
                    match engine.recovery_sweep().await {
                        Ok(woken) if !woken.is_empty() => {
                            tracing::info!(
                                sessions = ?woken,
                                "recovery sweep: took over expired drains"
                            );
                        }
                        Ok(_) => {}
                        Err(e) => {
                            tracing::warn!(error = %e, "recovery sweep failed");
                        }
                    }
                }
            });
        }
        // Deferred admissions (ADR-060): each beat wakes sessions whose
        // durable rows became eligible. A sweep, not a per-row timer: a
        // missed or doubled beat only changes latency, because the store's
        // eligible_at comparison is the hard gate and no wake can consume a
        // row early. Armed only when the defer: section exists (feature-off
        // arms no timer).
        if let Some(plan) = self.defer.clone() {
            let engine = Arc::clone(&self.engine);
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(std::time::Duration::from_millis(
                    plan.sweep_interval_ms.max(1),
                ));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    ticker.tick().await;
                    match engine.due_wake_sweep().await {
                        Ok(0) => {}
                        Ok(woken) => {
                            tracing::info!(sessions = woken, "deferred wake sweep");
                        }
                        Err(e) => tracing::warn!(error = %e, "deferred wake sweep failed"),
                    }
                }
            });
        }
        // Snapshot maintenance (READ-MODEL §9, P1): a ticker whose each
        // beat builds verified snapshots for candidate sessions under a
        // per-session maintenance lease — strictly outside every drain
        // (never on a drain's critical path). Publication is
        // verify-then-insert (R6): a crash between beats can orphan a
        // no-op, never a partial snapshot. Idempotent under retry (R9),
        // so a missed or doubled beat is harmless.
        if let Some(plan) = self.snapshot_maintenance.clone() {
            let store = self.store.clone();
            tokio::spawn(async move {
                let mut ticker =
                    tokio::time::interval(std::time::Duration::from_millis(plan.interval_ms));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    ticker.tick().await;
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as u64)
                        .unwrap_or(0);
                    match kian_orchestrator::maintenance_tick(
                        &store,
                        &plan.build,
                        &plan.holder,
                        now_ms,
                    )
                    .await
                    {
                        Ok(n) if n > 0 => {
                            tracing::info!(published = n, "snapshot maintenance tick");
                        }
                        Ok(_) => {}
                        Err(e) => {
                            tracing::warn!(error = %e, "snapshot maintenance tick failed");
                        }
                    }
                }
            });
        }
        // View maintenance (READ-MODEL §6/§9, P2a): a ticker whose each
        // beat rebuilds every materialized view under the `views:all`
        // maintenance lease — strictly outside every drain. Publication
        // is one atomic version flip per view (rows + freshness key +
        // digest in one transaction): a crash between beats leaves the
        // previous complete version, never half a view. Idempotent
        // under retry (R9). Views are observability accelerators only —
        // no control read ever consumes one (R8).
        if let Some(plan) = self.views_maintenance.clone() {
            let store = self.store.clone();
            tokio::spawn(async move {
                let mut ticker =
                    tokio::time::interval(std::time::Duration::from_millis(plan.interval_ms));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    ticker.tick().await;
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as u64)
                        .unwrap_or(0);
                    crate::views::views_maintenance_tick_with(
                        &store,
                        &plan.holder,
                        now_ms,
                        plan.board_enabled,
                    )
                    .await;
                }
            });
        }
        // Artifact retention (ADR-056, ADR-059, P3b): each beat reclaims
        // expired blobs (retention) and then over-budget ones, oldest
        // mtime first. Strictly outside every drain; a lost or doubled
        // beat is harmless (idempotent, and a missing blob only lowers
        // a replay's fidelity — the event stream keeps the preview).
        if let Some(plan) = self.artifact_maintenance.clone() {
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(std::time::Duration::from_millis(
                    plan.interval_ms.max(1),
                ));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                let retention_ms = plan.retention_days.saturating_mul(24 * 60 * 60 * 1000);
                loop {
                    ticker.tick().await;
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as u64)
                        .unwrap_or(0);
                    match plan.store.gc(now_ms, plan.max_bytes, retention_ms) {
                        Ok(report) if report.removed > 0 => {
                            tracing::info!(
                                removed = report.removed,
                                bytes_freed = report.bytes_freed,
                                kept = report.kept,
                                "artifact gc tick"
                            );
                        }
                        Ok(_) => {}
                        Err(e) => tracing::warn!(error = %e, "artifact gc tick failed"),
                    }
                }
            });
        }
        // Child inactivity bound (MULTIAGENT-MODEL §5.3:587, plan pin
        // P5): a ticker whose each beat walks the root→child stream
        // graph and interrupts children silent past `child_timeout_ms`
        // — strictly outside every drain, interrupt-only (no promotion,
        // no spawn; the tick's only write is the idempotent
        // control/interrupt inbox row, so a kill -9 mid-tick leaves
        // nothing partial). Armed only when the superagent bundle
        // configures multiagent limits; absent arms nothing (M8).
        if let Some(plan) = self.child_timeout_maintenance.clone() {
            let engine = Arc::clone(&self.engine);
            let store = self.store.clone();
            tokio::spawn(async move {
                // Detection granularity: a quarter of the bound,
                // clamped to [1s, 60s] — the bound is inactivity, not a
                // deadline, so a coarse beat only delays detection.
                let period = (plan.limits.child_timeout_ms / 4).clamp(1_000, 60_000);
                let mut ticker = tokio::time::interval(std::time::Duration::from_millis(period));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                let port = crate::superagent::StoreWorkerStreams::new(store);
                let port: &dyn kian_superagent::WorkerStreamsPort = port.as_ref();
                loop {
                    ticker.tick().await;
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as u64)
                        .unwrap_or(0);
                    crate::multiagent_tick::tick(
                        &*engine,
                        port,
                        plan.root.load(),
                        &plan.limits,
                        now_ms,
                    )
                    .await;
                }
            });
        }
        // Resident rotation (ADR-040 phase 2): a ticker whose each beat
        // retires an idle, over-threshold Router and bootstraps the
        // successor (one atomic close per rotation; the successor's
        // bootstrap admits the memory index, the migrated rows, the
        // handoff and the judge prompt before the wake). Strictly outside
        // every drain; the close's gates refuse a running or busy
        // session, so a beat with a live Router is a no-op.
        if let Some(rotation) = self.resident_rotation.clone() {
            let engine = Arc::clone(&self.engine);
            let store = self.store.clone();
            tokio::spawn(async move {
                let mut ticker =
                    tokio::time::interval(std::time::Duration::from_millis(rotation.period_ms));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    ticker.tick().await;
                    if let Err(error) = rotation.tick(&engine, &store).await {
                        tracing::warn!(%error, "resident rotation tick failed");
                    }
                }
            });
        }

        // Worker binding release (ADR-035): a ticker whose each beat
        // reclaims idle-ended worker threads past `workers.release_after_ms`
        // — strictly outside every drain; the tick's only write is the
        // engine's atomic claim + cancelled end, so a kill -9 mid-tick
        // leaves nothing partial. The first beat fires immediately, so a
        // restart reclaims threads that went stale while the process was
        // down. `after_ms: 0` arms nothing (the explicit verb remains).
        if let Some(plan) = self.worker_release.clone()
            && plan.after_ms > 0
        {
            let engine = Arc::clone(&self.engine);
            let store = self.store.clone();
            tokio::spawn(async move {
                let period = plan.after_ms.clamp(1_000, 60_000);
                let mut ticker = tokio::time::interval(std::time::Duration::from_millis(period));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    ticker.tick().await;
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as u64)
                        .unwrap_or(0);
                    crate::worker_release_tick::tick(
                        &*engine,
                        &store,
                        &plan.exec_store,
                        plan.after_ms,
                        now_ms,
                    )
                    .await;
                }
            });
        }
        // wake transport (postgres mode only): a relay task holds
        // one dedicated pooled connection LISTENing on `kian_wake` and
        // fires the local engine `wake` per notification — the
        // cross-replica accelerator. Advisory by contract (ADR-009
        // decision 4): a listener gap (reconnect, error) logs, backs
        // off and re-listens, and every notification missed in the gap
        // is bounded by the recovery sweep ticker above plus this
        // replica's startup inbox scan — the same rebuild that already
        // makes in-process wakes losable. sqlite runs nothing here.
        if let Some(pool) = self.pg_pool.clone() {
            let engine = Arc::clone(&self.engine);
            tokio::spawn(async move {
                let mut backoff = std::time::Duration::from_millis(100);
                loop {
                    match kian_store::wake::listen_for_wakes(&pool).await {
                        Ok(mut listener) => {
                            backoff = std::time::Duration::from_millis(100);
                            loop {
                                match listener.recv().await {
                                    Ok(notification) => {
                                        let payload = notification.payload();
                                        match uuid::Uuid::parse_str(payload) {
                                            Ok(id) => {
                                                engine.wake(kian_core::model::SessionId(id));
                                            }
                                            Err(e) => {
                                                // Foreign payloads are logged and
                                                // dropped — never a panic, never a
                                                // relay death (wakes are advisory).
                                                tracing::warn!(
                                                    payload,
                                                    error = %e,
                                                    "wake notification payload is not a session uuid; ignored"
                                                );
                                            }
                                        }
                                    }
                                    Err(e) => {
                                        tracing::warn!(
                                            error = %e,
                                            "wake listener dropped; re-listening (gap is bounded by the sweep)"
                                        );
                                        break;
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            tracing::warn!(
                                error = %e,
                                "wake listener connect failed; retrying with backoff"
                            );
                        }
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(std::time::Duration::from_secs(5));
                }
            });
        }
        use std::future::IntoFuture as _;
        let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
        {
            let engine = Arc::clone(&self.engine);
            tokio::spawn(async move {
                shutdown.await;
                engine.begin_shutdown();
                tracing::info!("shutdown: interrupting every in-flight drain");
                let _ = stop_tx.send(true);
            });
        }
        let mut http_stop = stop_rx.clone();
        let http_graceful = async move {
            while !*http_stop.borrow() {
                if http_stop.changed().await.is_err() {
                    break;
                }
            }
        };
        let mut drain_stop = stop_rx;
        let engine = Arc::clone(&self.engine);
        let drains_settled = async move {
            while !*drain_stop.borrow() {
                if drain_stop.changed().await.is_err() {
                    break;
                }
            }
            engine.wait_drained(Self::SHUTDOWN_GRACE).await
        };
        let serving = axum::serve(
            listener,
            self.router()
                // peer connect info feeds the webhook receiver's
                // per-source rate-limit buckets (additive — every
                // other surface ignores it).
                .into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .with_graceful_shutdown(http_graceful)
        .into_future();
        tokio::pin!(serving);
        let server_stopped = tokio::select! {
            served = &mut serving => Some(served),
            remaining = drains_settled => {
                match remaining {
                    0 => tracing::info!("shutdown: every drain released its ownership"),
                    n => tracing::warn!(
                        remaining = n,
                        "shutdown: drains still in flight at the grace bound; their leases will expire"
                    ),
                }
                None
            }
        };
        if let Some(served) = server_stopped {
            served.map_err(|e| ServeError::Assembly(format!("server error: {e}")))?;
            // The listener stopped first (an error, or its own graceful
            // path); whatever still drains settles before the process ends.
            let remaining = self.engine.wait_drained(Self::SHUTDOWN_GRACE).await;
            if remaining > 0 {
                tracing::warn!(
                    remaining,
                    "shutdown: drains still in flight at the grace bound; their leases will expire"
                );
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// ControlPlane: the ONLY surface the HTTP layer may call (iron rule)
// ---------------------------------------------------------------------------

impl Server {
    /// Port (a′) — the API-borne admission observation (§4 row (a′),
    /// §3.4.3's observe-only rows): one `admit/pre` evaluation over
    /// the single target before `engine.admit`. The verdict is
    /// discarded by construction — at `origin:"api"` a `stop` is
    /// out-of-origin speech (§5.2), and no refusal wire exists (§16.3)
    /// — so the input is admitted unchanged whatever a plugin says;
    /// only the observation (and the bus's audit lines) land.
    async fn observe_api_admission(
        &self,
        session: SessionId,
        content: &serde_json::Value,
        synthetic: bool,
    ) {
        use kian_plugin::hooks::{AdmissionInfo, AdmitInput, AdmitTarget};
        let serialized = serde_json::to_string(content).unwrap_or_default();
        let (content_preview, content_truncated) = kian_plugin::hooks::preview(&serialized);
        let draft = kian_plugin::hooks::AdmitDraft {
            origin: kian_plugin::hooks::Origin::Api,
            targets: vec![AdmitTarget {
                session,
                router: false,
            }],
            input: AdmitInput {
                role: "user".to_string(),
                synthetic,
                content_preview,
                content_bytes: serialized.len() as u64,
                content_sha256: kian_plugin::hooks::sha256_hex(serialized.as_bytes()),
                content_truncated,
                // API-borne input is never shaped at this boundary.
                inline_view: false,
            },
            // No channel behind an API call, and no Inline/Spill policy
            // applies here — the honest "no shaping" row.
            channel: None,
            admission: AdmissionInfo {
                policy: "none".to_string(),
                spilled: false,
            },
            // Declared limitation (n3, §7.3's floor): the frame is
            // unconditionally the floor frame (no worker binding), so
            // this API-borne admission resolves against the SERVER
            // scope even when `session` is worker-bound. Observe-only
            // (§3.4.3): no veto can leak at `origin:"api"`, but a
            // sidecar narrowed away from that worker's scope can still
            // observe API submits here. Making this boundary read the
            // session's durable binding (a §7.3/§13 note, or a
            // `StreamPort` injection) is later-round work — PLUGIN-SPEC
            // is frozen this round, so the floor is declared here, not
            // silently narrowed.
            frames: vec![kian_plugin::hooks::FrameInfo::new(session)],
        };
        let _ = self.hooks.admit(&draft).await;
    }

    /// The creation-time memory injection (MEMORY-MODEL §6, kian-101):
    /// read the source memory session's `memory/note` events (narrow
    /// `scan_kind` since P3b-1 — the fold ignores non-note events), fold
    /// them, render the bounded index and admit it as ONE quiet row —
    /// durable before this returns, waking nothing (the next submit
    /// drains it first).
    ///
    /// Every failure is honest degradation (I8): inject nothing, count
    /// a skip, log the reason — session creation NEVER fails here.
    /// Exclusions are by identity (A5): the source session never
    /// receives its own index, and a stream carrying a dream request
    /// runs the dreamer (dream prompts, not memory injection).
    async fn inject_memory_index(&self, session: SessionId) {
        inject_memory_index_with(
            self.memory.as_ref(),
            &self.store,
            &self.engine,
            session,
            false,
        )
        .await;
    }

    /// The memory session that never receives instructions (ADR-137 D5,
    /// the memory rule's identity exclusion): the configured `memory.session`,
    /// when injection is configured at all.
    fn instructions_exclusion(&self) -> Option<SessionId> {
        self.memory.as_ref()?.inject().map(|plan| *plan.source())
    }

    /// The creation-time project-instructions injection (ADR-137 D4–D6):
    /// discover, render and admit ONE quiet row before any triggering input.
    /// Off (`instructions.enabled: false`) or failing, injects nothing.
    async fn inject_instructions(&self, session: SessionId) {
        crate::instructions::inject_instructions(
            self.instructions.as_deref(),
            &self.store,
            &self.engine,
            session,
            self.instructions_exclusion(),
        )
        .await;
    }
}

/// The creation-time memory injection (MEMORY-MODEL §6), shared by the
/// control plane's `create_session` and the ADR-038 session bootstrap.
///
/// `fresh_only` is the bootstrap's guard: an internally created session
/// may already exist (a resident re-arm successor's predecessor, a
/// worker replay, a cron target reused across firings), and an index
/// must never be appended mid-stream.
async fn inject_memory_index_with(
    memory: Option<&Arc<MemoryAssembly>>,
    store: &EventStore,
    engine: &Arc<Engine<crate::superagent::SharedLoopDriver>>,
    session: SessionId,
    fresh_only: bool,
) {
    let Some(memory) = memory else {
        return; // memory off — nothing to do
    };
    let Some(plan) = memory.inject() else {
        return; // injection off (I9: byte-identical sessions)
    };
    let skip = |reason: &str| {
        plan.counters().record_skip();
        tracing::warn!(
            session = %session.0,
            reason,
            "memory injection skipped (inject nothing, creation proceeds)"
        );
    };

    if fresh_only {
        match store.version(session).await {
            Ok(0) => {}
            // An existing session must never receive a second index: a
            // restart, a re-arm successor's predecessor or a duplicate
            // creator call must not rewrite a live prefix (I2's spirit).
            Ok(_) => return,
            Err(error) => {
                // An unreadable stream cannot prove freshness — inject
                // nothing rather than risk a mid-stream index.
                skip(&format!("freshness check failed: {error}"));
                return;
            }
        }
    }

    // A5: classify the new session from its own stream (constraint
    // 1). A freshly created stream carries only `session/created`,
    // so in practice this is the source-identity check plus defense
    // in depth against any future path that admits before us.
    let new_events = match store.rebuild(session).await {
        Ok(events) => events,
        Err(e) => {
            skip(&format!("new-session stream unreadable: {e}"));
            return;
        }
    };
    if crate::memory::injection_excluded(*plan.source(), session, &new_events) {
        skip("excluded: the source session or a dreamer session never receives an index");
        return;
    }

    // The source snapshot (I7): resolve the memory chain anchor to the
    // latest segment that carries notes, then read exactly that segment's
    // memory/note events through the index-accelerated `scan_kind`
    // (ADR-136; READ-MODEL §6). The stream stays the sole truth; the fold
    // and injected payload are byte-identical to reading that segment.
    let (source_session, source_note_events) =
        match crate::memory::resolve_memory_snapshot(store, *plan.source(), Some(memory.scope()))
            .await
        {
            Ok(snapshot) => snapshot,
            Err(e) => {
                skip(&format!("source memory chain unreadable: {e}"));
                return;
            }
        };
    let notes = kian_core::memory::project_notes(&source_note_events);
    let eligible = kian_memory::eligible_notes(&notes);
    let Some(rendered) =
        kian_memory::render_memory_index_with(&notes, plan.caps(), plan.redactor())
    else {
        // I4: zero eligible notes (or a budget too tight to carry
        // even one entry) admits nothing — byte-identical session.
        skip("nothing renderable (no verified notes or budget too tight)");
        return;
    };
    let payload = crate::memory::injection_admit_payload(
        memory.scope(),
        source_session,
        &rendered,
        &eligible,
    );
    let key = crate::memory::memory_inject_key(&session);
    match engine.admit_quiet(session, payload, Some(key)).await {
        Ok(outcome) => {
            plan.counters().record_injected(&rendered);
            tracing::info!(
                session = %session.0,
                source = %source_session.0,
                deduplicated = outcome.deduplicated,
                items = rendered.items,
                bytes = rendered.bytes,
                truncated = rendered.truncated,
                "memory index injected at session creation"
            );
        }
        Err(e) => {
            // A1: the session exists without memory — honest
            // degradation, never a failed creation.
            skip(&format!("quiet admit failed: {e}"));
        }
    }
}

/// ADR-038: the assembly's implementation of the bundle's
/// [`kian_core::seams::SessionBootstrap`] seam. ADR-137 D5 fixes the
/// order: the project-instructions row first, then the memory index — the
/// longest byte-stable prefix is `[system prompt][instructions]`, so the
/// volatile block must follow it. Either half is absent when unconfigured.
struct MemorySessionBootstrap {
    memory: Option<Arc<MemoryAssembly>>,
    instructions: Option<Arc<crate::instructions::InstructionsPlan>>,
    store: EventStore,
    engine: Arc<Engine<crate::superagent::SharedLoopDriver>>,
}

impl kian_core::seams::SessionBootstrap for MemorySessionBootstrap {
    fn bootstrap(
        &self,
        session: SessionId,
    ) -> futures::future::BoxFuture<'static, Result<(), String>> {
        let memory = self.memory.clone();
        let instructions = self.instructions.clone();
        let store = self.store.clone();
        let engine = Arc::clone(&self.engine);
        Box::pin(async move {
            let excluded = memory
                .as_ref()
                .and_then(|memory| memory.inject())
                .map(|plan| *plan.source());
            crate::instructions::inject_instructions(
                instructions.as_deref(),
                &store,
                &engine,
                session,
                excluded,
            )
            .await;
            if let Some(memory) = memory.as_ref() {
                inject_memory_index_with(Some(memory), &store, &engine, session, true).await;
            }
            Ok(())
        })
    }
}
impl ControlPlane for Server {
    fn create_session(&self) -> BoxFuture<'_, Result<SessionId, ControlError>> {
        Box::pin(async move {
            // ADR-055: configured budgets are pinned into
            // `session/created` so replay derives the same base without the
            // config file. Absent limits pin nothing (a create with no
            // budgets stays byte-identical to the legacy `{}`).
            let begin = if self.default_budgets.tokens.is_some()
                || self.default_budgets.wall_clock_ms.is_some()
            {
                serde_json::json!({"budgets": &self.default_budgets})
            } else {
                serde_json::json!({})
            };
            let sid = self
                .engine
                .create_session_with(SessionId::new(), begin)
                .await
                .map_err(internal("create_session"))?;
            // P2 (kian-101): the creation-time memory injection
            // (MEMORY-MODEL §6). ADR-137 D5: the project-instructions row
            // goes first, so inbox order — the order the drain consumes —
            // is instructions, memory, triggering input. Both are admitted
            // BEFORE this RPC returns (A2: a client submit racing the
            // response still lands after both rows) and neither can fail
            // creation (I8/D6: any failure injects nothing).
            self.inject_instructions(sid).await;
            self.inject_memory_index(sid).await;
            Ok(sid)
        })
    }

    fn submit(
        &self,
        session: SessionId,
        content: serde_json::Value,
        idempotency_key: Option<String>,
    ) -> BoxFuture<'_, Result<bool, ControlError>> {
        Box::pin(async move {
            // Inbox write first (constraint 6); the engine folds the wake.
            // Port (a′): observe-only admission (§3.4.3 — the API row).
            self.observe_api_admission(session, &content, false).await;
            self.engine
                .admit(session, content, idempotency_key)
                .await
                .map(|o| o.deduplicated)
                .map_err(internal("submit"))
        })
    }

    fn steer(
        &self,
        session: SessionId,
        content: serde_json::Value,
        idempotency_key: Option<String>,
    ) -> BoxFuture<'_, Result<bool, ControlError>> {
        Box::pin(async move {
            // Port (a′): observe-only admission; `steer` lands as the
            // synthetic (strippable) row the engine wraps engine-side.
            self.observe_api_admission(session, &content, true).await;
            self.engine
                .steer(session, content, idempotency_key)
                .await
                .map(|o| o.deduplicated)
                .map_err(internal("steer"))
        })
    }

    fn queue(
        &self,
        session: SessionId,
        content: serde_json::Value,
        idempotency_key: Option<String>,
    ) -> BoxFuture<'_, Result<bool, ControlError>> {
        // `queue` differs from `submit` only in intent: it lands in the
        // same durable inbox; a drain in flight folds the wake and
        // consumes it in the same sweep (batch semantics).
        Box::pin(async move {
            // Port (a′): observe-only admission (§3.4.3 — the queue row
            // shares submit's ingress).
            self.observe_api_admission(session, &content, false).await;
            self.engine
                .admit(session, content, idempotency_key)
                .await
                .map(|o| o.deduplicated)
                .map_err(internal("queue"))
        })
    }

    fn submit_deferred(
        &self,
        session: SessionId,
        content: serde_json::Value,
        idempotency_key: Option<String>,
        policy: crate::defer::DeferPolicy,
    ) -> BoxFuture<'_, Result<crate::api::DeferredAdmission, ControlError>> {
        Box::pin(async move {
            // Port (a′): the admission observation is identical to submit —
            // deferral changes the row's eligibility instant, not its shape.
            self.observe_api_admission(session, &content, false).await;
            let plan = match self.defer.as_ref() {
                Some(defer) => defer.calendar.plan(policy, self.engine.now_ms()),
                None => return Err(ControlError::DeferralUnavailable),
            };
            let admitted = self
                .engine
                .admit_at(session, content, idempotency_key, plan.eligible_at_ms)
                .await
                .map_err(internal("submit_deferred"))?;
            Ok(crate::api::DeferredAdmission {
                deduplicated: admitted.deduplicated,
                eligible_at_ms: plan.eligible_at_ms,
                deferred: plan.deferred,
            })
        })
    }

    fn queue_deferred(
        &self,
        session: SessionId,
        content: serde_json::Value,
        idempotency_key: Option<String>,
        policy: crate::defer::DeferPolicy,
    ) -> BoxFuture<'_, Result<crate::api::DeferredAdmission, ControlError>> {
        Box::pin(async move {
            // Port (a′): the queue row shares submit's ingress.
            self.observe_api_admission(session, &content, false).await;
            let plan = match self.defer.as_ref() {
                Some(defer) => defer.calendar.plan(policy, self.engine.now_ms()),
                None => return Err(ControlError::DeferralUnavailable),
            };
            let admitted = self
                .engine
                .admit_at(session, content, idempotency_key, plan.eligible_at_ms)
                .await
                .map_err(internal("queue_deferred"))?;
            Ok(crate::api::DeferredAdmission {
                deduplicated: admitted.deduplicated,
                eligible_at_ms: plan.eligible_at_ms,
                deferred: plan.deferred,
            })
        })
    }

    fn interrupt(&self, session: SessionId) -> BoxFuture<'_, Result<String, ControlError>> {
        Box::pin(async move {
            match self.engine.interrupt(session).await {
                Ok(InterruptOutcome::Requested) => Ok("requested".into()),
                Ok(InterruptOutcome::NotDraining { .. }) => Ok("not_draining".into()),
                Ok(InterruptOutcome::UnknownSession) => {
                    Err(ControlError::UnknownSession { session })
                }
                Err(e) => Err(internal("interrupt")(e)),
            }
        })
    }

    fn confirm(
        &self,
        session: SessionId,
        call_id: String,
        decision: kian_core::control::ConfirmDecision,
        reason: Option<String>,
        requested_by: Option<String>,
    ) -> BoxFuture<'_, Result<ConfirmWireOutcome, ControlError>> {
        Box::pin(async move {
            self.refuse_archived(session).await?;
            let outcome = self
                .engine
                .confirm(
                    session,
                    &call_id,
                    decision,
                    reason,
                    requested_by,
                    self.confirmation_ttl_ms,
                )
                .await
                .map_err(internal("confirm"))?;
            match outcome {
                kian_orchestrator::ConfirmOutcome::Accepted => Ok(ConfirmWireOutcome::Accepted),
                kian_orchestrator::ConfirmOutcome::NotPending => Ok(ConfirmWireOutcome::NotPending),
                kian_orchestrator::ConfirmOutcome::Expired => Ok(ConfirmWireOutcome::Expired),
                kian_orchestrator::ConfirmOutcome::UnknownSession => {
                    Err(ControlError::UnknownSession { session })
                }
            }
        })
    }

    fn raise_budget(
        &self,
        session: SessionId,
        tokens: Option<u64>,
        wall_clock_ms: Option<u64>,
        reason: Option<String>,
        requested_by: Option<String>,
        idempotency_key: Option<String>,
    ) -> BoxFuture<'_, Result<BudgetWireOutcome, ControlError>> {
        Box::pin(async move {
            self.refuse_archived(session).await?;
            match self
                .engine
                .raise_budget(
                    session,
                    tokens,
                    wall_clock_ms,
                    reason,
                    requested_by,
                    idempotency_key,
                )
                .await
            {
                Ok(BudgetOutcome::Accepted) => Ok(BudgetWireOutcome::Accepted),
                Ok(BudgetOutcome::Deduplicated) => Ok(BudgetWireOutcome::Deduplicated),
                Ok(BudgetOutcome::Terminal) => Ok(BudgetWireOutcome::Terminal),
                Ok(BudgetOutcome::UnknownSession) => Err(ControlError::UnknownSession { session }),
                Err(EngineError::InvalidBudget { reason }) => {
                    Err(ControlError::InvalidBudget { reason })
                }
                Err(e) => Err(internal("raise_budget")(e)),
            }
        })
    }

    fn pending(&self, session: SessionId) -> BoxFuture<'_, Result<Vec<PendingView>, ControlError>> {
        Box::pin(async move {
            self.refuse_archived(session).await?;
            let pending = self
                .engine
                .pending_confirmations(session, self.confirmation_ttl_ms)
                .await
                .map_err(internal("pending"))?
                .ok_or(ControlError::UnknownSession { session })?;
            Ok(pending
                .into_iter()
                .map(|p| PendingView {
                    call_id: p.call.call_id,
                    tool: p.call.tool,
                    arguments: p.call.arguments,
                    requested_at_ms: p.call.requested_at_ms,
                    expired: p.expired,
                })
                .collect())
        })
    }

    fn projection(&self, session: SessionId) -> BoxFuture<'_, Result<SessionState, ControlError>> {
        Box::pin(async move {
            self.refuse_archived(session).await?;
            self.engine.projection(session).await.map_err(|e| match e {
                EngineError::Projection(kian_core::state::ProjectionError::EmptyStream) => {
                    ControlError::UnknownSession { session }
                }
                other => ControlError::Internal(format!("projection: {other}")),
            })
        })
    }

    fn session_events(
        &self,
        session: SessionId,
    ) -> BoxFuture<'_, Result<Vec<Event>, ControlError>> {
        Box::pin(async move {
            self.refuse_archived(session).await?;
            let events = self
                .store
                .rebuild(session)
                .await
                .map_err(|e| ControlError::Internal(format!("events: {e}")))?;
            if events.is_empty() {
                return Err(ControlError::UnknownSession { session });
            }
            Ok(events)
        })
    }

    fn projection_versioned(
        &self,
        session: SessionId,
        since: Option<u64>,
    ) -> BoxFuture<'_, Result<crate::api::ProjectionRead, ControlError>> {
        Box::pin(async move {
            self.refuse_archived(session).await?;
            let read = self
                .engine
                .projection_versioned(session, since)
                .await
                .map_err(|e| match e {
                    EngineError::SinceAhead {
                        session,
                        since,
                        version,
                    } => ControlError::SinceAhead {
                        session,
                        since,
                        version,
                    },
                    EngineError::Projection(kian_core::state::ProjectionError::EmptyStream) => {
                        ControlError::UnknownSession { session }
                    }
                    other => ControlError::Internal(format!("projection: {other}")),
                })?;
            Ok(crate::api::ProjectionRead {
                version: read.version,
                unchanged: read.unchanged,
                state: read.state,
            })
        })
    }

    fn session_events_after(
        &self,
        session: SessionId,
        after: u64,
    ) -> BoxFuture<'_, Result<crate::api::EventTailRead, ControlError>> {
        Box::pin(async move {
            self.refuse_archived(session).await?;
            let tail = kian_orchestrator::read::events_after(&self.store, session, after)
                .await
                .map_err(|e| match e {
                    EngineError::SinceAhead {
                        session,
                        since,
                        version,
                    } => ControlError::SinceAhead {
                        session,
                        since,
                        version,
                    },
                    EngineError::Projection(kian_core::state::ProjectionError::EmptyStream) => {
                        ControlError::UnknownSession { session }
                    }
                    other => ControlError::Internal(format!("events: {other}")),
                })?;
            Ok(crate::api::EventTailRead {
                version: tail.version,
                events: tail.events,
                terminal: tail.terminal,
            })
        })
    }

    /// READ-MODEL §4.2 (P3): the fan-in's tail-only start point — one
    /// indexed head query (the pre-connect history is never replayed
    /// nor scanned). An event-less session is `unknown_session`; an
    /// archived one answers the typed `-32007` refusal.
    fn session_version(&self, session: SessionId) -> BoxFuture<'_, Result<u64, ControlError>> {
        Box::pin(async move {
            self.refuse_archived(session).await?;
            let version = self
                .store
                .version(session)
                .await
                .map_err(|e| ControlError::Internal(format!("version: {e}")))?;
            if version == 0 {
                return Err(ControlError::UnknownSession { session });
            }
            Ok(version)
        })
    }

    /// READ-MODEL §4.3 (ADR-088): one stream-derived run projection. The
    /// implementation reuses the CLI's exact view and cost assembly and
    /// consults neither the catalog nor any lease/drain observation.
    fn job_status(&self, run: String) -> BoxFuture<'_, Result<serde_json::Value, JobStatusError>> {
        let store = self.store.clone();
        let price_book = self.job_price_book.clone();
        Box::pin(async move {
            crate::job_status::read_status(&store, &run, price_book.as_ref())
                .await
                .map(|read| read.envelope_json())
                .map_err(|error| match error {
                    crate::job_status::JobStatusReadError::InvalidParams => {
                        JobStatusError::InvalidParams
                    }
                    crate::job_status::JobStatusReadError::Unknown { run } => {
                        JobStatusError::Unknown { run }
                    }
                    crate::job_status::JobStatusReadError::Archived { run } => {
                        JobStatusError::Archived { run }
                    }
                    crate::job_status::JobStatusReadError::InvalidMarker { run, detail } => {
                        JobStatusError::Internal(format!(
                            "run {run}: invalid frozen job marker: {detail}"
                        ))
                    }
                    crate::job_status::JobStatusReadError::Internal(detail) => {
                        JobStatusError::Internal(detail)
                    }
                })
        })
    }
}

impl Server {
    /// READ-MODEL §7 (P2b): the archived guard shared by every session
    /// read on the plane — an archived session answers the typed
    /// `archived` error (`-32007`), never an empty-scan
    /// `unknown_session`. One indexed PK lookup on the marker table
    /// (absent table = pre-v5 store = never archived).
    async fn refuse_archived(&self, session: SessionId) -> Result<(), ControlError> {
        match self.store.archived_session(session).await {
            Ok(Some(m)) => Err(ControlError::Archived {
                session,
                archived_at: m.archived_at,
            }),
            Ok(None) => Ok(()),
            Err(e) => Err(ControlError::Internal(format!("archive marker read: {e}"))),
        }
    }
}

/// Maps engine/store failures onto `ControlError::Internal` with the
/// operation name for a clear message.
fn internal(op: &'static str) -> impl Fn(EngineError) -> ControlError + Send + Sync + 'static {
    move |e| {
        if let EngineError::SessionTerminal { session }
        | EngineError::Inbox(kian_store::InboxError::SessionTerminal { session }) = &e
        {
            return ControlError::SessionTerminal { session: *session };
        }
        // Inbox failures carry their own context; keep the message honest.
        ControlError::Internal(format!("{op}: {e}"))
    }
}

// ---------------------------------------------------------------------------
// OpsPlane: the operator surface (wake-now, recovery budget reset)
// ---------------------------------------------------------------------------

/// Wall-clock milliseconds for operator event timestamps (the engine's
/// clock is private; ops events happen outside a drain, so the system
/// clock is the honest source).
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

impl OpsPlane for Server {
    fn wake_now(&self, session: SessionId) -> BoxFuture<'_, Result<WakeReceipt, OpsError>> {
        Box::pin(async move {
            // Read-before-act: refuse unknown and terminal sessions
            // (a terminal stream is frozen — constraint: terminal states
            // never restart; an unknown id is a typo, not a wake target).
            let events = self
                .store
                .rebuild(session)
                .await
                .map_err(|e| OpsError::Internal(format!("wake_now: {e}")))?;
            if events.is_empty() {
                return Err(OpsError::UnknownSession { session });
            }
            let state = kian_core::state::project(&events)
                .map_err(|e| OpsError::Internal(format!("wake_now: {e}")))?;
            if state.is_terminal() {
                return Err(OpsError::SessionTerminal { session });
            }
            match self.engine.wake(session) {
                kian_orchestrator::WakeOutcome::Started => Ok(WakeReceipt::Started),
                kian_orchestrator::WakeOutcome::Folded => Ok(WakeReceipt::Folded),
            }
        })
    }

    fn recovery_budget_reset(
        &self,
        session: SessionId,
        reason: Option<String>,
    ) -> BoxFuture<'_, Result<ResetReceipt, OpsError>> {
        Box::pin(async move {
            // The reset is an explicit appended event — there is no
            // silent counter wipe (constraint 1: every observable change
            // is an append; the budget counters a fresh drain derives
            // come from config, the event is the audit record).
            let events = self
                .store
                .rebuild(session)
                .await
                .map_err(|e| OpsError::Internal(format!("budget reset: {e}")))?;
            if events.is_empty() {
                return Err(OpsError::UnknownSession { session });
            }
            let state = kian_core::state::project(&events)
                .map_err(|e| OpsError::Internal(format!("budget reset: {e}")))?;
            if state.is_terminal() {
                return Err(OpsError::SessionTerminal { session });
            }
            if state == kian_core::state::SessionState::Idle {
                // The table maps the (additive) reset kind to drain
                // activity — legal only while running. An idle session
                // never consumed a recovery budget anyway.
                return Err(OpsError::SessionIdle { session });
            }
            if self.engine.is_draining(&session) {
                // Refuse rather than race: a concurrent drain owns the
                // stream head and the CAS would reject us mid-turn.
                return Err(OpsError::SessionBusy { session });
            }
            let head = self
                .store
                .head(session)
                .await
                .map_err(|e| OpsError::Internal(format!("budget reset: {e}")))?;
            let event = Event {
                seq: head.next_seq,
                session,
                epoch: head.epoch,
                ts: now_ms(),
                kind: kian_core::events::EventKind::RecoveryBudgetReset,
                bytes: serde_json::json!({
                    "reason": reason.unwrap_or_else(|| "operator reset".into())
                }),
                version: kian_core::events::SCHEMA_VERSION,
            };
            let seq = event.seq;
            let epoch = event.epoch.0;
            let ts = event.ts;
            self.store
                .append(
                    session,
                    event,
                    kian_store::AppendGuard {
                        epoch: head.epoch,
                        expected_seq: head.next_seq,
                    },
                )
                .await
                .map_err(|e| OpsError::Internal(format!("budget reset append: {e}")))?;
            tracing::info!(session = %session.0, seq, "recovery budget reset appended");
            Ok(ResetReceipt { seq, epoch, ts })
        })
    }

    fn release_worker(
        &self,
        worker: String,
        reason: Option<String>,
    ) -> BoxFuture<'_, Result<ReleaseWorkerReceipt, OpsError>> {
        Box::pin(async move {
            let Some(plan) = self.worker_release.as_ref() else {
                return Err(OpsError::WorkerNotBound {
                    worker,
                    detail: "worker binding is not configured on this server                              (no `endpoints:`/`workers:` section)"
                        .to_string(),
                });
            };
            crate::worker_release::release_worker(
                &self.engine,
                &self.store,
                &plan.exec_store,
                &worker,
                reason,
            )
            .await
        })
    }

    fn mock_channel_send(
        &self,
        channel: String,
        topic: Option<String>,
        payload: serde_json::Value,
    ) -> BoxFuture<'_, Result<MockSendReceipt, OpsError>> {
        Box::pin(async move {
            // Demo injection: one event onto a configured mock channel;
            // the subscription engine does the rest. Only an assembled
            // bundle carries channels - anything else is an honest
            // error, never a silent no-op.
            let runtime = self.bundle.as_ref().ok_or_else(|| {
                OpsError::Internal(
                    "mock_channel_send requires the superagent assembly \
                     (no `superagent:` section in kian.yaml)"
                        .into(),
                )
            })?;
            let injected = runtime
                .inject_mock(&channel, topic.as_deref(), payload)
                .ok_or_else(|| {
                    OpsError::Internal(format!(
                        "channel `{channel}` is not a configured mock channel (configured: {})",
                        runtime.mock_channels().join(", ")
                    ))
                })?;
            Ok(MockSendReceipt {
                event_id: injected.event_id,
                channel: injected.channel,
                topic: injected.topic,
            })
        })
    }
    fn memory_rotate(&self) -> BoxFuture<'_, Result<MemoryRotateReceipt, OpsError>> {
        Box::pin(async move {
            let memory = self.memory.as_ref().ok_or(OpsError::MemoryNotConfigured)?;
            let Some(plan) = memory.inject() else {
                return Err(OpsError::MemoryNotConfigured);
            };
            let anchor = *plan.source();
            if self
                .store
                .version(anchor)
                .await
                .map_err(|e| OpsError::Internal(format!("memory_rotate anchor read: {e}")))?
                == 0
            {
                return Err(OpsError::UnknownSession { session: anchor });
            }
            let chain = crate::memory::memory_chain(&self.store, anchor, Some(memory.scope()))
                .await
                .map_err(OpsError::Internal)?;
            let tail = *chain.last().expect("memory chain has an anchor");
            let events = self
                .store
                .rebuild(tail)
                .await
                .map_err(|e| OpsError::Internal(format!("memory_rotate tail read: {e}")))?;
            let state = kian_core::state::project(&events)
                .map_err(|e| OpsError::Internal(format!("memory_rotate state: {e}")))?;
            let (session, rotated) = if state.is_terminal() {
                let successor = crate::memory::memory_successor(tail);
                let marker = serde_json::json!({
                    "memory": {
                        "scope": memory.scope(),
                        "predecessor": tail.0.to_string(),
                    }
                });
                self.engine
                    .create_session_with(successor, marker)
                    .await
                    .map_err(|e| OpsError::Internal(format!("memory_rotate create: {e}")))?;
                (successor, true)
            } else {
                (tail, false)
            };
            let predecessor = if rotated {
                Some(tail)
            } else if chain.len() >= 2 {
                Some(chain[chain.len() - 2])
            } else {
                None
            };
            Ok(MemoryRotateReceipt {
                session,
                rotated,
                predecessor,
            })
        })
    }

    fn memory_dream(
        &self,
        session: SessionId,
        source: SessionId,
        from_seq: u64,
        to_seq: u64,
    ) -> BoxFuture<'_, Result<DreamAdmitReceipt, OpsError>> {
        Box::pin(async move {
            // Memory off is a closed refusal, never a silent no-op.
            let memory = self.memory.as_ref().ok_or(OpsError::MemoryNotConfigured)?;

            // Read-before-act on the memory session: an unknown id is a
            // typo; a terminal stream is frozen (no new dreams land).
            let events = self
                .store
                .rebuild(session)
                .await
                .map_err(|e| OpsError::Internal(format!("memory_dream: {e}")))?;
            if events.is_empty() {
                return Err(OpsError::UnknownSession { session });
            }

            if let Some(plan) = memory.inject() {
                let chain =
                    crate::memory::memory_chain(&self.store, *plan.source(), Some(memory.scope()))
                        .await
                        .map_err(|error| {
                            OpsError::Internal(format!("memory_dream chain scan: {error}"))
                        })?;
                if chain.contains(&session) {
                    for segment in chain {
                        if segment == session {
                            continue;
                        }
                        let admitted = self
                            .store
                            .scan_kind(segment, EventKind::InputAdmitted)
                            .await
                            .map_err(|e| {
                                OpsError::Internal(format!(
                                    "memory_dream chain scan {}: {e}",
                                    segment.0
                                ))
                            })?;
                        for ev in &admitted {
                            if let Some(header) = dream_header_of_stream(ev)
                                && header.source_session == source
                                && header.start_seq == from_seq
                                && header.end_seq == to_seq
                            {
                                tracing::info!(
                                    session = %session.0,
                                    source = %source.0,
                                    "dream request already in the memory chain — no-op"
                                );
                                return Ok(DreamAdmitReceipt {
                                    session,
                                    source,
                                    from_seq,
                                    to_seq,
                                    deduplicated: true,
                                    bytes_read: 0,
                                    prompt_bytes: 0,
                                });
                            }
                        }
                    }
                }
            }

            // Idempotency, first window: the dream prompt's
            // `input/admitted` row IS the durable record of the
            // request (its header carries source + range), so a
            // repeated range is derivable from the stream alone —
            // including on a frozen (completed) memory session, where
            // it stays an honest no-op forever. A range still pending
            // in the inbox (admitted but not yet consumed) dedupes on
            // the idempotency key at the admit below (second window).
            for ev in &events {
                if let Some(header) = dream_header_of_stream(ev)
                    && header.source_session == source
                    && header.start_seq == from_seq
                    && header.end_seq == to_seq
                {
                    tracing::info!(
                        session = %session.0,
                        source = %source.0,
                        "dream request already in the stream — no-op"
                    );
                    return Ok(DreamAdmitReceipt {
                        session,
                        source,
                        from_seq,
                        to_seq,
                        deduplicated: true,
                        bytes_read: 0,
                        prompt_bytes: 0,
                    });
                }
            }

            let state = kian_core::state::project(&events)
                .map_err(|e| OpsError::Internal(format!("memory_dream: {e}")))?;
            if state.is_terminal() {
                // A dream settles its memory session (the kian-86
                // contract: notes land, then the end write). A NEW
                // range on the frozen session refuses honestly — the
                // operator dreams it on a fresh memory session.
                return Err(OpsError::SessionTerminal { session });
            }

            // Read the source range and render the transcript under the
            // cap — an over-cap range is refused honestly, never
            // truncated (round-8 plan D3).
            let source_events = self
                .store
                .rebuild(source)
                .await
                .map_err(|e| OpsError::Internal(format!("memory_dream source read: {e}")))?;
            if source_events.is_empty() {
                return Err(OpsError::UnknownSource {
                    source_session: source,
                });
            }
            // B-1 (kian-91): the range must lie inside the source
            // stream, bounded by its head — the LAST event's seq + 1,
            // read from the rebuilt stream itself (constraint 1: never
            // a column). A `to_seq` past the head would silently clip
            // the transcript (MEMORY-MODEL D3) while every note's
            // `derived_from` keeps the inflated range — provenance
            // naming events that do not exist (L2). Closed refusal, no
            // admission, no partial state.
            let head_next_seq = source_events
                .last()
                .map(|ev| ev.seq + 1)
                .expect("non-empty source");
            if from_seq < 1 || from_seq >= to_seq || to_seq > head_next_seq {
                return Err(OpsError::SourceRangeOutOfBounds {
                    source_session: source,
                    from_seq,
                    to_seq,
                    head_next_seq,
                });
            }
            let range: Vec<kian_core::events::Event> = source_events
                .iter()
                .filter(|ev| ev.seq >= from_seq && ev.seq < to_seq)
                .cloned()
                .collect();
            if range.is_empty() {
                return Err(OpsError::EmptySourceRange {
                    source_session: source,
                    from_seq,
                    to_seq,
                });
            }
            let transcript = render_transcript(&range);
            let bytes_read = transcript.len() as u64;
            if bytes_read > memory.config().max_bytes_read {
                return Err(OpsError::SourceRangeTooLarge {
                    source_session: source,
                    from_seq,
                    to_seq,
                    bytes: bytes_read,
                    cap: memory.config().max_bytes_read,
                });
            }

            // ONE durable inbox row under the dream idempotency key; the
            // admit wakes. B-2 (kian-91): the row is the ops-plane
            // dream envelope — the rendered prompt as `content` plus
            // the trusted, server-set `dream` marker (exactly those two
            // keys). The drain consumes it to one `input/admitted`
            // carrying the marker; routing and provenance read the
            // marker, NEVER the message text, so a forged
            // `[kian-dream: ...]` header in a plain submit cannot flip
            // a session onto the dreamer. A repeated range dedupes onto
            // the existing row (no-op).
            let prompt = kian_memory::render_dream_prompt(
                memory.scope(),
                source,
                from_seq,
                to_seq,
                &transcript,
            );
            let prompt_bytes = prompt.len() as u64;
            let payload =
                kian_memory::dream_admit_payload(memory.scope(), source, from_seq, to_seq, &prompt);
            let key = kian_memory::dream_idempotency_key(source, from_seq, to_seq);
            let outcome = self
                .engine
                .admit(session, payload, Some(key))
                .await
                .map_err(|e| OpsError::Internal(format!("memory_dream admit: {e}")))?;
            tracing::info!(
                session = %session.0,
                source = %source.0,
                range = ?(from_seq, to_seq),
                deduplicated = outcome.deduplicated,
                "dream request admitted"
            );
            Ok(DreamAdmitReceipt {
                session,
                source,
                from_seq,
                to_seq,
                deduplicated: outcome.deduplicated,
                bytes_read,
                prompt_bytes,
            })
        })
    }
}

/// The dream header of one event, if that event is a dream-prompt
/// `input/admitted` row (thin per-event view of
/// [`kian_memory::dream_request_in`]).
fn dream_header_of_stream(ev: &kian_core::events::Event) -> Option<kian_memory::DreamHeader> {
    kian_memory::dream_request_in(std::slice::from_ref(ev))
}

/// Builds the dreamer side of the memory assembly: the configured
/// dreamer agent's own ReAct loop (its `main` slot, its tools, its
/// permission table, its evidence gate) wrapped in the
/// [`kian_memory::DreamDriver`]. Fail-closed like every other loop
/// build (unlisted tools refuse to boot). `redactor` is the assembly's
/// configured secret redactor — note text passes it before append
/// (kian-91, review M-1 / MEMORY-MODEL N4).
fn build_dream_driver(
    config: &ServeConfig,
    section: &crate::config::MemorySection,
    ctx: &kian_plugin::Ctx,
    policy: Arc<kian_orchestrator::recovery::PolicyTable>,
    redactor: kian_core::secrets::SecretRedactor,
    store: EventStore,
) -> Result<Arc<kian_memory::DreamDriver>, ServeError> {
    let registry = ctx
        .resolve::<kian_llm::turn::ProviderRegistry>()
        .ok_or_else(|| ServeError::Assembly("memory: ProviderRegistry not registered".into()))?;
    let tools = ctx
        .resolve::<dyn kian_core::seams::ToolProvider>()
        .ok_or_else(|| ServeError::Assembly("memory: ToolProvider not registered".into()))?;
    let agent_cfg = config
        .dreamer_agent(&section.dreamer.agent)
        .ok_or_else(|| {
            ServeError::Assembly(format!(
                "memory.dreamer.agent `{}` names no configured agent",
                section.dreamer.agent
            ))
        })?;
    // The dreamer's `tools:` list filters the mounted surface —
    // fail-closed against typos, exactly like the default agent's.
    let unmatched = kian_loop::tools::unmatched_tool_names(&agent_cfg.tools, &tools.schemas());
    if !unmatched.is_empty() {
        return Err(ServeError::Assembly(format!(
            "memory.dreamer agent `{}` lists tools not mounted by the tool provider: {unmatched:?}",
            agent_cfg.id
        )));
    }
    let tools = Arc::new(kian_loop::tools::FilteredTools::new(
        tools,
        &agent_cfg.tools,
    ));
    let agent = config
        .dreamer_agent_def(&section.dreamer.agent)
        .expect("validated: the agent id resolves");
    let react = ReActLoop::with_evidence_gate(
        agent,
        registry,
        tools,
        policy as Arc<dyn kian_core::seams::RecoveryPolicySource>,
        ReActConfig {
            slot: kian_core::model::SlotName("main".into()),
            max_iterations: config.drain.max_iterations,
            budget_scope: kian_loop::BudgetScope::Lifetime,
            vision: kian_loop::VisionBudget::default(),
            max_request_bytes: Default::default(),
            permissions: agent_cfg.permissions.clone(),
        },
        agent_cfg.evidence_gate.clone(),
    );
    let carry = Arc::new(crate::memory::StorePredecessorNotes::new(store));
    Ok(Arc::new(
        kian_memory::DreamDriver::new(react, section.dreamer.caps())
            .with_redactor(redactor)
            .with_predecessor_notes(carry),
    ))
}

// ---------------------------------------------------------------------------
// WebhookPlane: the inbound surface's sole capability (verify +
// hand the verified delivery to the subscription pipeline — an inbox
// write, control-plane-legal)
// ---------------------------------------------------------------------------

impl WebhookPlane for Server {
    fn ingest_verified_github(
        &self,
        event_type: String,
        delivery_id: String,
        body: serde_json::Value,
    ) -> BoxFuture<'_, Result<usize, WebhookError>> {
        Box::pin(async move {
            // The receiver module authenticated the bytes; the channel
            // maps + dedupes them, and the subscription consumers
            // (started after the inbox rebuild) do the admitting. This
            // implementation only routes between the two — it touches
            // no execution surface itself.
            let Some(runtime) = self.bundle.as_ref() else {
                return Err(WebhookError(
                    "github webhook delivered but the superagent assembly is not running".into(),
                ));
            };
            runtime
                .ingest_github(&event_type, &delivery_id, &body)
                .map_err(WebhookError)
        })
    }
}

// ---------------------------------------------------------------------------
// GET /healthz — liveness (API-CONTRACT §1.1, ADR-076)
// ---------------------------------------------------------------------------

fn health_router() -> axum::Router {
    axum::Router::new().route("/healthz", axum::routing::get(health_handler))
}

/// Liveness, not readiness: the answer comes from the process alone —
/// no store read, no projection, no token — so a supervisor can tell a
/// serving listener from a wedged one without paying the derived
/// surfaces' cost. `/metrics` stays the observability surface and is
/// never a liveness signal (ADR-076).
async fn health_handler() -> (axum::http::StatusCode, axum::Json<serde_json::Value>) {
    (
        axum::http::StatusCode::OK,
        axum::Json(serde_json::json!({
            "ok": true,
            "version": crate::VERSION,
        })),
    )
}

// ---------------------------------------------------------------------------
// GET /metrics — observability (engine counters + cache report)
// ---------------------------------------------------------------------------

fn metrics_router(server: Arc<Server>) -> axum::Router {
    axum::Router::new()
        .route("/metrics", axum::routing::get(metrics_handler))
        .with_state(server)
}

// ---------------------------------------------------------------------------
// GET /workers — the live worker board (WORKER-MODEL §2.1, ADR-134)
// ---------------------------------------------------------------------------

fn workers_router(server: Arc<Server>) -> axum::Router {
    axum::Router::new()
        .route("/workers", axum::routing::get(worker_board_handler))
        .with_state(server)
}

/// A display overlay over the serving process's live membership directory,
/// sampled once per request. It carries no authority: admission, routing,
/// busy selection and release keep reading the directory directly. The
/// kernel only frames and serializes; the bundle answers the facts, so a
/// server without the bundle has no honest answer and says 404.
async fn worker_board_handler(
    axum::extract::State(server): axum::extract::State<Arc<Server>>,
) -> axum::response::Response {
    let Some(bundle) = server.bundle_runtime().map(Arc::clone) else {
        return worker_board_error(
            axum::http::StatusCode::NOT_FOUND,
            "worker_board_unavailable",
            "this server mounts no capability bundle, so it has no worker board",
        );
    };
    worker_board_reply(bundle.worker_board(&server.store).await)
}

/// The three honest outcomes of a board sample, split from the handler so the
/// status/code mapping is unit-testable without assembling a bundle:
/// 200 with the body, 503 when no worker surface is configured (an empty
/// board would read as a real zero), 500 when the durable registry read
/// failed (the live directory alone would be a partial union).
fn worker_board_reply(
    board: Result<serde_json::Value, WorkerBoardError>,
) -> axum::response::Response {
    match board {
        Ok(board) => {
            use axum::response::IntoResponse;
            axum::Json(board).into_response()
        }
        Err(error) => {
            let (status, code) = match error {
                WorkerBoardError::Unconfigured => (
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    "worker_board_unconfigured",
                ),
                WorkerBoardError::Registry(_) => (
                    axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                    "worker_board_unreadable",
                ),
            };
            worker_board_error(status, code, &error.to_string())
        }
    }
}

fn worker_board_error(
    status: axum::http::StatusCode,
    code: &str,
    message: &str,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    (
        status,
        axum::Json(serde_json::json!({
            "error": {
                "code": code,
                "message": message,
            },
        })),
    )
        .into_response()
}

/// Read-only observability: engine counters plus the
/// cache-byte stability report derived from the event stream —
/// a pure projection, so it is as durable as the log itself. With the
/// superagent assembly mounted, the fragment adds evidence-verdict,
/// subscription, channel-policy and watchdog counters.
///
/// A scrape never replays the store. The cache and usage aggregates come
/// from the fresh views when the read model publishes them; otherwise they
/// answer a `degraded` marker and the honest full-scan fold stays behind an
/// explicit `?full=1`. That fold is O(store bytes), so it belongs to an
/// operator who asked for it, never to a monitor scraping on a timer.
#[derive(serde::Deserialize)]
struct MetricsQuery {
    /// `?full=1` opts into the full-scan fold.
    full: Option<String>,
}

/// The cache/usage answer when the projection would need a full scan:
/// an explicit gap, never a silent zero.
fn degraded_metrics() -> serde_json::Value {
    serde_json::json!({
        "degraded": "views_unavailable",
        "hint": "pass ?full=1 to fold the whole store (O(store bytes))",
    })
}

async fn metrics_handler(
    axum::extract::State(server): axum::extract::State<Arc<Server>>,
    axum::extract::Query(query): axum::extract::Query<MetricsQuery>,
) -> axum::response::Response {
    use axum::response::IntoResponse;

    let engine =
        serde_json::to_value(server.engine.metrics().snapshot()).unwrap_or(serde_json::Value::Null);
    let full = matches!(query.full.as_deref(), Some("1") | Some("true"));
    let cache = if full {
        match crate::cache_metrics::cache_stats_report(&server.store, None, server.views_enabled)
            .await
        {
            Ok(report) => serde_json::to_value(report).unwrap_or(serde_json::Value::Null),
            Err(e) => serde_json::json!({"error": e.to_string()}),
        }
    } else {
        match crate::cache_metrics::cache_stats_report_bounded(&server.store, server.views_enabled)
            .await
        {
            Ok(Some(report)) => serde_json::to_value(report).unwrap_or(serde_json::Value::Null),
            Ok(None) => degraded_metrics(),
            Err(e) => serde_json::json!({"error": e.to_string()}),
        }
    };
    // the usage aggregate, derived on read from `turn/end` payloads
    // (pure projection — no drain ever bumps a counter).
    let usage = if full {
        match crate::usage_metrics::usage_stats_report(&server.store, None, server.views_enabled)
            .await
        {
            Ok(report) => serde_json::to_value(report).unwrap_or(serde_json::Value::Null),
            Err(e) => serde_json::json!({"error": e.to_string()}),
        }
    } else {
        match crate::usage_metrics::usage_stats_report_bounded(&server.store, server.views_enabled)
            .await
        {
            Ok(Some(report)) => serde_json::to_value(report).unwrap_or(serde_json::Value::Null),
            Ok(None) => degraded_metrics(),
            Err(e) => serde_json::json!({"error": e.to_string()}),
        }
    };
    let superagent = match &server.bundle {
        Some(runtime) => runtime.metrics_fragment(&server.store).await,
        None => serde_json::Value::Null,
    };
    let jobs = job_metrics::report(&server.store).await;
    // the dream counters (present iff a `memory:` section assembled;
    // pure reads of the shared driver's atomics).
    let memory = match &server.memory {
        Some(assembly) => assembly.metrics_report(),
        None => serde_json::Value::Null,
    };
    // the fan-in event-stream gauges (READ-MODEL §4.2 / API-CONTRACT
    // §6): open `GET /events` connections, the sessions they still
    // watch, and the frames they have emitted (process-local, like
    // `engine`).
    let event_stream =
        serde_json::to_value(server.event_stream.snapshot()).unwrap_or(serde_json::Value::Null);
    (
        axum::http::StatusCode::OK,
        axum::Json(serde_json::json!({
            "engine": engine,
            "pending_wake_depth": server.engine.pending_wake_depth(),
            "cache": cache,
            "usage": usage,
            "superagent": superagent,
            "jobs": jobs,
            "memory": memory,
            "event_stream": event_stream,
        })),
    )
        .into_response()
}
#[cfg(test)]
mod worker_board_tests {
    use super::*;

    async fn read(response: axum::response::Response) -> (u16, serde_json::Value) {
        let status = response.status().as_u16();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .expect("body");
        (status, serde_json::from_slice(&bytes).expect("json"))
    }

    #[tokio::test]
    async fn a_sampled_board_answers_200_with_the_payload() {
        let board = serde_json::json!({"view": "live", "now_ms": 5, "offline_after_ms": 30_000, "workers": []});
        let (status, body) = read(worker_board_reply(Ok(board))).await;
        assert_eq!(status, 200);
        assert_eq!(body["view"], "live");
        assert_eq!(body["workers"], serde_json::json!([]));
    }

    #[tokio::test]
    async fn an_unconfigured_board_answers_503_never_an_empty_board() {
        let (status, body) = read(worker_board_reply(Err(WorkerBoardError::Unconfigured))).await;
        assert_eq!(status, 503);
        assert_eq!(body["error"]["code"], "worker_board_unconfigured");
        assert!(body.get("workers").is_none());
    }

    #[tokio::test]
    async fn an_unreadable_registry_answers_500_with_the_code() {
        let (status, body) = read(worker_board_reply(Err(WorkerBoardError::Registry(
            "db locked".into(),
        ))))
        .await;
        assert_eq!(status, 500);
        assert_eq!(body["error"]["code"], "worker_board_unreadable");
        assert!(
            body["error"]["message"]
                .as_str()
                .expect("message")
                .contains("db locked")
        );
    }
}
