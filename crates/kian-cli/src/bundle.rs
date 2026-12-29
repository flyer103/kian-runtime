//! The kernel-side handle to an assembled capability bundle.
//!
//! A bundle - the super-agent Router/Worker assembly today, an
//! out-of-tree equivalent tomorrow - owns policy. The kernel owns the
//! durable execution semantics. This trait is the only surface the
//! kernel keeps for a bundle: the read planes that must stay merged
//! into the kernel's HTTP router (`/metrics` fragment, the GitHub
//! webhook hand-off, the mock-channel op) plus the downcast escape
//! hatch an embedder or test uses when it owns the concrete type.
//!
//! It names no bundle type, so assembly can be handed a runtime the
//! kernel never constructed ([ADR-109](../design/decisions/ADR-109-bundle-runtime-handle.md)).

use std::any::Any;
use std::sync::Arc;

use futures::future::BoxFuture;
use kian_core::model::SessionId;
use kian_core::secrets::SecretRedactor;
use kian_orchestrator::{DrainCtx, Engine};
use kian_plugin::{Ctx, PluginSet};
use kian_store::{ArtifactStore, EventStore, InboxError};
use kian_superagent::rearm::ResidentStream;

use crate::config::ServeConfig;
use crate::host::HostChannels;
use crate::media_edge::MediaEdge;
use crate::superagent::{SharedLoopDriver, StartupOrder};
use crate::webhook::WebhookLimits;

/// One mock-channel injection. The kernel renders the ops receipt from
/// it, so the wire type never crosses the trait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InjectedMock {
    /// The injected event's id (the subscription admit's idempotency
    /// key - re-injecting the same id can never double-admit).
    pub event_id: String,
    pub channel: String,
    pub topic: Option<String>,
}

/// The assembled bundle the kernel serves, as a trait object.
pub trait BundleRuntime: Send + Sync + 'static {
    /// The `/metrics` bundle fragment (a pure projection of committed
    /// streams; the kernel never fabricates counters).
    fn metrics_fragment<'a>(&'a self, store: &'a EventStore) -> BoxFuture<'a, serde_json::Value>;

    /// The configured mock-channel names (for the honest op error).
    fn mock_channels(&self) -> Vec<String>;

    /// Inject one demo event; `None` when `channel` is not a mock
    /// channel (the caller turns that into an ops refusal).
    fn inject_mock(
        &self,
        channel: &str,
        topic: Option<&str>,
        payload: serde_json::Value,
    ) -> Option<InjectedMock>;

    /// Hand one verified GitHub delivery to the configured adapter.
    fn ingest_github(
        &self,
        event_type: &str,
        delivery_id: &str,
        body: &serde_json::Value,
    ) -> Result<usize, String>;

    /// The live worker board [WORKER-MODEL §2.1, API-CONTRACT §5.6,
    /// ADR-134]: one read-only snapshot of the serving process's live
    /// membership directory plus the durable registry display cache. The
    /// kernel serializes it and names no execution symbol; the bundle owns
    /// every membership fact.
    fn worker_board<'a>(
        &'a self,
        store: &'a EventStore,
    ) -> BoxFuture<'a, Result<serde_json::Value, WorkerBoardError>>;

    /// Recover the concrete runtime type. The kernel itself never names
    /// it; an embedder or e2e test that assembled the bundle owns it.
    fn as_any(&self) -> &dyn Any;
}

/// Why the live worker board could not be produced (the honest "cannot
/// answer" spellings of [`GET /workers`](crate::server::Server::router)).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WorkerBoardError {
    /// The bundle assembled but carries no worker surface (neither an
    /// `endpoints:` nor a `workers:` section): there are no members to
    /// sample, and an empty board would read as a real "zero".
    #[error("no worker surface is configured (no `endpoints:` or `workers:` section)")]
    Unconfigured,
    /// The durable registry read failed. The live directory alone would
    /// be a partial union, so the board refuses instead of guessing.
    #[error("worker registry read: {0}")]
    Registry(String),
}

/// Kernel-owned factory for the resident re-arm walk (ADR-112).
///
/// The walk reads the store and follows the archived markers, which is store
/// semantics the kernel keeps. It lends that read as a closure so a bundle
/// never needs the inbox internals of [`crate::rotation::resident_stream`].
pub type RotationStreamFn =
    dyn Fn(SessionId) -> BoxFuture<'static, Result<ResidentStream, InboxError>> + Send + Sync;

/// What the kernel lends a bundle during assembly, before activation.
///
/// Mirrors [`crate::host::AssemblyContext`] and adds the mid-assembly handles
/// that are not typed `Ctx` services yet (ADR-107): the opened store, the
/// artifact store, the media edge, the claimed host channels and the re-arm
/// factory. Everything here is borrowed for the duration of the call - the
/// returned [`BundleAssembly`] must own whatever it keeps (ADR-112).
pub struct BundleSeamInput<'a> {
    /// The validated configuration being assembled.
    pub config: &'a ServeConfig,
    /// The opened event store.
    pub store: &'a EventStore,
    /// The content-addressed artifact store, when `artifacts:` is configured.
    pub artifact_store: Option<&'a Arc<ArtifactStore>>,
    /// The assembled media edge, when the host contributed one.
    pub media_edge: Option<&'a Arc<MediaEdge>>,
    /// The hook bus (mounted on the workers by the bundle's own plugins).
    pub hooks: &'a kian_plugin::hooks::HookBus,
    /// The assembly's startup-order recorder.
    pub startup_order: &'a StartupOrder,
    /// The channel adapters the host claimed.
    pub channels: &'a HostChannels,
    /// The assembly's secret redactor (extended by `secret_env_names`).
    pub redactor: &'a SecretRedactor,
    /// The plugin set, open for registration until `plugins.activate`.
    pub plugins: &'a mut PluginSet,
    /// The typed service registry the contribution may extend.
    pub ctx: &'a mut Ctx,
    /// The resident re-arm walk, borrowed from the kernel.
    pub rotation_stream: &'a Arc<RotationStreamFn>,
    /// The named harness mounts the host contributes (ADR-119).
    pub harnesses: Option<&'a crate::host::HarnessContribution>,
}

/// The `Server` fields a bundle supplies (ADR-112).
///
/// `Server`'s fields are private, so the kernel copies this value while it
/// builds the server. Every field is the bundle's own derivable state (the
/// GitHub webhook contract and the child-inactivity plan); the kernel keeps
/// the tickers that consume them.
#[derive(Default)]
pub struct BundleServerFields {
    /// The GitHub webhook secret, when a channel supplies one.
    pub webhook_secret: Option<String>,
    /// The GitHub webhook body/rate limits.
    pub webhook_limits: WebhookLimits,
    /// The child-inactivity plan: the live binding plus its limits.
    pub child_timeout: Option<(
        Arc<kian_superagent::ResidentBinding>,
        kian_superagent::MultiagentLimits,
    )>,
}

/// The handles a bundle's job policy borrows while building its conductor.
///
/// The kernel keeps the assembly edge (the one spawner, the mounted channel
/// registry, the worker directory) and lends it to the policy for the
/// duration of [`JobBundlePolicy::wire`]; the returned [`JobWiring`] owns
/// everything it keeps.
pub struct JobWiringInput<'a> {
    /// The one spawner job runs dispatch their steps through.
    pub spawner: &'a Arc<kian_superagent::WorkerSpawner>,
    /// The mounted channel registry the conductor delivers through.
    pub channels: &'a kian_superagent::ChannelRegistry,
    /// The process worker catalogue, when the assembly has one.
    pub directory: Option<Arc<dyn kian_superagent::WorkerDirectoryPort>>,
}

/// What a bundle's job policy contributes to one mounted driver.
pub struct JobWiring {
    /// The conductor to mount; `None` keeps the honest unmounted path.
    pub job_side: Option<kian_superagent::job::conduct::JobLoopDriver<DrainCtx>>,
}

/// The kernel-owned job policy seam (ADR-117).
///
/// JOB-MODEL §5.3, §9.2 and §13 make the conductor, its ports and the
/// trigger coordinator policy rather than kernel semantics: a run is an
/// ordinary session and every port is an adapter over a kernel seam. A bundle
/// contributes that policy through this trait, so the kernel assembly mounts
/// the conductor without constructing one.
///
/// An absent policy is not an error: a job-marked stream then settles through
/// the honest unmounted path, exactly as a deployment with no job catalogue
/// does today.
pub trait JobBundlePolicy: Send + Sync + 'static {
    /// Build the conductor over the handles the kernel lends at apply time.
    fn wire(&self, input: JobWiringInput<'_>) -> JobWiring;

    /// Install the boot-resolved job catalogue into the policy's alert and
    /// trigger ports (the first installation wins, as before).
    fn install_catalog(&self, catalog: Arc<crate::job_config::JobCatalog>);

    /// The channel-event observer a declared job trigger needs, when the
    /// policy drives one.
    fn channel_observer(&self) -> Option<Arc<dyn kian_superagent::ChannelEventObserver>>;

    /// Reconcile the trigger cursors once the inbox rebuild has settled and
    /// arm whatever polling that reconciliation gates.
    fn initialize<'a>(&'a self) -> BoxFuture<'a, Result<(), String>>;

    /// The tool scope the policy adds to the worker loop (SELF-EVOLUTION-MODEL
    /// A18): `None` keeps the loop's tool surface byte-identical. The kernel
    /// only calls the hook; the scope and the tool it mounts are the bundle's.
    fn tool_scope(
        &self,
        _worker_provider: Arc<dyn kian_core::seams::ToolProvider>,
    ) -> Option<Arc<dyn kian_loop::react::ToolScope>> {
        None
    }
}

/// What the kernel lends a bundle after the engine exists (ADR-112).
///
/// The bundle's `start` returns the [`BundleRuntime`] the kernel erases into
/// [`crate::server::Server`]; everything else it needs (the boot rotation, the
/// capture hub, the channel registry) it already owns from assembly.
pub struct BundleStartInput<'a> {
    /// The assembled engine (the bundle never replaces it).
    pub engine: &'a Arc<Engine<SharedLoopDriver>>,
    /// The opened event store.
    pub store: &'a EventStore,
    /// The assembly's startup-order recorder.
    pub startup_order: &'a StartupOrder,
    /// The kernel-owned session bootstrap seam, when the memory plane built one.
    pub session_bootstrap: Option<&'a Arc<dyn kian_core::seams::SessionBootstrap>>,
}

/// A bundle assembled by an extension host (ADR-112).
///
/// The kernel drives it in two phases: [`ExtensionHost::assemble`](crate::host::ExtensionHost::assemble)
/// builds it before `plugins.activate`, then the kernel asks it for the driver,
/// installs its inbox, copies its server fields, keeps its resident rotation
/// and finally calls [`Self::start`] once the engine exists. Object-safe on
/// purpose: the kernel never names a bundle-owned type.
pub trait BundleAssembly: Send + Sync + 'static {
    /// The drain driver the engine runs (the kernel erases it once). The
    /// activated registry is the resolver: the bundle's own plugin supplied
    /// the services, so a missing registration is the bundle's error.
    fn driver(
        &self,
        ctx: &Ctx,
    ) -> Result<Arc<dyn kian_core::seams::LoopDriver<Ctx = DrainCtx>>, crate::server::ServeError>;

    /// Install the bundle's inbox into the engine (idempotent refusal kept).
    fn install_inbox(
        &self,
        ctx: &Ctx,
        engine: Arc<Engine<SharedLoopDriver>>,
    ) -> Result<(), crate::server::ServeError>;

    /// The Server fields this bundle supplies (the alert port learns its
    /// catalog here, like the kernel arm always did).
    fn server_fields(&self, ctx: &Ctx) -> BundleServerFields;

    /// Reconcile the bundle's trigger cursors right after the inbox rebuild
    /// and arm whatever polling that reconciliation gates. The kernel used to
    /// call the coordinator and spawn its ticker here; both are the bundle's
    /// (JOB-MODEL 7.4). Default: no coordinator, no polling.
    fn initialize<'a>(
        &'a self,
        _ctx: &'a Ctx,
    ) -> BoxFuture<'a, Result<(), crate::server::ServeError>> {
        Box::pin(async { Ok(()) })
    }

    /// The resident rotation ticker's state, when the bundle keeps residents.
    fn resident_rotation(
        &self,
        ctx: &Ctx,
        session_bootstrap: Option<&Arc<dyn kian_core::seams::SessionBootstrap>>,
    ) -> Result<Option<Arc<crate::rotation::RuntimeRotation>>, crate::server::ServeError>;

    /// Start the bundle's background services and hand back its runtime.
    fn start<'a>(
        self: Box<Self>,
        ctx: &'a Ctx,
        input: BundleStartInput<'a>,
    ) -> BoxFuture<'a, Result<Option<Arc<dyn BundleRuntime>>, crate::server::ServeError>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use kian_core::seams::{LoopDriver, LoopOutcome};

    struct NoopDriver;

    impl LoopDriver for NoopDriver {
        type Ctx = DrainCtx;

        fn drive(&self, _ctx: DrainCtx) -> futures::stream::BoxStream<'static, LoopOutcome> {
            futures::stream::empty().boxed()
        }
    }

    struct StubBundle {
        driver: Arc<NoopDriver>,
    }

    impl BundleAssembly for StubBundle {
        fn driver(
            &self,
            _ctx: &Ctx,
        ) -> Result<Arc<dyn LoopDriver<Ctx = DrainCtx>>, crate::server::ServeError> {
            Ok(self.driver.clone())
        }

        fn install_inbox(
            &self,
            _ctx: &Ctx,
            _engine: Arc<Engine<SharedLoopDriver>>,
        ) -> Result<(), crate::server::ServeError> {
            Ok(())
        }

        fn server_fields(&self, _ctx: &Ctx) -> BundleServerFields {
            BundleServerFields::default()
        }

        fn resident_rotation(
            &self,
            _ctx: &Ctx,
            _session_bootstrap: Option<&Arc<dyn kian_core::seams::SessionBootstrap>>,
        ) -> Result<Option<Arc<crate::rotation::RuntimeRotation>>, crate::server::ServeError>
        {
            Ok(None)
        }

        fn start<'a>(
            self: Box<Self>,
            _ctx: &'a Ctx,
            _input: BundleStartInput<'a>,
        ) -> BoxFuture<'a, Result<Option<Arc<dyn BundleRuntime>>, crate::server::ServeError>>
        {
            Box::pin(async { Ok(None) })
        }
    }

    #[test]
    fn the_bundle_assembly_seam_is_object_safe_and_defaults_to_an_empty_contribution() {
        let bundle: Box<dyn BundleAssembly> = Box::new(StubBundle {
            driver: Arc::new(NoopDriver),
        });
        let ctx = Ctx::new();
        let fields = bundle.server_fields(&ctx);
        assert!(fields.webhook_secret.is_none());
        assert!(fields.child_timeout.is_none());
        assert_eq!(
            fields.webhook_limits.max_body_bytes,
            WebhookLimits::default().max_body_bytes
        );
        assert!(bundle.resident_rotation(&ctx, None).unwrap().is_none());
        let _ = bundle.driver(&ctx).unwrap();
    }
}
