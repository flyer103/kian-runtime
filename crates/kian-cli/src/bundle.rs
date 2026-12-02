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

use futures::future::BoxFuture;
use kian_store::EventStore;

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

    /// Recover the concrete runtime type. The kernel itself never names
    /// it; an embedder or e2e test that assembled the bundle owns it.
    fn as_any(&self) -> &dyn Any;
}
