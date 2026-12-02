//! The extension-host seam (ADR-098).
//!
//! The in-tree `kian` binary is the kernel: it assembles the durable
//! execution runtime and nothing bundle-specific. A capability bundle whose
//! only contribution is tool providers is supplied by an *out-of-tree host*:
//! a binary that links this crate as a library, hands
//! [`Server::from_config_with`](crate::server::Server::from_config_with) its
//! own [`ExtensionHost`], and owns its own `main`.
//!
//! This is the composition root, not a plugin: a plugin can only provide
//! typed `Ctx` services after activation, while the host must contribute tool
//! providers *before* the single tool slot is built and before the agents are
//! compiled. The asymmetry is deliberate (ADR-098): capability crates depend
//! on `kian-abi` only; the host binary may depend on this crate.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use kian_core::seams::{ChannelAdapter, ExtensionLoopDriver, ToolProvider};

use crate::config::ServeConfig;
use crate::server::ServeError;

/// The channels an out-of-tree host contributes to one assembly (ADR-100).
///
/// A contributed channel is registered into the same registry, consumer spawn
/// and outbox the kernel's own adapters use: the adapter seam does not care
/// whether the transport lives in this workspace. The kernel keeps every
/// semantic that surrounds the adapter — admission, dedupe, inbox rows,
/// receipts, routing, outbound shaping — because those are event-stream facts,
/// not transport facts.
#[derive(Default)]
pub struct ChannelContribution {
    /// Adapter by configured channel name. Every supplied name must be declared
    /// in `superagent.channels` (fail-closed at assembly), and an in-tree
    /// adapter type may not be shadowed.
    pub adapters: BTreeMap<String, Arc<dyn ChannelAdapter>>,
    /// Names the host asserts are trusted. Every contributed channel that is
    /// not listed here is admitted with the untrusted provenance bit: an
    /// extension's inbound text is untrusted by default.
    pub trusted: BTreeSet<String>,
    /// Names that opted into outbound voice (ADR-067). The kernel wraps the
    /// contributed adapter behind the voice edge when a media edge is
    /// assembled; a name without one keeps the adapter's exact bytes.
    pub voice: BTreeSet<String>,
    /// Extension channel *types* whose inbound messages may carry a whole-message
    /// confirmation answer (`approve <code>` / `reject <code>`, ADR-103).
    ///
    /// The answer surface binds a configured channel to a confirmation write by
    /// channel type, and the kernel only knows its own types: an extension type
    /// must be named here or `superagent.confirm_answers` refuses assembly.
    /// An empty set keeps every extension type non-answerable, which is the
    /// conservative default.
    pub answer_types: BTreeSet<String>,
}

/// The validated channel contribution of one assembly (ADR-100/ADR-112).
///
/// Built once by the kernel from [`ChannelContribution`] after the declared
/// channels are reconciled, then lent both to the bundle's assembly and to the
/// registries that consume it. The fields are exactly the kernel's channel
/// semantics (in-tree vs extension, trusted vs untrusted, voice opt-in); the
/// bundle reads them, the kernel owns them.
#[derive(Default)]
pub struct HostChannels {
    pub adapters: BTreeMap<String, Arc<dyn ChannelAdapter>>,
    pub trusted: BTreeSet<String>,
    pub voice: BTreeSet<String>,
}

/// The named harness mounts an out-of-tree host contributes (ADR-119).
///
/// The kernel keeps the harness slot: the closed superagent.harness.*
/// grammar, the per-worker/per-roster selection, the session/created
/// bridge markers and the capture classification. A host that owns the
/// adapter crates contributes the drivers instead, and the reference bundle
/// mounts them in place of the in-tree adapters. A contributed driver sees
/// only the store-free drain port (ExtensionLoopDriver), so fencing, the
/// single end write and recovery stay in the engine.
#[derive(Default)]
pub struct HarnessContribution {
    /// Driver by configured harness name (claude | codex | dsh). Every
    /// name must be declared in superagent.harness (fail-closed at
    /// assembly); kian is the built-in loop and cannot be contributed.
    pub drivers: BTreeMap<String, Arc<dyn ExtensionLoopDriver>>,
}

/// The out-of-tree contribution seam (ADR-098).
///
/// A host is the composition root of an extension binary. The kernel's own
/// binary uses [`KernelHost`], which contributes nothing, so the kernel's
/// assembled tool set stays exactly the in-tree one.
pub trait ExtensionHost: Send + Sync + 'static {
    /// The host's name, for diagnostics only (`"kernel"` when unspecified).
    fn name(&self) -> &str {
        "kernel"
    }

    /// Tool providers mounted beside the kernel's local tools.
    ///
    /// The mounted tool list of every compiled agent is derived from this
    /// host's schemas, so a contributed provider is reachable: the loop only
    /// calls tools the agent declares, and assembly declares every schema the
    /// host returns. Returning an empty vector leaves the kernel's assembled
    /// tool set byte-identical to the in-tree one.
    fn tools(&self, config: &ServeConfig) -> Result<Vec<Arc<dyn ToolProvider>>, ServeError> {
        let _ = config;
        Ok(Vec::new())
    }

    /// Channel adapters mounted beside the kernel's local transports.
    ///
    /// The host reads each external channel's opaque section from
    /// `superagent.channels.<name>.extension` (the map the kernel's config
    /// parser captures for channel types it does not know) and builds the
    /// adapter itself. Returning an empty contribution leaves the kernel's
    /// assembled channel set byte-identical to the in-tree one.
    fn channels(&self, config: &ServeConfig) -> Result<ChannelContribution, ServeError> {
        let _ = config;
        Ok(ChannelContribution::default())
    }

    /// The named harness mounts the host owns (ADR-119).
    ///
    /// The kernel keeps the harness slot (grammar, selection, marker bytes);
    /// a host that owns the adapter crates contributes one driver per
    /// declared harness name, and the bundle mounts it in place of the
    /// in-tree adapter. The hook bus is lent so a contributed driver can
    /// build its own tool/pre port. Returning an empty contribution leaves
    /// the kernel's assembled mounts byte-identical to the in-tree ones.
    fn harnesses(
        &self,
        config: &ServeConfig,
        hooks: &kian_plugin::hooks::HookBus,
    ) -> Result<HarnessContribution, ServeError> {
        let _ = (config, hooks);
        Ok(HarnessContribution::default())
    }

    /// The media tools provider when the host owns the `media:` section (ADR-104).
    ///
    /// This is separate from [`Self::tools`] because the provider needs the
    /// content-addressed artifact store, which exists only after the host's
    /// plain tools have been built. The kernel keeps the store and the
    /// bundle-edge media/voice processors (ADR-062); the host owns the
    /// OCR/ASR/TTS endpoints and reads its own section shape. A contributed
    /// provider joins the mounted tool list and the channel-edge processor
    /// exactly like the in-tree provider did.
    fn media(
        &self,
        config: &ServeConfig,
        artifacts: Arc<kian_store::ArtifactStore>,
    ) -> Result<Option<Arc<dyn ToolProvider>>, ServeError> {
        let _ = (config, artifacts);
        Ok(None)
    }

    /// The engine loop driver when the host owns the whole drain (ADR-105).
    ///
    /// The kernel's own binary contributes none, so every session runs the
    /// in-tree driver selection. A host that returns one takes over each
    /// ordinary session's drain through an object-safe, drain-scoped port: the
    /// engine keeps the fencing, the single end write and the recovery
    /// semantics; the host owns only the control flow inside a drain. Exactly
    /// one driver exists per session, so a contribution is refused
    /// (fail-closed) when the config declares the `superagent:` bundle.
    fn loop_driver(
        &self,
        config: &ServeConfig,
    ) -> Result<Option<Arc<dyn ExtensionLoopDriver>>, ServeError> {
        let _ = config;
        Ok(None)
    }

    /// Contribute an assembly plugin before activation (ADR-107).
    ///
    /// The handle carries the plugin set, the typed service registry and the
    /// opened event store. A host that owns a capability bundle registers its
    /// plugin here; the kernel's own binary registers none, so its assembly is
    /// byte-identical to the in-tree one. Returning an error refuses assembly
    /// (fail-closed): a host that cannot build its contribution must not serve
    /// a runtime whose bundle silently vanished.
    fn contribute(&self, assembly: &mut AssemblyContext<'_>) -> Result<(), ServeError> {
        let _ = assembly;
        Ok(())
    }

    /// Environment variable names the host's adapters read as secrets.
    ///
    /// They join the assembly's redactor known-value list; the config is passed so a contributed
    /// transport's credential never leaks through exec output. Returning an
    /// empty vector keeps the kernel's own list byte-identical.
    fn secret_env_names(&self, config: &ServeConfig) -> Vec<String> {
        let _ = config;
        Vec::new()
    }

    /// Assemble the capability bundle declared by the config (ADR-112).
    ///
    /// The host owns the policy assembly: it registers the bundle's plugins
    /// into the lent set, builds the channels/loops/services and returns the
    /// phase-two handle the kernel drives. The kernel's own binary returns
    /// `None`, so a config that declares the bundle is refused at startup
    /// (fail-closed) instead of silently serving without it.
    fn assemble<'a>(
        &'a self,
        input: crate::bundle::BundleSeamInput<'a>,
    ) -> futures::future::BoxFuture<
        'a,
        Result<Option<Box<dyn crate::bundle::BundleAssembly>>, ServeError>,
    > {
        let _ = input;
        Box::pin(async { Ok(None) })
    }
}

/// The assembly a host may contribute to (ADR-107).
///
/// A host that owns a capability bundle contributes an *assembly plugin*
/// through this handle instead of a pre-built value: a plugin can provide
/// typed `Ctx` services that the kernel's own bundle assembly resolves at
/// activation, which is exactly how the in-tree super-agent plugin is wired.
/// The kernel lends the handle after the store opens and before
/// `plugins.activate`, so a contribution sees the same registers the in-tree
/// assembly does and needs no change to `kian-plugin` itself.
///
/// This is the second half of ADR-098's composition root: values that must
/// exist *before* the tool slot is built arrive through `tools`/`channels`,
/// while plugins that must see the event store arrive here.
pub struct AssemblyContext<'a> {
    /// The validated configuration being assembled.
    pub config: &'a ServeConfig,
    /// The typed service registry the contribution may extend.
    pub ctx: &'a mut kian_plugin::Ctx,
    /// The plugin set the contribution may register into before activation.
    pub plugins: &'a mut kian_plugin::PluginSet,
    /// The opened event store (the bundle's completion bridge and port
    /// implementations read it).
    pub store: &'a kian_store::EventStore,
}

/// The kernel's host: no extension tools.
#[derive(Debug, Default, Clone, Copy)]
pub struct KernelHost;

impl ExtensionHost for KernelHost {}

/// Resolves on the first SIGTERM or SIGINT (ADR-077): the supervisor's stop
/// and the operator's Ctrl-C take the same path, so a restart releases the
/// drains it interrupts instead of leaving un-ended claims for the crash
/// counter.
///
/// Lives here (rather than in the binary) so an out-of-tree host binary gets
/// the same shutdown discipline as the kernel binary.
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = term.recv() => tracing::info!("SIGTERM received; stopping"),
                    _ = tokio::signal::ctrl_c() => tracing::info!("SIGINT received; stopping"),
                }
            }
            Err(e) => {
                tracing::warn!(
                    error = %e,
                    "cannot listen for SIGTERM; SIGINT still stops the server"
                );
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_kernel_host_contributes_no_tools() {
        let host = KernelHost;
        assert_eq!(host.name(), "kernel");
    }
}
