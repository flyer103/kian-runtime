//! The in-tree reference super-agent bundle (ADR-113).
//!
//! This crate owns the assembly that used to be inlined in
//! `kian_cli::server`: which agents to build, which channels to register, which
//! harness mounts to wire and which cron/job catalog the config lowers to. The
//! kernel keeps the durable semantics; this crate is the reference bundle that
//! the composition root links and hands to `Server::from_config_with`.

pub mod assembly;
pub mod capture;
pub mod cron;
mod harness;
mod harness_ctx;
mod harness_hooks;
pub mod job_cli;
pub mod job_policy;
pub mod job_runtime;
pub mod self_evidence;
pub mod self_verify;
pub mod selfdev_publish;
pub mod selfdev_tool;

use futures::future::BoxFuture;

use kian_cli::bundle::{BundleAssembly, BundleSeamInput};
use kian_cli::host::ExtensionHost;
use kian_cli::server::ServeError;

pub use assembly::SuperAgentAssembly;

/// The extension host that contributes the reference super-agent bundle.
pub struct BundleHost;

impl ExtensionHost for BundleHost {
    fn name(&self) -> &str {
        "superagent-bundle"
    }

    fn assemble<'a>(
        &'a self,
        input: BundleSeamInput<'a>,
    ) -> BoxFuture<'a, Result<Option<Box<dyn BundleAssembly>>, ServeError>> {
        Box::pin(assembly::assemble(input))
    }
}
