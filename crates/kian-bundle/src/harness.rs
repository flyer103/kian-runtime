//! The harness mounts the reference bundle wires and the credential helper.
//!
//! Moved out of the kernel assembly crate (ADR-113, ADR-122). The adapter
//! crates are out of tree: this module no longer builds bridge drivers. It
//! reconciles the harness names the config declares with the drivers the
//! extension host contributes, and hands the kernel one map of erased
//! handles. The kernel keeps the closed grammar, the per-worker and
//! per-roster selection, and the session/created bridge markers; the host
//! keeps the adapters.

use std::collections::BTreeMap;
use std::sync::Arc;

use kian_cli::config::HarnessKey;
use kian_cli::server::ServeError;
use kian_core::seams::ExtensionLoopDriver;

pub(crate) fn env_credential(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.trim().is_empty())
}

pub(crate) fn assemble_harness_mounts(
    sa: &kian_cli::config::SuperAgentConfig,
    markers: kian_cli::superagent::BridgeMarkers,
    harnesses: Option<&kian_cli::host::HarnessContribution>,
) -> Result<kian_cli::superagent::HarnessMounts, ServeError> {
    // ADR-122: the names the config declares. Every declared harness must be
    // supplied by the host; a declared harness with no driver would select a
    // mount that does not exist, so assembly refuses instead.
    let mut declared: BTreeMap<String, HarnessKey> = BTreeMap::new();
    for key in HarnessKey::ALL {
        if key != HarnessKey::Kian && sa.harness.declared(key) {
            declared.insert(key.config_key().to_owned(), key);
        }
    }
    let mut drivers: BTreeMap<String, Arc<dyn ExtensionLoopDriver>> = BTreeMap::new();
    // ADR-119: contributed mounts shadow in-tree adapters by name. Fail-closed
    // on an undeclared name, and never on kian (the built-in loop is not a
    // mount).
    if let Some(contribution) = harnesses {
        for (name, driver) in &contribution.drivers {
            let key = HarnessKey::parse(name).map_err(|e| {
                ServeError::Assembly(format!("extension harness mount {name}: {e}"))
            })?;
            if key == HarnessKey::Kian {
                return Err(ServeError::Assembly(
                    "extension harness mount kian: the built-in loop is not a mount".into(),
                ));
            }
            if !declared.contains_key(key.config_key()) {
                return Err(ServeError::Assembly(format!(
                    "extension harness mount {name} is not declared in superagent.harness (fail-closed)"
                )));
            }
            drivers.insert(key.config_key().to_owned(), Arc::clone(driver));
        }
    }
    for name in declared.keys() {
        if !drivers.contains_key(name) {
            return Err(ServeError::Assembly(format!(
                "the config declares superagent.harness.{name} but the extension host contributes no harness driver for it: the bridge adapters are out of tree (ADR-122)"
            )));
        }
    }
    let worker = sa.worker_harness_key().map_err(ServeError::Config)?;
    let per_agent = sa.per_agent_harness();
    let assignees = if per_agent {
        sa.roster_harness_keys().map_err(ServeError::Config)?
    } else {
        sa.roster
            .iter()
            .map(|entry| (entry.id.clone(), HarnessKey::Kian))
            .collect()
    };
    Ok(kian_cli::superagent::HarnessMounts {
        drivers,
        worker,
        assignees,
        markers,
        per_agent,
    })
}
