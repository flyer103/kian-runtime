//! The harness bridges and the credential helper the reference bundle wires.
//!
//! Moved verbatim from the kernel assembly crate (ADR-113): the kernel names no
//! harness adapter once the bundle leaves, so the mounts and the env lookup
//! travel with the bundle.
//!
//! Every mount is erased behind the out-of-tree loop port (ADR-119): the bundle
//! adapts each driver's narrow drain port onto the engine's drain handle
//! (harness_ctx) and the kernel holds only handles.

use std::collections::BTreeMap;
use std::sync::Arc;

use kian_cli::config::DshHarnessConfig;
use kian_cli::config::HarnessKey;
use kian_cli::server::ServeError;
use kian_core::seams::ExtensionLoopDriver;

use crate::harness_ctx::{ErasedBridgeDriver, ErasedDshDriver};

pub(crate) fn env_credential(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.trim().is_empty())
}

pub(crate) fn assemble_harness_mounts(
    sa: &kian_cli::config::SuperAgentConfig,
    capture_hub: Option<&Arc<kian_cli::capture::CaptureHub>>,
    hooks: &kian_plugin::hooks::HookBus,
    markers: kian_cli::superagent::BridgeMarkers,
    harnesses: Option<&kian_cli::host::HarnessContribution>,
) -> Result<kian_cli::superagent::HarnessMounts, ServeError> {
    let capture_base = capture_hub.map(|hub| hub.base_url());
    // ADR-119: the names the config declares. A host-contributed mount that
    // names anything else is refused rather than mounted where no template
    // can select it.
    let mut declared: BTreeMap<String, HarnessKey> = BTreeMap::new();
    let mut drivers: BTreeMap<String, Arc<dyn ExtensionLoopDriver>> = BTreeMap::new();
    for mount in sa.harness.bridge_mounts().map_err(ServeError::Config)? {
        let (key, factory, labels): (
            HarnessKey,
            Arc<dyn kian_harness::SessionFactory>,
            kian_harness::MapLabels,
        ) = match mount.kind {
            kian_cli::config::BridgeKind::Claude(mut config) => {
                config.capture_base = capture_base.clone();
                let labels = kian_harness::MapLabels {
                    slot: "main".to_owned(),
                    provider: "claude-code".to_owned(),
                    model: config
                        .model
                        .clone()
                        .unwrap_or_else(|| "harness-default".to_owned()),
                };
                (
                    HarnessKey::Claude,
                    Arc::new(kian_claude::ClaudeAdapter::new(config)),
                    labels,
                )
            }
            kian_cli::config::BridgeKind::Codex(mut config) => {
                config.capture_base = capture_base.clone();
                let labels = kian_harness::MapLabels {
                    slot: "main".to_owned(),
                    provider: "codex".to_owned(),
                    model: config
                        .model
                        .clone()
                        .unwrap_or_else(|| "harness-default".to_owned()),
                };
                (
                    HarnessKey::Codex,
                    Arc::new(kian_codex::CodexAdapter::new(config)),
                    labels,
                )
            }
        };
        let mut driver = kian_harness::BridgeDriver::new(
            factory,
            kian_harness::BridgeDriverConfig {
                policy: mount.policy,
                max_steps: mount.max_steps,
                labels,
                step_timeout_ms: mount.step_timeout_ms,
            },
        )
        .with_tool_pre_port(
            Arc::new(kian_cli::harness_hooks::BusToolPre::new(hooks.clone()))
                as Arc<dyn kian_harness::ToolPrePort>,
        );
        if let Some(hub) = capture_hub {
            driver =
                driver.with_capture_source(Arc::clone(hub) as Arc<dyn kian_harness::CaptureSource>);
        }
        drivers.insert(
            key.config_key().to_owned(),
            Arc::new(ErasedBridgeDriver::new(Arc::new(driver))),
        );
        declared.insert(key.config_key().to_owned(), key);
    }
    if let Some(config) = sa
        .harness
        .dsh
        .as_ref()
        .map(DshHarnessConfig::to_runtime)
        .transpose()?
    {
        drivers.insert(
            HarnessKey::Dsh.config_key().to_owned(),
            Arc::new(ErasedDshDriver::new(Arc::new(kian_dsh::DshDriver::new(
                config,
            )))),
        );
        declared.insert(HarnessKey::Dsh.config_key().to_owned(), HarnessKey::Dsh);
    }
    // ADR-119: a contributed mount shadows the in-tree adapter of the same
    // name; the kernel keeps the selection and the marker bytes. Fail-closed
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
