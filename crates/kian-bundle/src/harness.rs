//! The harness bridges and the credential helper the reference bundle wires.
//!
//! Moved verbatim from the kernel assembly crate (ADR-113): the kernel names no
//! harness adapter once the bundle leaves, so the mounts and the env lookup
//! travel with the bundle.

use kian_cli::config::DshHarnessConfig;
use kian_cli::server::ServeError;

pub(crate) fn env_credential(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.trim().is_empty())
}

pub(crate) fn assemble_harness_mounts(
    sa: &kian_cli::config::SuperAgentConfig,
    capture_hub: Option<&std::sync::Arc<kian_cli::capture::CaptureHub>>,
    hooks: &kian_plugin::hooks::HookBus,
    markers: kian_cli::superagent::BridgeMarkers,
) -> Result<kian_cli::superagent::HarnessMounts, ServeError> {
    use kian_cli::config::HarnessKey;
    let capture_base = capture_hub.map(|hub| hub.base_url());
    let mut bridges: std::collections::BTreeMap<
        HarnessKey,
        std::sync::Arc<kian_harness::BridgeDriver>,
    > = std::collections::BTreeMap::new();
    for mount in sa.harness.bridge_mounts().map_err(ServeError::Config)? {
        let (key, factory, labels): (
            HarnessKey,
            std::sync::Arc<dyn kian_harness::SessionFactory>,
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
                    std::sync::Arc::new(kian_claude::ClaudeAdapter::new(config)),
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
                    std::sync::Arc::new(kian_codex::CodexAdapter::new(config)),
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
            std::sync::Arc::new(kian_cli::harness_hooks::BusToolPre::new(hooks.clone()))
                as std::sync::Arc<dyn kian_harness::ToolPrePort>,
        );
        if let Some(hub) = capture_hub {
            driver =
                driver
                    .with_capture_source(std::sync::Arc::clone(hub)
                        as std::sync::Arc<dyn kian_harness::CaptureSource>);
        }
        bridges.insert(key, std::sync::Arc::new(driver));
    }
    let dsh = sa
        .harness
        .dsh
        .as_ref()
        .map(DshHarnessConfig::to_runtime)
        .transpose()?
        .map(|config| std::sync::Arc::new(kian_dsh::DshDriver::new(config)));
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
        bridges,
        dsh,
        worker,
        assignees,
        markers,
        per_agent,
    })
}
