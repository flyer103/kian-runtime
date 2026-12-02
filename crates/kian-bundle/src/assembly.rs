//! The reference super-agent bundle assembly, out of the kernel assembly
//! crate (ADR-113).
//!
//! The kernel used to inline this: the Router/Worker agent construction, the
//! channel registry, the harness mounts, the capture hub, the webhook contract
//! and the cron/job catalog lowering. It now runs inside the composition root
//! that links this crate, while the kernel keeps every durable semantic (the
//! engine, the inbox install, the tickers, the start ordering).
//!
//! The seam is two-phase on purpose: `assemble` runs before plugins activate
//! (it registers the bundle plugin); the `BundleAssembly` methods run after,
//! because the services only exist once the registry is live.

use std::sync::Arc;

use crate::cron::worktree::WorktreeDispatcher;
use futures::future::BoxFuture;
use kian_cli::bundle::{
    BundleAssembly, BundleRuntime, BundleSeamInput, BundleServerFields, BundleStartInput,
};
use kian_cli::config::{CronRuntimeSchedule, ServeConfig, cron_worktree_plans};
use kian_cli::host::HostChannels;
use kian_cli::job_config::JobCatalog;
use kian_cli::job_runtime::JobTriggerAssembly;
use kian_cli::plugins::SuperAgentPlugin;
use kian_cli::rotation::{BootRotation, RuntimeRotation};
use kian_cli::server::ServeError;
use kian_cli::superagent::{JobOnlyServices, SharedLoopDriver, SuperAgentServices};
use kian_cli::webhook::WebhookLimits;
use kian_core::model::SessionId;
use kian_core::secrets::SecretRedactor;
use kian_orchestrator::{DrainCtx, Engine};
use kian_plugin::Ctx;
use kian_store::EventStore;

use crate::harness::assemble_harness_mounts;
use crate::harness::env_credential;

/// Assembles the bundle when the config declares the `superagent:` section.
///
/// Returns `Ok(None)` when the section is absent: the host may contribute a
/// bundle in other configurations, but this reference bundle only exists for
/// that section.
pub async fn assemble(
    input: BundleSeamInput<'_>,
) -> Result<Option<Box<dyn BundleAssembly>>, ServeError> {
    let BundleSeamInput {
        config,
        store,
        artifact_store,
        media_edge,
        hooks,
        channels,
        redactor,
        plugins,
        rotation_stream,
        ..
    } = input;
    let Some(sa) = config.superagent.as_ref() else {
        return Ok(None);
    };
    let store = store.clone();
    let artifact_store = artifact_store.cloned();
    let media_edge = media_edge.cloned();
    let host_channels: &HostChannels = channels;
    let memory_redactor = redactor.clone();
    let policy = Arc::new(config.policy()?.table());
    let has_remote = !config.endpoints.is_empty() || config.workers.is_some();
    let multiagent_limits = sa.multiagent_config().map_err(ServeError::Config)?;
    let board_gating = sa
        .board_config()
        .map(|board| kian_superagent::BoardGating(board.gating))
        .map_err(ServeError::Config)?;
    let roster = config.roster_config().map_err(ServeError::Config)?;
    let roster_snapshot = roster.clone();
    let mut webhook_secret: Option<String> = None;
    let mut webhook_limits = WebhookLimits::default();
    let mut child_timeout_plan: Option<(
        Arc<kian_superagent::ResidentBinding>,
        kian_superagent::MultiagentLimits,
    )> = None;
    let mut boot_rotation: Option<BootRotation> = None;

    let router_enabled = !sa.router.is_disabled();
    // Super-agent mode: the bundle plugin builds all three
    // loops (router/worker/plain); `react-loop` is absent.
    let router_agent = if router_enabled {
        config
            .named_agent_def(&sa.router.agent)
            .ok_or_else(|| ServeError::Assembly("router agent missing".into()))?
    } else {
        config.agent_def()
    };
    let worker_agent = config
        .named_agent_def(&sa.worker.agent)
        .ok_or_else(|| ServeError::Assembly("worker agent missing".into()))?;
    // the async pair mounts on BOTH profiles, config-gated
    // (default off — the AgentDefs are untouched when off).
    let mut router_agent = router_agent;
    let mut worker_agent = worker_agent;
    kian_superagent::mount_async_tools(&mut router_agent, sa.async_tools);
    kian_superagent::mount_async_tools(&mut worker_agent, sa.async_tools);
    // the recall toolpack — default on for the Router
    // profile, opt-in per worker template (config-gated).
    kian_superagent::mount_recall_tools(&mut router_agent, sa.recall.router);
    kian_superagent::mount_recall_tools(&mut worker_agent, sa.recall.worker);
    let worker_gate = config
        .named_agent(&sa.worker.agent)
        .map(|agent| agent.evidence_gate.clone())
        .ok_or_else(|| ServeError::Assembly("worker agent missing".into()))?;
    let router_session = if router_enabled {
        kian_core::model::SessionId(
            uuid::Uuid::parse_str(&sa.router.session_id)
                .map_err(|_| ServeError::Assembly("router session id is not a uuid".into()))?,
        )
    } else {
        kian_core::model::SessionId(uuid::Uuid::nil())
    };
    // the boot-time re-arm walk. A resident Router that
    // ended terminally (session/ended{completed|cancelled} —
    // e.g. The loop's lifetime iteration budget exhausting) is
    // frozen; the consumed bootstrap row can never re-wake it.
    // The walk resolves the live session down the deterministic
    // successor chain (uuid5) and assembly binds THAT session
    // everywhere the pinned id used to go. Soft-failed sessions
    // project idle and stay generation 0 — the next admitted
    // input re-opens them, no successor needed.
    let (router_session, router_re_arm) = if router_enabled {
        let router_pinned = router_session;
        let mut router_re_arm = kian_superagent::rearm::resolve_re_arm(router_pinned, {
            let stream = std::sync::Arc::clone(rotation_stream);
            move |session| stream(session)
        })
        .await
        .map_err(|e| {
            ServeError::Assembly(format!(
                "router re-arm resolution (pinned {}): {e}",
                router_pinned.0
            ))
        })?;
        if sa.router.rotate_after_events.is_some() {
            let rotation = kian_cli::rotation::rotate_at_boot(
                &store,
                sa.router.rotate_after_events,
                router_re_arm.live,
                &config.drain.holder,
                config.drain.lease_ttl_ms,
                &memory_redactor,
            )
            .await
            .map_err(ServeError::Assembly)?;
            if rotation.is_some() {
                router_re_arm = kian_superagent::rearm::resolve_re_arm(router_pinned, {
                    let stream = std::sync::Arc::clone(rotation_stream);
                    move |session| stream(session)
                })
                .await
                .map_err(|e| {
                    ServeError::Assembly(format!(
                        "router re-arm resolution after rotation (pinned {}): {e}",
                        router_pinned.0
                    ))
                })?;
                boot_rotation = rotation;
            }
        }
        (router_re_arm.live, router_re_arm.ended)
    } else {
        (router_session, Vec::new())
    };
    // (ADR-065) The flag is configuration, but the live Router's
    // target is session state: a session created before the flag
    // (or before the profile declared `vision`) keeps its
    // text-only binding — ADR-006 forbids a runtime swap, so the
    // only honest recovery is rotation (ADR-040).
    if router_enabled && sa.shaping.as_ref().is_some_and(|shaping| shaping.vision) {
        let missing = match store.rebuild(router_session).await {
            Ok(events) => kian_llm::slots::SessionSlots::replay(router_session, &events)
                .ok()
                .and_then(|slots| {
                    slots
                        .binding(&kian_core::model::SlotName(sa.router.slot.clone()))
                        .ok()
                        .map(|binding| {
                            !binding
                                .target
                                .profile
                                .as_ref()
                                .is_some_and(|profile| profile.vision)
                        })
                }),
            Err(_) => None,
        };
        if missing == Some(true) {
            tracing::warn!(
                session = %router_session.0,
                slot = %sa.router.slot,
                "superagent: shaping.vision is on but the resident Router's live slot binding carries no vision profile — image references are dropped until the Router rotates (superagent.router.rotate_after_events, ADR-040/ADR-065)"
            );
        }
    }
    // ADR-040 phase 1: one binding shared by every router-facing
    // surface (driver routing, the mounted inbox, the spawner's
    // parent, completion reports, the router route, the tools,
    // the recall reader and the child-timeout root). Phase 1
    // never stores; phase 2's rotation re-points it.
    let router_binding = kian_superagent::ResidentBinding::new(router_session);
    // (R15-C5): with the block present, the child inactivity
    // plan carries the live Router session (pin P5's walk
    // root) and the converted bounds.
    if router_enabled && let Some(limits) = multiagent_limits {
        child_timeout_plan = Some((Arc::clone(&router_binding), limits));
    }
    if router_enabled && !router_re_arm.is_empty() {
        tracing::info!(
            pinned = %sa.router.session_id,
            live = %router_session.0,
            ended = router_re_arm.len(),
            "superagent: resident Router re-armed onto a successor session"
        );
    }
    // the resident watchdog binding (optional). The agent
    // is worker-template shaped; the read/intervene surface
    // mounts on it the same way the async/recall pairs mount.
    let mut watchdog = match &sa.watchdog {
        Some(watchdog) => {
            let pinned =
                kian_core::model::SessionId(uuid::Uuid::parse_str(&watchdog.session_id).map_err(
                    |_| ServeError::Assembly("watchdog session id is not a uuid".into()),
                )?);
            // the same re-arm walk for the resident
            // watchdog (it can terminally end exactly like the
            // Router; the timer rule's Route::Session target
            // becomes the resolved live session).
            let re_arm = kian_superagent::rearm::resolve_re_arm(pinned, {
                let stream = std::sync::Arc::clone(rotation_stream);
                move |session| stream(session)
            })
            .await
            .map_err(|e| {
                ServeError::Assembly(format!(
                    "watchdog re-arm resolution (pinned {}): {e}",
                    pinned.0
                ))
            })?;
            if re_arm.is_succession() {
                tracing::info!(
                    pinned = %watchdog.session_id,
                    live = %re_arm.live.0,
                    ended = re_arm.ended.len(),
                    "superagent: resident watchdog re-armed onto a successor session"
                );
            }
            let mut agent = config
                .named_agent_def(&watchdog.agent)
                .ok_or_else(|| ServeError::Assembly("watchdog agent missing".into()))?;
            kian_superagent::mount_watchdog_tools(&mut agent, true);
            let mut profile = kian_superagent::WatchdogProfile::new(re_arm.live, agent);
            profile.re_arm = re_arm.ended;
            Some(profile)
        }
        None => None,
    };
    let rules = sa.subscription_rules().map_err(ServeError::Config)?;
    let classes = sa.admission_classes().map_err(ServeError::Config)?;
    // the configured policy version (`superagent.policy
    // .version`), fingerprinted over the resident prompt
    // templates; `None` = today's bytes, byte-identical.
    let policy_version = sa.policy_version();
    if let Some(watchdog_profile) = watchdog.as_mut() {
        watchdog_profile.policy_version = policy_version.clone();
    }
    // +: the configured list plus every lark-typed
    // channel (real channels are untrusted by default).
    let mut untrusted_channels = sa.runtime_untrusted_set().map_err(ServeError::Config)?;
    // ADR-100: an extension channel is untrusted unless the host
    // asserts it trusted — inbound text from an out-of-tree transport
    // is untrusted by default (prompt-injection hygiene).
    for name in host_channels.adapters.keys() {
        if !host_channels.trusted.contains(name) {
            untrusted_channels.insert(name.clone());
        }
    }
    let inbox = kian_cli::superagent::EngineInbox::new();
    // (ADR-049) the class marker is per spawn: the default worker template's harness plus
    // each roster entry's own choice (a kian-loop child writes the historical `{}`).
    let harness_markers = sa.harness_markers().map_err(ServeError::Config)?;
    inbox.set_bridge_markers(harness_markers.clone());

    // Mock channels by configured name.
    let mut mock_channels = std::collections::BTreeMap::new();
    // the webhook-fed github channels (config
    // validation caps them at one — the single receiver route
    // feeds exactly one).
    let mut github_channels = std::collections::BTreeMap::new();
    // the channels that opted into outbound voice (ADR-067): each
    // is registered behind the voice edge and mounts `reply_voice`
    // — the set stays empty unless a channel says `voice: true`.
    let mut voice_channels = std::collections::BTreeSet::new();
    // the timer input sources (a channel like any other —
    // the system clock times the cadence).
    let mut timer_channels: Vec<Arc<kian_superagent::TimerChannel>> = Vec::new();
    for (name, channel) in &sa.channels {
        match channel.channel_type.as_str() {
            "mock-im" => {
                mock_channels.insert(
                    name.clone(),
                    Arc::new(kian_superagent::MockChannel::new(name.clone())),
                );
            }
            "github" => {
                let section = channel.github.as_ref().ok_or_else(|| {
                    ServeError::Config(kian_cli::config::ConfigError::Invalid(format!(
                        "superagent.channels `{name}` (type github) requires a `github:` section"
                    )))
                })?;
                // Send token env-only: `send: true` without
                // KIAN_GITHUB_TOKEN refuses to start
                // (fail-closed, never a degraded send);
                // receive-only needs none.
                let runtime = section
                    .to_runtime(name, env_credential("KIAN_GITHUB_TOKEN"))
                    .map_err(ServeError::Config)?;
                let adapter = kian_superagent::GitHubChannel::new(name.clone(), runtime)
                    .map_err(|e| ServeError::Assembly(format!("github channel `{name}`: {e}")))?;
                webhook_limits = section.webhook_limits();
                github_channels.insert(name.clone(), Arc::new(adapter));
            }
            "timer" => {
                let section = channel.timer.as_ref().ok_or_else(|| {
                    ServeError::Config(kian_cli::config::ConfigError::Invalid(format!(
                        "superagent.channels `{name}` (type timer) requires a `timer:` section"
                    )))
                })?;
                let runtime = section.to_runtime(name).map_err(ServeError::Config)?;
                timer_channels.push(Arc::new(kian_superagent::TimerChannel::new(
                    name.clone(),
                    runtime,
                    Arc::new(kian_superagent::SystemTurnClock),
                )));
            }
            // Extension types are claimed by the host at assembly
            // (ADR-100); config validation already refused a known
            // type's unknown keys.
            _ => {}
        }
    }
    // ADR-100: contributed channels that opted into voice ride the
    // same edge as the in-tree ones (ADR-067); a name without an
    // assembled media edge keeps its exact bytes (the plugin warns).
    voice_channels.extend(
        host_channels
            .voice
            .iter()
            .filter(|name| host_channels.adapters.contains_key(*name))
            .cloned(),
    );

    // a webhook-**receiving** github channel configures the
    // webhook receiver route — and a configured route without
    // its env-only secret refuses to start (fail-closed, the
    // secrets discipline: never a signature-less receiver,
    // never a secret in kian.yaml). a poll-only channel
    // (`webhook_receive: false`) mounts no receiver route and
    // needs no secret — poll mode is beside the webhook
    // surface, and a deployment that receives no webhooks
    // mounts no signature-verifying route.
    let webhook_fed = sa.channels.values().any(|channel| {
        channel.channel_type == kian_superagent::GITHUB_CHANNEL_TYPE
            && channel
                .github
                .as_ref()
                .is_some_and(|section| section.webhook_receive)
    });
    if webhook_fed {
        webhook_secret = Some(
            env_credential(kian_cli::webhook::GITHUB_WEBHOOK_SECRET_ENV).ok_or_else(|| {
                ServeError::Assembly(format!(
                    "superagent.channels declares a `type: github` channel (the \
                                 POST /webhooks/github route is configured) but `{}` is \
                                 absent/blank in the environment — webhook secrets never live \
                                 in kian.yaml",
                    kian_cli::webhook::GITHUB_WEBHOOK_SECRET_ENV
                ))
            })?,
        );
    }

    let mut capture_hub: Option<std::sync::Arc<kian_cli::capture::CaptureHub>> = None;
    if let Some(settings) = sa.harness.capture_settings() {
        capture_hub = Some(
            kian_cli::capture::CaptureHub::start(settings)
                .await
                .map_err(ServeError::Assembly)?,
        );
    }
    let harness_mounts =
        assemble_harness_mounts(sa, capture_hub.as_ref(), hooks, harness_markers.clone())?;
    plugins.register(SuperAgentPlugin {
        router_enabled: !sa.router.is_disabled(),
        router_binding: Arc::clone(&router_binding),
        router_rotate_after_events: sa.router.rotate_after_events,
        router_agent,
        worker_agent,
        vision_budget: sa
            .shaping
            .as_ref()
            .map(|shaping| shaping.vision_budget())
            .unwrap_or_default(),
        max_request_bytes: config.request_byte_bounds(),
        default_agent: config.agent_def(),
        // (ADR-015): the worker template's and the default
        // agent's permission tables ride their loops; the judge
        // loops (router/watchdog) refuse a table at validation.
        worker_permissions: config
            .named_agent(&sa.worker.agent)
            .map(|a| a.permissions.clone())
            .unwrap_or_default(),
        default_permissions: config.agent.permissions.clone(),
        router_session,
        router_rearm: router_re_arm,
        router_slot: sa.router.slot.clone(),
        speculation: sa
            .router
            .speculation
            .as_ref()
            .map(|s| s.to_policy())
            .transpose()
            .map_err(ServeError::Config)?,
        speak: sa.speak_policy().map_err(ServeError::Config)?,
        im: sa.im_policy().map_err(ServeError::Config)?,
        followup_ownership: sa.followup_ownership,
        policy_version,
        policy_notify_live: sa.policy.notify_live,
        mandate: sa.mandate_policy(),
        outbox: sa.outbox_config().map_err(ServeError::Config)?,
        // (R15-C5): the delegation bounds; `None` (absent
        // block) = feature off, byte-identical (M8, §8.1).
        multiagent: multiagent_limits,
        // (R17-C6, pin P4-1): the class-A key-emission
        // switch (`superagent.board.gating`).
        board_gating,
        // (R17-C1): the roster; `None` (absent/empty) = the
        // roster feature is off (pin P2-6).
        roster,
        // (R17-C3, pin P2-1 — wiring only): the per-entry
        // resolved AgentDefs the per-assignee sides are built
        // from (`named_agent_def`, never the default agent).
        roster_agent_defs: roster_snapshot
            .as_ref()
            .map(|r| {
                r.entries
                    .iter()
                    .filter_map(|entry| {
                        config
                            .named_agent_def(&entry.agent)
                            .map(|def| (entry.id.clone(), def))
                    })
                    .collect()
            })
            .unwrap_or_default(),
        // /ADR-013: the thread-key derivations (validated at
        // parse; converted again here — one shape, both gates).
        thread_keys: sa
            .intake
            .to_runtime(&sa.channels.keys().cloned().collect())
            .map_err(ServeError::Config)?,
        selfdev_publish: config
            .selfdev
            .as_ref()
            .and_then(|selfdev| selfdev.publish.clone()),
        max_iterations: config.drain.max_iterations,
        policy: Arc::clone(&policy),
        rules,
        classes,
        job_channels: sa.channels.clone(),
        job_trigger_channels: sa
            .jobs
            .triggers
            .iter()
            .filter_map(|trigger| {
                let Some(kian_superagent::job::trigger::EventTriggerDef::Channel {
                    channel, ..
                }) = trigger.event.as_ref()
                else {
                    return None;
                };
                (trigger.kind.as_deref() == Some("event")).then(|| channel.clone())
            })
            .collect(),
        shaping: sa
            .shaping
            .as_ref()
            .map(|shaping| shaping.to_runtime())
            .unwrap_or_default(),
        untrusted_channels,
        // (CONFIRMATION-MODEL §14d phase 3a) the answer
        // surface's channels (validated fail-closed at load)
        // plus the TTL its codes live under — empty = no
        // interceptor, no tool, byte-identical prefix.
        confirm_answers: kian_cli::superagent::ConfirmAnswerMount {
            channels: sa.confirm_answer_channels().map_err(ServeError::Config)?,
            ttl_ms: config.confirmation.ttl_ms,
        },
        mock_channels,
        github_channels,
        external_channels: host_channels.adapters.clone(),
        timer_channels,
        watchdog,
        worker_gate,
        default_gate: config.agent.evidence_gate.clone(),
        inbox: Arc::clone(&inbox),
        has_remote,
        async_tools: sa.async_tools,
        recall: sa.recall.clone(),
        harness_mounts,
        event_store: store.clone(),
        artifact_store: artifact_store.as_ref().map(Arc::clone),
        media_edge,
        voice_channels,
    });

    let mut cron_schedules = sa
        .cron
        .to_runtime(&sa.channels, chrono::Utc::now())
        .unwrap_or_default();
    let taken: std::collections::BTreeSet<String> = cron_schedules
        .iter()
        .map(|schedule| schedule.id.clone())
        .collect();
    let job_catalog = match sa.jobs.resolve(&sa.channels, &taken, chrono::Utc::now()) {
        Ok(resolved) => {
            cron_schedules.extend(resolved.schedules);
            Some(Arc::new(resolved.catalog))
        }
        Err(_) => None,
    };
    Ok(Some(Box::new(SuperAgentAssembly {
        config: config.clone(),
        redactor: memory_redactor.clone(),
        webhook_secret,
        webhook_limits,
        cron_schedules,
        cron_max_concurrent: sa.cron.global_max_concurrent(),
        job_catalog,
        child_timeout: child_timeout_plan,
        boot_rotation,
    })))
}

/// The in-tree reference bundle: the super-agent Router/Worker assembly.
pub struct SuperAgentAssembly {
    config: ServeConfig,
    redactor: SecretRedactor,
    webhook_secret: Option<String>,
    webhook_limits: WebhookLimits,
    cron_schedules: Vec<CronRuntimeSchedule>,
    cron_max_concurrent: u32,
    job_catalog: Option<Arc<JobCatalog>>,
    child_timeout: Option<(
        Arc<kian_superagent::ResidentBinding>,
        kian_superagent::MultiagentLimits,
    )>,
    boot_rotation: Option<BootRotation>,
}

impl BundleAssembly for SuperAgentAssembly {
    fn driver(
        &self,
        ctx: &Ctx,
    ) -> Result<Arc<dyn kian_core::seams::LoopDriver<Ctx = DrainCtx>>, ServeError> {
        if let Some(services) = ctx.resolve::<SuperAgentServices>() {
            return Ok(Arc::clone(&services.driver)
                as Arc<dyn kian_core::seams::LoopDriver<Ctx = DrainCtx>>);
        }
        if let Some(services) = ctx.resolve::<JobOnlyServices>() {
            return Ok(Arc::clone(&services.driver)
                as Arc<dyn kian_core::seams::LoopDriver<Ctx = DrainCtx>>);
        }
        Err(ServeError::Assembly(
            "superagent plugin did not register".into(),
        ))
    }

    fn install_inbox(
        &self,
        ctx: &Ctx,
        engine: Arc<Engine<kian_cli::superagent::SharedLoopDriver>>,
    ) -> Result<(), ServeError> {
        let inbox = if let Some(services) = ctx.resolve::<SuperAgentServices>() {
            Arc::clone(&services.inbox)
        } else if let Some(services) = ctx.resolve::<JobOnlyServices>() {
            Arc::clone(&services.inbox)
        } else {
            return Err(ServeError::Assembly(
                "superagent plugin did not register".into(),
            ));
        };
        inbox
            .install(engine)
            .map_err(|_| ServeError::Assembly("engine inbox already installed".into()))
    }

    fn server_fields(&self, ctx: &Ctx) -> BundleServerFields {
        if let Some(catalog) = self.job_catalog.as_ref() {
            if let Some(services) = ctx.resolve::<SuperAgentServices>() {
                services.job_alerts.install(Arc::clone(catalog));
            } else if let Some(services) = ctx.resolve::<JobOnlyServices>() {
                services.job_alerts.install(Arc::clone(catalog));
            }
        }
        if let Some(catalog) = self.job_catalog.as_ref()
            && let Some(triggers) = ctx.resolve::<JobTriggerAssembly>()
        {
            triggers.install(Arc::clone(catalog));
        }
        BundleServerFields {
            webhook_secret: self.webhook_secret.clone(),
            webhook_limits: self.webhook_limits.clone(),
            child_timeout: self.child_timeout.clone(),
        }
    }

    fn initialize<'a>(&'a self, ctx: &'a Ctx) -> BoxFuture<'a, Result<(), ServeError>> {
        Box::pin(async move {
            let Some(triggers) = ctx.resolve::<JobTriggerAssembly>() else {
                return Ok(());
            };
            if !triggers.coordinator().mounted() {
                return Ok(());
            }
            triggers
                .coordinator()
                .initialize()
                .await
                .map(|_| ())
                .map_err(ServeError::Assembly)?;
            // JOB-MODEL 7.4: the ticker starts only after the startup inbox
            // rebuild has reconciled the cursors; the kernel arms no job ticker.
            spawn_job_trigger_ticker(ctx);
            Ok(())
        })
    }

    fn resident_rotation(
        &self,
        ctx: &Ctx,
        session_bootstrap: Option<&Arc<dyn kian_core::seams::SessionBootstrap>>,
    ) -> Result<Option<Arc<RuntimeRotation>>, ServeError> {
        let Some(sa) = self.config.superagent.as_ref() else {
            return Ok(None);
        };
        let Some(threshold) = sa.router.rotate_after_events else {
            return Ok(None);
        };
        let Some(services) = ctx.resolve::<SuperAgentServices>() else {
            return Ok(None);
        };
        let pinned = SessionId(
            uuid::Uuid::parse_str(&sa.router.session_id)
                .map_err(|_| ServeError::Assembly("router session id is not a uuid".into()))?,
        );
        Ok(Some(Arc::new(RuntimeRotation::new(
            pinned,
            Arc::clone(&services.router_binding),
            threshold,
            self.config.drain.heartbeat_interval_ms.clamp(1_000, 60_000),
            services.profile.clone(),
            session_bootstrap.cloned(),
            Arc::clone(&services.router_inbox),
            self.redactor.clone(),
        ))))
    }

    fn start<'a>(
        self: Box<Self>,
        ctx: &'a Ctx,
        input: BundleStartInput<'a>,
    ) -> BoxFuture<'a, Result<Option<Arc<dyn BundleRuntime>>, ServeError>> {
        Box::pin(async move {
            let mut this = *self;
            let boot_rotation = this.boot_rotation.take();
            let runtime: Option<Arc<dyn BundleRuntime>> =
                if let Some(services) = ctx.resolve::<SuperAgentServices>() {
                    let runtime = kian_cli::superagent::start_services(
                        services,
                        Arc::clone(input.engine),
                        input.store.clone(),
                        Arc::clone(input.startup_order),
                        input.session_bootstrap.cloned(),
                        boot_rotation,
                    )
                    .await
                    .map_err(ServeError::Assembly)?;
                    Some(Arc::new(runtime) as Arc<dyn BundleRuntime>)
                } else if let Some(services) = ctx.resolve::<JobOnlyServices>() {
                    kian_cli::superagent::start_job_services(
                        services,
                        input.store.clone(),
                        input.session_bootstrap.cloned(),
                    )
                    .await
                    .map_err(ServeError::Assembly)?;
                    None
                } else {
                    return Err(ServeError::Assembly(
                        "superagent plugin did not register".into(),
                    ));
                };
            // CRON-MODEL 5.2 (ADR-115): the ticker starts once the bundle's
            // services are up, where the kernel used to arm it.
            spawn_cron_ticker(
                &this.config,
                &this.cron_schedules,
                this.cron_max_concurrent,
                this.job_catalog.clone(),
                input.store.clone(),
                Arc::clone(input.engine),
                input.session_bootstrap.cloned(),
            )?;
            Ok(runtime)
        })
    }
}

/// The cron ticker (CRON-MODEL 5.2): one OS thread that decides due-ness for
/// every declared superagent.cron schedule, under a per-schedule panic guard.
/// The durable cursor, the firing ledger and the catch-up policy stay kernel
/// semantics; this loop owns only the cadence and the event emission.
fn spawn_job_trigger_ticker(ctx: &Ctx) {
    let Some(assembly) = ctx.resolve::<JobTriggerAssembly>() else {
        return;
    };
    if !assembly.coordinator().mounted() {
        return;
    }
    let coordinator = Arc::clone(assembly.coordinator());
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(std::time::Duration::from_millis(
            kian_superagent::job::trigger::JOB_TRIGGER_TICK_MS,
        ));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let report = coordinator.pass().await;
            tracing::debug!(
                audits = report.audits.len(),
                "job trigger coordinator pass complete"
            );
        }
    });
}

fn spawn_cron_ticker(
    config: &ServeConfig,
    schedules: &[CronRuntimeSchedule],
    max_concurrent: u32,
    job_catalog: Option<Arc<JobCatalog>>,
    store: EventStore,
    engine: Arc<Engine<SharedLoopDriver>>,
    session_bootstrap: Option<Arc<dyn kian_core::seams::SessionBootstrap>>,
) -> Result<(), ServeError> {
    if schedules.is_empty() {
        return Ok(());
    }
    let schedules = schedules.to_vec();
    // ADR-060: the planner is armed only with the defer: section; without it an
    // immediate firing keeps its exact old bytes.
    let defer_calendar = match config.defer.as_ref() {
        Some(defer) => {
            let book = Arc::new(
                config
                    .price_book()
                    .map_err(|e| ServeError::Assembly(format!("defer: price book: {e}")))?,
            );
            Some(defer.calendar(book))
        }
        None => None,
    };
    let durable = crate::cron::engine::DurableCronTickStore::new(
        store.clone(),
        tokio::runtime::Handle::current(),
        schedules.clone(),
    );
    let mut turn = crate::cron::engine::EngineTurn::new(
        engine,
        tokio::runtime::Handle::current(),
        session_bootstrap,
    )
    .with_store(store.clone());
    if let Some(calendar) = defer_calendar {
        turn = turn.with_deferral(calendar);
    }
    let turn: Arc<dyn crate::cron::engine::ResidentTurn> = Arc::new(turn);
    let mut resident_dispatch = crate::cron::engine::ResidentDispatcher::new(turn);
    if let Some(catalog) = job_catalog {
        resident_dispatch = resident_dispatch.with_jobs(catalog);
    }
    let resident: Arc<dyn crate::cron::tick::CronDispatcher + Send + Sync> =
        Arc::new(resident_dispatch);
    // Selection rule: a schedule that declares a worktree target is dispatched
    // to the worktree-backed arm; every other schedule goes to the resident
    // engine.
    let mut selection = crate::cron::engine::ScheduleDispatcher::resident(resident)
        .with_async_worktree(max_concurrent);
    for (schedule_id, (repo, policy)) in cron_worktree_plans(&schedules) {
        selection = selection.with_schedule_worktree(
            schedule_id,
            Arc::new(WorktreeDispatcher::new(repo).with_policy(policy)),
        );
    }
    let dispatcher = Arc::new(selection);
    let started = std::thread::Builder::new()
        .name("kian-cron".to_string())
        .spawn(move || {
            loop {
                let now = chrono::Utc::now();
                // One schedule at a time, each under its own panic guard: a
                // malformed declaration cannot kill the ticker for the others.
                for schedule in &schedules {
                    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        crate::cron::engine::tick_and_dispatch_classified(
                            now,
                            std::slice::from_ref(schedule),
                            &durable,
                            &*dispatcher,
                        )
                    }));
                    match outcome {
                        Ok((report, extra)) => {
                            for event in extra
                                .into_iter()
                                .chain(crate::cron::tick::report_events(&report, now))
                            {
                                eprintln!("{event}");
                            }
                            // Resident firings accepted above settle
                            // asynchronously: record the terminal end the target
                            // session reached (CRON-MODEL 9.1). Throttled inside
                            // the adapter; a no-op for the worktree arm.
                            let _ = crate::cron::tick::CronTickStore::settle_from_target(
                                &durable, schedule,
                            );
                        }
                        Err(_) => {
                            eprintln!(
                                "{}",
                                serde_json::json!({
                                    "event": "cron/failed",
                                    "at": now.to_rfc3339(),
                                    "schedule_id": schedule.id,
                                    "error": "tick panicked",
                                })
                            );
                        }
                    }
                }
                std::thread::sleep(std::time::Duration::from_millis(
                    crate::cron::tick::TICK_INTERVAL_MS,
                ));
            }
        });
    if let Err(error) = started {
        tracing::warn!(%error, "cron ticker could not start");
    }
    Ok(())
}
