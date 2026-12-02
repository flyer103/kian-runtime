//! L2: the extension-host seam (ADR-098).
//!
//! Two assemblies of the same kernel: one with a host that contributes a tool
//! provider, one with the kernel host. The model's tool list — the bytes the
//! provider actually receives — is the observable: a host tool is mounted and
//! reachable, and the kernel binary carries none.
//!
//! Runs with `NO_PROXY=127.0.0.1,localhost` (AGENTS.md gotcha).

use kian_testkit as common;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use common::{
    ConfigTuning, force_no_proxy, spawn_mock_provider, temp_dir, wait_for, write_config,
    write_config_with,
};
use futures::future::BoxFuture;
use kian_cli::config::{HarnessKey, ServeConfig};
use kian_cli::host::{ChannelContribution, ExtensionHost, HarnessContribution};
use kian_cli::server::{ServeError, Server};
use kian_cli::superagent::{BridgeMarkers, HarnessMounts, WorkerInnerDriver};
use kian_core::seams::{
    ChannelAdapter, ChannelDelivery, ChannelError, ChannelEvent, DrainAccess, ExtensionLoopDriver,
    LoopOutcome, SendReceipt, ToolCall, ToolError, ToolProvider, ToolResult, ToolSchema,
};

const PROBE_TOOL: &str = "extension_probe_tool";

/// A host that contributes one observable tool provider.
struct ProbeHost;

impl ExtensionHost for ProbeHost {
    fn name(&self) -> &str {
        "probe-host"
    }

    fn tools(&self, _config: &ServeConfig) -> Result<Vec<Arc<dyn ToolProvider>>, ServeError> {
        Ok(vec![Arc::new(ProbeTools)])
    }

    fn assemble<'a>(
        &'a self,
        input: kian_cli::bundle::BundleSeamInput<'a>,
    ) -> BoxFuture<'a, Result<Option<Box<dyn kian_cli::bundle::BundleAssembly>>, ServeError>> {
        common::assemble_bundle(input)
    }
}

/// A host that contributes one channel adapter of an unknown type (ADR-100).
/// It contributes no tools, so a config with no `superagent:` section cannot
/// honor it at all — assembly refuses rather than silently dropping the
/// adapter.
struct ProbeChannelHost {
    subscribes: Arc<AtomicUsize>,
}

impl ExtensionHost for ProbeChannelHost {
    fn name(&self) -> &str {
        "probe-channel-host"
    }

    fn channels(&self, _config: &ServeConfig) -> Result<ChannelContribution, ServeError> {
        let mut adapters: BTreeMap<String, Arc<dyn ChannelAdapter>> = BTreeMap::new();
        adapters.insert(
            PROBE_CHANNEL.into(),
            Arc::new(ProbeChannel {
                subscribes: Arc::clone(&self.subscribes),
            }),
        );
        Ok(ChannelContribution {
            adapters,
            ..ChannelContribution::default()
        })
    }

    fn assemble<'a>(
        &'a self,
        input: kian_cli::bundle::BundleSeamInput<'a>,
    ) -> BoxFuture<'a, Result<Option<Box<dyn kian_cli::bundle::BundleAssembly>>, ServeError>> {
        common::assemble_bundle(input)
    }
}

struct ProbeTools;

impl ToolProvider for ProbeTools {
    fn schemas(&self) -> Vec<ToolSchema> {
        vec![ToolSchema {
            name: PROBE_TOOL.into(),
            description: "A tool contributed by the extension host (test probe).".into(),
            parameters: serde_json::json!({"type": "object", "properties": {}}),
        }]
    }

    fn invoke(&self, call: ToolCall) -> BoxFuture<'static, Result<ToolResult, ToolError>> {
        Box::pin(async move {
            Ok(ToolResult {
                call_id: call.id,
                output: serde_json::json!({"ok": true}),
                is_error: false,
                redactions: Vec::new(),
            })
        })
    }
}

async fn rpc(
    client: &reqwest::Client,
    base: &str,
    method: &str,
    params: serde_json::Value,
) -> serde_json::Value {
    let resp = client
        .post(format!("{base}/rpc"))
        .json(&serde_json::json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}))
        .send()
        .await
        .expect("rpc send");
    assert_eq!(resp.status(), 200);
    resp.json().await.expect("rpc json")
}

/// Serves an explicitly assembled server on an ephemeral port.
async fn serve(server: Arc<Server>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let router = server.router();
    tokio::spawn(async move {
        axum::serve(listener, router).await.expect("serve");
    });
    format!("http://{addr}")
}

/// Runs one turn and returns the tool names in the first provider request.
async fn tool_names_seen_by_the_provider(
    server: Server,
    mock: &common::MockProvider,
) -> Vec<String> {
    let base = serve(Arc::new(server)).await;
    let client = reqwest::Client::new();
    let out = rpc(&client, &base, "create_session", serde_json::json!({})).await;
    let sid = out["result"]["session"]
        .as_str()
        .expect("session id")
        .to_owned();
    rpc(
        &client,
        &base,
        "submit",
        serde_json::json!({"session": sid, "content": "hello", "idempotency_key": "ext-host-1"}),
    )
    .await;
    assert!(
        wait_for(20_000, || mock.requests.load(Ordering::SeqCst) >= 1).await,
        "the mock provider saw no request"
    );
    let bodies = mock.bodies();
    let tools = bodies[0]
        .get("tools")
        .and_then(|t| t.as_array())
        .cloned()
        .unwrap_or_default();
    tools
        .iter()
        .filter_map(|tool| {
            tool.get("function")
                .and_then(|f| f.get("name"))
                .or_else(|| tool.get("name"))
                .and_then(|n| n.as_str())
                .map(str::to_owned)
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_tool_provider_reaches_the_model_tool_list() {
    force_no_proxy();
    let dir = temp_dir("ext-host-tools");
    let sqlite = dir.join("kian.sqlite");
    let (provider_base, mock) = spawn_mock_provider(0).await;
    let config = write_config_with(
        &dir,
        "kian.yaml",
        &sqlite,
        &provider_base,
        "127.0.0.1:7341",
        &ConfigTuning {
            tools: vec![PROBE_TOOL.into()],
            ..ConfigTuning::default()
        },
    );

    let config = ServeConfig::load(&config).expect("config loads");
    let server = Server::from_config_with(config, Arc::new(ProbeHost))
        .await
        .expect("assemble with the host");
    let names = tool_names_seen_by_the_provider(server, &mock).await;
    assert!(
        names.iter().any(|n| n == PROBE_TOOL),
        "the host tool never reached the model tool list: {names:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_kernel_host_mounts_no_extension_tool() {
    force_no_proxy();
    let dir = temp_dir("ext-kernel-tools");
    let sqlite = dir.join("kian.sqlite");
    let (provider_base, mock) = spawn_mock_provider(0).await;
    let config = write_config(&dir, &sqlite, &provider_base, "127.0.0.1:7342");

    let server = Server::from_config_file(&config)
        .await
        .expect("assemble with the kernel host")
        .0;
    let names = tool_names_seen_by_the_provider(server, &mock).await;
    assert!(
        !names.iter().any(|n| n == PROBE_TOOL),
        "the kernel host must not mount extension tools: {names:?}"
    );
}

// ---------------------------------------------------------------------------
// ADR-100: host-contributed channel adapters
// ---------------------------------------------------------------------------

const PROBE_CHANNEL: &str = "probe-channel";
const PROBE_CHANNEL_TYPE: &str = "probe-transport";

/// A channel adapter the host contributes. It never yields an event and
/// acknowledges every delivery, so what these tests exercise is the
/// assembly: the registry, the consumer spawn and the outbox plumbing.
struct ProbeChannel {
    subscribes: Arc<AtomicUsize>,
}

impl ChannelAdapter for ProbeChannel {
    fn subscribe(&self) -> futures::stream::BoxStream<'static, ChannelEvent> {
        // The kernel's consumer spawn subscribes to every mounted adapter; the
        // counter is the observable that the host's adapter was mounted.
        self.subscribes.fetch_add(1, Ordering::SeqCst);
        Box::pin(futures::stream::empty())
    }

    fn send(&self, _out: ChannelDelivery) -> BoxFuture<'static, Result<SendReceipt, ChannelError>> {
        Box::pin(async move {
            Ok(SendReceipt {
                message_id: "probe-receipt".into(),
                ts_ms: 0,
            })
        })
    }
}

/// A super-agent config with one in-tree channel, plus (when asked) one
/// extension channel of a type the kernel does not know.
fn write_channel_config(
    dir: &std::path::Path,
    provider_base: &str,
    with_extension_channel: bool,
) -> std::path::PathBuf {
    let sqlite = dir.join("kian.sqlite");
    let extension = if with_extension_channel {
        "    probe-channel:\n      type: probe-transport\n      probe-transport:\n        coops: 2\n"
    } else {
        ""
    };
    let yaml = format!(
        r#"listen: "127.0.0.1:7344"
storage:
  sqlite: "{sqlite}"
agent:
  id: default
  model_slots:
    main:
      provider: mock
      model: mock-model
  tools: ["fs_read"]
agents:
  router:
    id: router
    version: 3
    model_slots:
      router:
        provider: mock
        model: mock-router
    tools: ["spawn_worker", "reply", "deliver_structured"]
  worker:
    id: worker
    version: 7
    model_slots:
      main:
        provider: mock
        model: mock-worker
    tools: ["fs_read", "fs_write", "exec"]
superagent:
  router:
    session_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    agent: router
    slot: router
  worker:
    agent: worker
  subscriptions:
    - channel: mock-im
      match: always
      route: router
  channels:
    mock-im:
      type: mock-im
{extension}providers:
  mock:
    base_url: "{provider_base}"
    api_key_env: KIAN_E2E_API_KEY
plugins: ["openai-compat", "local-tools", "superagent"]
drain:
  max_iterations: 8
tools:
  root: "{dir}"
  exec_timeout_ms: 5000
recovery:
  budget:
    tokens: 16
    wall_clock_ms: 300000
    retry_cost_tokens: 1
  rules:
    - class: unknown
      action: fail
"#,
        sqlite = sqlite.display(),
        dir = dir.display(),
    );
    let path = dir.join("kian.yaml");
    std::fs::write(&path, yaml).expect("write channel config");
    path
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_channel_adapter_claims_an_unknown_channel_type() {
    force_no_proxy();
    let dir = temp_dir("ext-host-channels");
    let (provider_base, _mock) = spawn_mock_provider(0).await;
    let path = write_channel_config(&dir, &provider_base, true);
    let config = ServeConfig::load(&path).expect("config loads");
    let channel = &config
        .superagent
        .as_ref()
        .expect("superagent section")
        .channels[PROBE_CHANNEL];
    assert_eq!(channel.channel_type, PROBE_CHANNEL_TYPE);
    let subscribes = Arc::new(AtomicUsize::new(0));
    Server::from_config_with(
        config,
        Arc::new(ProbeChannelHost {
            subscribes: Arc::clone(&subscribes),
        }),
    )
    .await
    .expect("assemble with a host that claims the extension channel");
    assert!(
        subscribes.load(Ordering::SeqCst) >= 1,
        "the kernel never subscribed to the host's channel adapter"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_kernel_host_refuses_an_extension_channel_type() {
    force_no_proxy();
    let dir = temp_dir("ext-kernel-channels");
    let (provider_base, _mock) = spawn_mock_provider(0).await;
    let path = write_channel_config(&dir, &provider_base, true);
    let err = match Server::from_config_file(&path).await {
        Ok(_) => panic!("the kernel host must refuse an extension channel type"),
        Err(err) => err,
    };
    let text = err.to_string();
    assert!(
        text.contains(PROBE_CHANNEL) && text.contains("does not provide"),
        "unexpected assembly error: {text}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_channel_must_be_declared_in_the_config() {
    force_no_proxy();
    let dir = temp_dir("ext-undeclared-channel");
    let (provider_base, _mock) = spawn_mock_provider(0).await;
    let path = write_channel_config(&dir, &provider_base, false);
    let config = ServeConfig::load(&path).expect("config loads");
    let host = ProbeChannelHost {
        subscribes: Arc::new(AtomicUsize::new(0)),
    };
    let err = match Server::from_config_with(config, Arc::new(host)).await {
        Ok(_) => panic!("an undeclared host channel must be refused"),
        Err(err) => err,
    };
    let text = err.to_string();
    assert!(
        text.contains(PROBE_CHANNEL) && text.contains("does not declare it"),
        "unexpected assembly error: {text}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_media_block_needs_the_host_and_its_artifact_store() {
    force_no_proxy();
    let dir = temp_dir("ext-media");
    let (provider_base, _mock) = spawn_mock_provider(0).await;
    let sqlite = dir.join("kian.sqlite");

    // A `media:` block without `artifacts:` is refused before any provider is
    // consulted: the media tools store their blobs in the artifact store.
    let bare = write_config_with(
        &dir,
        "kian-no-artifacts.yaml",
        &sqlite,
        &provider_base,
        "127.0.0.1:0",
        &ConfigTuning::default(),
    );
    let mut yaml = std::fs::read_to_string(&bare).expect("read config");
    yaml.push_str(&format!(
        "media:\n  base_url: \"http://127.0.0.1:9\"\n  api_key_env: {}\n",
        common::KEY_ENV
    ));
    std::fs::write(&bare, yaml).expect("write config");
    let err = match Server::from_config_file(&bare).await {
        Ok(_) => panic!("a media block without artifacts must be refused"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("no `artifacts:` section"),
        "unexpected assembly error: {err}"
    );

    // With the store configured, the kernel binary still ships no provider:
    // the block is a claim it cannot honor, so assembly refuses instead of
    // silently serving without the media edge.
    let path = write_config(&dir, &sqlite, &provider_base, "127.0.0.1:0");
    let mut yaml = std::fs::read_to_string(&path).expect("read config");
    yaml.push_str(&format!(
        "artifacts:\n  dir: \"{}\"\nmedia:\n  base_url: \"http://127.0.0.1:9\"\n  api_key_env: {}\n",
        dir.join("artifacts").display(),
        common::KEY_ENV
    ));
    std::fs::write(&path, yaml).expect("write config");
    let err = match Server::from_config_file(&path).await {
        Ok(_) => panic!("the kernel binary must refuse a media block"),
        Err(err) => err,
    };
    let text = err.to_string();
    assert!(
        text.contains("media:") && text.contains("ExtensionHost::media"),
        "unexpected assembly error: {text}"
    );

    // A host that contributes the provider honors the same block.
    let config = ServeConfig::load(&path).expect("config loads");
    Server::from_config_with(config, Arc::new(common::MediaProbeHost))
        .await
        .expect("the probe host supplies the media provider");
}

// ---------------------------------------------------------------------------
// ADR-105: host-contributed loop drivers
// ---------------------------------------------------------------------------

/// A host that owns the drain through the object-safe port.
struct ProbeDriverHost {
    drove: Arc<AtomicUsize>,
}

impl ExtensionHost for ProbeDriverHost {
    fn name(&self) -> &str {
        "probe-driver-host"
    }

    fn loop_driver(
        &self,
        _config: &ServeConfig,
    ) -> Result<Option<Arc<dyn ExtensionLoopDriver>>, ServeError> {
        Ok(Some(Arc::new(ProbeDriver {
            drove: Arc::clone(&self.drove),
        })))
    }

    fn assemble<'a>(
        &'a self,
        input: kian_cli::bundle::BundleSeamInput<'a>,
    ) -> BoxFuture<'a, Result<Option<Box<dyn kian_cli::bundle::BundleAssembly>>, ServeError>> {
        common::assemble_bundle(input)
    }
}

/// The out-of-tree control flow: one turn, no provider call. Everything it
/// reaches goes through the drain port, so the kernel's fencing and end write
/// stay authoritative.
struct ProbeDriver {
    drove: Arc<AtomicUsize>,
}

impl ExtensionLoopDriver for ProbeDriver {
    fn drive(
        &self,
        drain: Arc<dyn DrainAccess>,
    ) -> futures::stream::BoxStream<'static, LoopOutcome> {
        let drove = Arc::clone(&self.drove);
        Box::pin(futures::stream::once(async move {
            drove.fetch_add(1, Ordering::SeqCst);
            drain
                .begin_turn(serde_json::json!({"probe_driver": true}))
                .await
                .expect("begin turn through the port");
            // The engine takes the admitted input at the safe boundary before
            // the driver runs; reading the stream proves the port sees it.
            let events = drain.events().await.expect("read the stream");
            assert!(
                events
                    .iter()
                    .any(|e| e.kind == kian_core::events::EventKind::InputAdmitted),
                "the driver port did not see the admitted input"
            );
            drain
                .end_turn(serde_json::json!({"probe_driver": true}))
                .await
                .expect("end turn through the port");
            LoopOutcome::Settled
        }))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_loop_driver_runs_the_drain_and_the_kernel_writes_the_end() {
    force_no_proxy();
    let dir = temp_dir("ext-host-loop");
    let sqlite = dir.join("kian.sqlite");
    let (provider_base, mock) = spawn_mock_provider(0).await;
    let config = write_config(&dir, &sqlite, &provider_base, "127.0.0.1:7345");
    let config = ServeConfig::load(&config).expect("config loads");
    let drove = Arc::new(AtomicUsize::new(0));
    let server = Server::from_config_with(
        config,
        Arc::new(ProbeDriverHost {
            drove: Arc::clone(&drove),
        }),
    )
    .await
    .expect("assemble with the host driver");
    let base = serve(Arc::new(server)).await;
    let client = reqwest::Client::new();
    let out = rpc(&client, &base, "create_session", serde_json::json!({})).await;
    let sid = out["result"]["session"]
        .as_str()
        .expect("session id")
        .to_owned();
    rpc(
        &client,
        &base,
        "submit",
        serde_json::json!({"session": sid, "content": "hello", "idempotency_key": "ext-driver-1"}),
    )
    .await;

    let mut completed = false;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        let state = rpc(
            &client,
            &base,
            "projection",
            serde_json::json!({"session": sid}),
        )
        .await;
        if state["result"]["state"].as_str() == Some("completed") {
            completed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(completed, "the host-driven session never completed");
    assert_eq!(
        drove.load(Ordering::SeqCst),
        1,
        "the host driver must run exactly once"
    );
    assert_eq!(
        mock.requests.load(Ordering::SeqCst),
        0,
        "the in-tree loop must not run when the host owns the drain"
    );

    let store = kian_store::EventStore::open(&sqlite).await.expect("store");
    let session_id = kian_core::model::SessionId(sid.parse().expect("uuid"));
    let events = store.rebuild(session_id).await.expect("events");
    assert!(
        events.iter().any(|e| {
            e.kind == kian_core::events::EventKind::TurnStart
                && e.bytes.get("probe_driver") == Some(&serde_json::json!(true))
        }),
        "the host driver's turn/start never landed"
    );
    assert!(
        events.iter().any(|e| {
            e.kind == kian_core::events::EventKind::TurnEnd
                && e.bytes.get("probe_driver") == Some(&serde_json::json!(true))
        }),
        "the host driver's turn/end never landed"
    );
    assert!(
        events.iter().any(|e| matches!(
            e.kind,
            kian_core::events::EventKind::SessionEnded {
                reason: kian_core::events::EndReason::Completed
            }
        )),
        "the kernel never wrote the single end write"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_driver_and_the_superagent_bundle_are_refused_together() {
    force_no_proxy();
    let dir = temp_dir("ext-host-loop-conflict");
    let (provider_base, _mock) = spawn_mock_provider(0).await;
    let config = write_channel_config(&dir, &provider_base, false);
    let config = ServeConfig::load(&config).expect("config loads");
    let drove = Arc::new(AtomicUsize::new(0));
    let err = match Server::from_config_with(
        config,
        Arc::new(ProbeDriverHost {
            drove: Arc::clone(&drove),
        }),
    )
    .await
    {
        Ok(_) => panic!("a session has exactly one driver"),
        Err(err) => err,
    };
    let ServeError::Assembly(message) = err else {
        panic!("expected an assembly refusal, got {err:?}");
    };
    assert!(
        message.contains("exactly one driver"),
        "unexpected refusal: {message}"
    );
    assert_eq!(drove.load(Ordering::SeqCst), 0);
}

/// A host that registers an assembly plugin (ADR-107).
struct ProbeAssemblyHost {
    contributed: Arc<AtomicUsize>,
    applied: Arc<AtomicUsize>,
}

impl ExtensionHost for ProbeAssemblyHost {
    fn name(&self) -> &str {
        "probe-assembly-host"
    }

    fn contribute(
        &self,
        assembly: &mut kian_cli::host::AssemblyContext<'_>,
    ) -> Result<(), ServeError> {
        self.contributed.fetch_add(1, Ordering::SeqCst);
        assembly.plugins.register(ProbePlugin {
            applied: Arc::clone(&self.applied),
        });
        Ok(())
    }

    fn assemble<'a>(
        &'a self,
        input: kian_cli::bundle::BundleSeamInput<'a>,
    ) -> BoxFuture<'a, Result<Option<Box<dyn kian_cli::bundle::BundleAssembly>>, ServeError>> {
        common::assemble_bundle(input)
    }
}

struct ProbePlugin {
    applied: Arc<AtomicUsize>,
}

impl kian_plugin::Plugin for ProbePlugin {
    fn name(&self) -> String {
        "probe-assembly".into()
    }

    fn apply(
        self,
        _ctx: &mut kian_plugin::Ctx,
    ) -> Result<kian_plugin::Disposer, kian_plugin::PluginError> {
        self.applied.fetch_add(1, Ordering::SeqCst);
        Ok(kian_plugin::Disposer::new())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_registers_an_assembly_plugin_before_activation() {
    force_no_proxy();
    let dir = temp_dir("ext-host-assembly");
    let sqlite = dir.join("kian.sqlite");
    let (provider_base, _mock) = spawn_mock_provider(0).await;
    let config = write_config(&dir, &sqlite, &provider_base, "127.0.0.1:7346");
    let config = ServeConfig::load(&config).expect("config loads");
    let contributed = Arc::new(AtomicUsize::new(0));
    let applied = Arc::new(AtomicUsize::new(0));
    let host = ProbeAssemblyHost {
        contributed: Arc::clone(&contributed),
        applied: Arc::clone(&applied),
    };
    let _server = Server::from_config_with(config, Arc::new(host))
        .await
        .expect("assemble with the contributing host");
    assert_eq!(
        contributed.load(Ordering::SeqCst),
        1,
        "contribute not called once"
    );
    assert_eq!(
        applied.load(Ordering::SeqCst),
        1,
        "the contributed plugin never applied"
    );
}

/// A host whose contribution cannot be built refuses assembly (ADR-107).
struct FailingAssemblyHost;

impl ExtensionHost for FailingAssemblyHost {
    fn name(&self) -> &str {
        "failing-assembly-host"
    }

    fn contribute(
        &self,
        _assembly: &mut kian_cli::host::AssemblyContext<'_>,
    ) -> Result<(), ServeError> {
        Err(ServeError::Assembly(
            "probe host cannot assemble its bundle".into(),
        ))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_assembly_contribution_refuses_boot() {
    force_no_proxy();
    let dir = temp_dir("ext-host-assembly-fail");
    let sqlite = dir.join("kian.sqlite");
    let (provider_base, _mock) = spawn_mock_provider(0).await;
    let config = write_config(&dir, &sqlite, &provider_base, "127.0.0.1:7347");
    let config = ServeConfig::load(&config).expect("config loads");
    let err = match Server::from_config_with(config, Arc::new(FailingAssemblyHost)).await {
        Ok(_) => panic!("a host that cannot assemble must not serve"),
        Err(err) => err,
    };
    let ServeError::Assembly(message) = err else {
        panic!("expected an assembly refusal, got {err:?}");
    };
    assert!(
        message.contains("probe host cannot assemble"),
        "unexpected refusal: {message}"
    );
}

// ---------------------------------------------------------------------------
// ADR-119: host-contributed harness mounts
// ---------------------------------------------------------------------------

#[test]
fn a_contributed_harness_mount_wins_over_the_in_tree_adapter() {
    let mut host = BTreeMap::new();
    host.insert(
        "claude".to_owned(),
        Arc::new(ProbeDriver {
            drove: Arc::new(AtomicUsize::new(0)),
        }) as Arc<dyn ExtensionLoopDriver>,
    );
    let mounts = HarnessMounts {
        drivers: host,
        worker: HarnessKey::Claude,
        assignees: BTreeMap::new(),
        markers: BridgeMarkers::default(),
        per_agent: true,
    };
    assert!(matches!(
        mounts.bridged_inner(HarnessKey::Claude),
        Some(WorkerInnerDriver::Host(_))
    ));
    assert!(mounts.bridged_inner(HarnessKey::Kian).is_none());
}

/// A host that contributes one named harness mount and counts the calls.
struct ProbeHarnessHost {
    calls: Arc<AtomicUsize>,
    name: &'static str,
}

impl ExtensionHost for ProbeHarnessHost {
    fn name(&self) -> &str {
        "probe-harness-host"
    }

    fn harnesses(
        &self,
        _config: &ServeConfig,
        _hooks: &kian_plugin::hooks::HookBus,
    ) -> Result<HarnessContribution, ServeError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut drivers: BTreeMap<String, Arc<dyn ExtensionLoopDriver>> = BTreeMap::new();
        drivers.insert(
            self.name.to_owned(),
            Arc::new(ProbeDriver {
                drove: Arc::new(AtomicUsize::new(0)),
            }) as Arc<dyn ExtensionLoopDriver>,
        );
        Ok(HarnessContribution { drivers })
    }

    fn assemble<'a>(
        &'a self,
        input: kian_cli::bundle::BundleSeamInput<'a>,
    ) -> BoxFuture<'a, Result<Option<Box<dyn kian_cli::bundle::BundleAssembly>>, ServeError>> {
        common::assemble_bundle(input)
    }
}

fn write_harness_config(
    dir: &std::path::Path,
    provider_base: &str,
    declared: bool,
) -> std::path::PathBuf {
    let sqlite = dir.join("kian.sqlite");
    // The declaration alone is what the host contribution is checked against; the
    // selection path (a bridged worker template or roster entry) is covered by the
    // unit test above, because a bridged default worker template owns its tools and
    // the provider profile still requires a runnable worker toolset.
    let (section, worker_tools) = if declared {
        (
            "  harness:\n    claude:\n      command: /bin/true\n",
            "    tools: [\"fs_read\", \"fs_write\", \"exec\"]\n",
        )
    } else {
        ("", "    tools: [\"fs_read\", \"fs_write\", \"exec\"]\n")
    };
    let yaml = format!(
        r#"listen: "127.0.0.1:0"
storage:
  sqlite: "{sqlite}"
agent:
  id: default
  model_slots:
    main:
      provider: mock
      model: mock-model
  tools: ["fs_read"]
agents:
  router:
    id: router
    version: 3
    model_slots:
      router:
        provider: mock
        model: mock-router
    tools: ["spawn_worker", "reply", "deliver_structured"]
  worker:
    id: worker
    version: 7
    model_slots:
      main:
        provider: mock
        model: mock-worker
{worker_tools}superagent:
  router:
    session_id: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    agent: router
    slot: router
  worker:
    agent: worker
  subscriptions:
    - channel: mock-im
      match: always
      route: router
  channels:
    mock-im:
      type: mock-im
{section}providers:
  mock:
    base_url: "{provider_base}"
    api_key_env: KIAN_E2E_API_KEY
plugins: ["openai-compat", "local-tools", "superagent"]
drain:
  max_iterations: 8
tools:
  root: "{dir}"
  exec_timeout_ms: 5000
recovery:
  budget:
    tokens: 16
    wall_clock_ms: 300000
    retry_cost_tokens: 1
  rules:
    - class: unknown
      action: fail
"#,
        sqlite = sqlite.display(),
        dir = dir.display(),
        section = section,
        worker_tools = worker_tools,
    );
    let path = dir.join("kian.yaml");
    std::fs::write(&path, yaml).expect("write harness config");
    path
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_harness_mount_assembles_through_the_bundle() {
    force_no_proxy();
    let dir = temp_dir("ext-host-harness");
    let (provider_base, _mock) = spawn_mock_provider(0).await;
    let path = write_harness_config(&dir, &provider_base, true);
    let config = ServeConfig::load(&path).expect("config loads");
    let calls = Arc::new(AtomicUsize::new(0));
    Server::from_config_with(
        config,
        Arc::new(ProbeHarnessHost {
            calls: Arc::clone(&calls),
            name: "claude",
        }),
    )
    .await
    .expect("the host harness mount assembles");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "the host harness hook ran once"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_declared_harness_without_a_host_driver_is_refused() {
    force_no_proxy();
    let dir = temp_dir("ext-host-harness-missing");
    let (provider_base, _mock) = spawn_mock_provider(0).await;
    let path = write_harness_config(&dir, &provider_base, true);
    let config = ServeConfig::load(&path).expect("config loads");
    let err = match kian_testkit::assemble(config).await {
        Ok(_) => panic!("a declared harness with no host driver must be refused"),
        Err(err) => err,
    };
    let ServeError::Assembly(message) = err else {
        panic!("expected an assembly refusal, got {err:?}");
    };
    assert!(
        message.contains("superagent.harness.claude"),
        "the refusal must name the declared harness: {message}"
    );
    assert!(
        message.contains("contributes no harness driver"),
        "the refusal must name the missing contribution: {message}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_host_harness_mount_must_be_declared() {
    force_no_proxy();
    let dir = temp_dir("ext-host-harness-undeclared");
    let (provider_base, _mock) = spawn_mock_provider(0).await;
    let path = write_harness_config(&dir, &provider_base, false);
    let config = ServeConfig::load(&path).expect("config loads");
    let err = match Server::from_config_with(
        config,
        Arc::new(ProbeHarnessHost {
            calls: Arc::new(AtomicUsize::new(0)),
            name: "claude",
        }),
    )
    .await
    {
        Ok(_) => panic!("an undeclared host mount must be refused"),
        Err(err) => err,
    };
    let ServeError::Assembly(message) = err else {
        panic!("expected an assembly refusal, got {err:?}");
    };
    assert!(
        message.contains("is not declared in superagent.harness"),
        "unexpected refusal: {message}"
    );
}
