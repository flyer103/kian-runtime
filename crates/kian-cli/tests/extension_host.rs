//! L2: the extension-host seam (ADR-098).
//!
//! Two assemblies of the same kernel: one with a host that contributes a tool
//! provider, one with the kernel host. The model's tool list — the bytes the
//! provider actually receives — is the observable: a host tool is mounted and
//! reachable, and the kernel binary carries none.
//!
//! Runs with `NO_PROXY=127.0.0.1,localhost` (AGENTS.md gotcha).

mod common;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use common::{
    ConfigTuning, force_no_proxy, spawn_mock_provider, temp_dir, wait_for, write_config,
    write_config_with,
};
use futures::future::BoxFuture;
use kian_cli::config::ServeConfig;
use kian_cli::host::ExtensionHost;
use kian_cli::server::{ServeError, Server};
use kian_core::seams::{ToolCall, ToolError, ToolProvider, ToolResult, ToolSchema};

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
