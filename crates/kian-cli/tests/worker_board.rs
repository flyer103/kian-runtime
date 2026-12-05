//! L2: the live worker board route is bundle-gated (WORKER-MODEL §2.1,
//! API-CONTRACT §5.6, ADR-134).
//!
//! A populated board needs the out-of-tree reference bundle (ADR-123), so its
//! first real probe belongs to the deployment run. What the kernel owns — and
//! what is observable here — is the gate: a kernel-only server keeps every
//! pre-existing surface and answers the board with 404 plus a code, never a
//! believable empty board.
//!
//! Runs with `NO_PROXY=127.0.0.1,localhost` (AGENTS.md gotcha).

use kian_testkit as common;
use std::sync::Arc;

use common::{assemble, force_no_proxy, spawn_mock_provider, temp_dir, write_config};
use kian_cli::config::ServeConfig;
use kian_cli::server::Server;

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

#[tokio::test]
async fn a_kernel_only_server_answers_the_worker_board_404() {
    force_no_proxy();
    let dir = temp_dir("worker-board-404");
    let (provider_base, _mock) = spawn_mock_provider(0).await;
    let sqlite = dir.join("kian.sqlite");
    let path = write_config(&dir, &sqlite, &provider_base, "127.0.0.1:0");
    let config = ServeConfig::load(&path).expect("config");
    let server = assemble(config).await.expect("assemble the kernel host");
    let base = serve(Arc::new(server)).await;
    let client = reqwest::Client::new();

    let resp = client
        .get(format!("{base}/workers"))
        .send()
        .await
        .expect("GET /workers");
    assert_eq!(resp.status(), 404);
    let body: serde_json::Value = resp.json().await.expect("json");
    assert_eq!(body["error"]["code"], "worker_board_unavailable");
    assert!(
        body.get("workers").is_none(),
        "an absent board must not look like zero members: {body}"
    );

    // The gate adds no coupling: the existing surfaces are untouched.
    for surface in ["/healthz", "/metrics"] {
        let resp = client
            .get(format!("{base}{surface}"))
            .send()
            .await
            .expect("surface");
        assert_eq!(resp.status(), 200, "{surface} stays served");
    }
}
