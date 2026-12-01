//! The extension surface gate: a `kian-ext` crate depends on `kian-abi`
//! and nothing else from this workspace. The facade re-exports the
//! runtime contract (seam traits, hook ports, event vocabulary, wire
//! types), so an extension implementing a seam or a hook bus needs no
//! `kian-plugin`/`kian-store`/`kian-cli` edge and never sees plugin
//! internals (ADR-097).
//!
//! Two properties are pinned here: the manifest names exactly
//! `kian-core` + `kian-sdk`, and an out-of-tree type can implement
//! `hook::HookPorts` with `std` alone (no `futures` dependency needed).

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use kian_abi::hook::{
    AdmitDraft, AdmitVerdict, HookPorts, RecoveryView, RequestMeta, ResponseView, SettleCtl,
    SettleVerdict, SettleView, ToolCallView, ToolPostView, ToolVerdict,
};

fn manifest_kian_deps() -> BTreeSet<String> {
    let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
    let text = std::fs::read_to_string(manifest).expect("read kian-abi Cargo.toml");
    let deps_section = text
        .split("[dev-dependencies]")
        .next()
        .expect("dev-dependencies section present");
    let deps = deps_section
        .split("[dependencies]")
        .nth(1)
        .expect("dependencies section present");
    deps.lines()
        .map(str::trim)
        .filter_map(|l| l.split(['=', '.', ' ']).next())
        .map(str::trim)
        .filter(|name| name.starts_with("kian-"))
        .map(str::to_owned)
        .collect()
}

#[test]
fn the_extension_facade_depends_on_the_contract_and_the_wire_only() {
    assert_eq!(
        manifest_kian_deps(),
        BTreeSet::from(["kian-core".to_owned(), "kian-sdk".to_owned()]),
        "an extension sees kian-core (semantics) + kian-sdk (wire) through kian-abi"
    );
}

type Boxed<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// A hook bus implemented outside the runtime: only `std` + `kian-abi`.
/// This is the compile-time proof that the port contract moved to the
/// narrow waist — no plugin crate, no bounds beyond the trait's own.
struct ExternalBus;

impl HookPorts for ExternalBus {
    fn admit(&self, _draft: &AdmitDraft) -> Boxed<AdmitVerdict> {
        Box::pin(async { AdmitVerdict::Next })
    }
    fn request(&self, _meta: &RequestMeta) -> Boxed<()> {
        Box::pin(async {})
    }
    fn response(&self, _view: &ResponseView) -> Boxed<()> {
        Box::pin(async {})
    }
    fn tool_pre(&self, _call: &ToolCallView) -> Boxed<ToolVerdict> {
        Box::pin(async { ToolVerdict::Allow })
    }
    fn tool_post(&self, _view: &ToolPostView) -> Boxed<()> {
        Box::pin(async {})
    }
    fn recover(&self, _view: &RecoveryView) -> Boxed<()> {
        Box::pin(async {})
    }
    fn settle(&self, _view: &SettleView, _ctl: Arc<dyn SettleCtl>) -> Boxed<SettleVerdict> {
        Box::pin(async { SettleVerdict::Allow })
    }
}

#[test]
fn an_external_type_can_implement_the_hook_ports() {
    let bus: Arc<dyn HookPorts> = Arc::new(ExternalBus);
    drop(bus);
}

#[test]
fn the_seam_traits_stay_object_safe_through_the_facade() {
    fn object_safe<T: ?Sized>() {}
    // LoopDriver is deliberately absent: its Ctx associated type is the
    // orchestrator's drain handle, so an out-of-tree loop would need
    // kian-orchestrator (and through it the store). The extension seams are
    // the hook ports plus the channel/tool/model/exec seams below.
    object_safe::<dyn kian_abi::seams::ChannelAdapter>();
    object_safe::<dyn kian_abi::seams::ModelProvider>();
    object_safe::<dyn kian_abi::seams::ToolProvider>();
    object_safe::<dyn kian_abi::seams::ExecBackend>();
    object_safe::<dyn kian_abi::seams::RecoveryPolicySource>();
    object_safe::<dyn kian_abi::seams::WatchdogSource>();
}

#[test]
fn the_wire_and_event_vocabulary_are_reachable_through_the_facade() {
    let client = kian_abi::wire::KianClient::new("http://127.0.0.1:0");
    drop(client);
    let _ = kian_abi::hook::EXEC_WORKER_KEY;
    // The facade re-exports the same event type the runtime appends.
    fn _same_event(_: kian_core::events::Event) {}
}
