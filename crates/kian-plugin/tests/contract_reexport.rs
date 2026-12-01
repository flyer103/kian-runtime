//! The plugin's compatibility gate: the hook contract now lives in
//! `kian_core::hook`, and `kian_plugin::hooks` is a re-export of it, not a
//! second copy (ADR-097). The two paths must name the **same** trait, so
//! an assembly that hands `Arc<HookBus>` to the loop (which speaks
//! `kian_core::hook::HookPorts`) type-checks with no shim.

#[test]
fn the_hook_ports_are_one_trait_across_plugin_and_core() {
    let via_plugin: Option<Box<dyn kian_plugin::hooks::HookPorts>> = None;
    // Compiles only if the two paths resolve to the same trait object.
    let via_core: Option<Box<dyn kian_core::hook::HookPorts>> = via_plugin;
    assert!(via_core.is_none());
}

#[test]
fn the_set_guard_is_one_trait_across_plugin_and_core() {
    let via_plugin: Option<Box<dyn kian_plugin::hooks::SessionSetGuard>> = None;
    let via_core: Option<Box<dyn kian_core::hook::SessionSetGuard>> = via_plugin;
    assert!(via_core.is_none());
}

#[test]
fn the_view_types_keep_their_historical_plugin_path() {
    // Assembly code (kian-cli, kian-superagent, sidecar runner) imports
    // these through kian_plugin::hooks; the re-export must keep them.
    fn _frame(_: kian_plugin::hooks::FrameInfo) {}
    fn _admit(_: kian_plugin::hooks::AdmitDraft) {}
    fn _tool(_: kian_plugin::hooks::ToolCallView) {}
    fn _settle(_: kian_plugin::hooks::SettleView) {}
    let _ = kian_plugin::hooks::EXEC_WORKER_KEY;
}
