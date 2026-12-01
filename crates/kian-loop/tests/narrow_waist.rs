//! The loop's narrow-waist gate: `kian-loop` compiles against the
//! contract crates only — `kian-core` (seams + hook ports), `kian-llm`
//! (the model seam implementation) and `kian-orchestrator` (the drain
//! interface it drives). It must not link `kian-plugin`; the hook bus is
//! injected as `Arc<dyn kian_core::hook::HookPorts>`, so the plugin
//! machinery stays an assembly concern (ADR-097, PLUGIN-SPEC §4).
//!
//! Enforced statically over the manifest and the production sources —
//! the same property `cargo tree -p kian-loop --edges normal` reports.

use std::collections::BTreeSet;

fn manifest_kian_deps() -> BTreeSet<String> {
    let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
    let text = std::fs::read_to_string(manifest).expect("read kian-loop Cargo.toml");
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
fn kian_loop_depends_on_the_contract_crates_only() {
    assert_eq!(
        manifest_kian_deps(),
        BTreeSet::from([
            "kian-core".to_owned(),
            "kian-llm".to_owned(),
            "kian-orchestrator".to_owned(),
        ]),
        "the loop stays on the contract crates: no kian-plugin edge"
    );
}

#[test]
fn the_react_loop_never_names_the_plugin_crate() {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/src/react.rs");
    let src = std::fs::read_to_string(path).expect("read src/react.rs");
    assert!(
        !src.contains("kian_plugin"),
        "src/react.rs names kian_plugin; the loop must speak only kian_core::hook (ADR-097)"
    );
}
