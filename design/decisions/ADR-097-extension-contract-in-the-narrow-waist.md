# ADR-097 — The extension contract lives in the narrow waist, and the loop depends on no plugin crate

- Status: accepted (2026-12-01, operator gate approved)
- Related: [ADR-028](ADR-028-harness-hook-plugins.md) (harness hook plugins),
  [ADR-004](ADR-004-cordis-inspired-plugin.md) (plugin runtime),
  [DESIGN §6.4](../DESIGN.md) (dependency shape), [DESIGN §7](../DESIGN.md) (crate map),
  [PLUGIN-SPEC](../PLUGIN-SPEC.md) (the hook contract's semantics)

## Context

The hook contract — the `HookPorts` trait, the plain serde views the ports carry and the wire
helpers that bound and digest them — was defined inside `kian-plugin`, next to the bus, the
registry and the sidecar supervisor that implement it. Semantics and implementation lived in one
crate, which was fine while the only consumer was the built-in loop and the only provider was the
built-in plugin runtime.

Out-of-tree extension changes that. A harness or loop that wants to receive hook ports has to
*name the trait* and *construct the views*, so an injected `Arc<dyn HookPorts>` alone does not
remove a dependency edge: the type has to be reachable from somewhere. With the contract in
`kian-plugin`, every such edge pulls in the plugin runtime (bus dispatch, registry resolution,
sidecar supervision, `sha2`, process management) even when the extension supplies its own bus and
never loads a sidecar. `kian-loop` therefore carried a `kian-plugin` edge it did not want — the one
edge [ADR-028](ADR-028-harness-hook-plugins.md) allowed — and an out-of-tree hook implementation
could not be written without depending on a crate whose remaining 2.5k lines are irrelevant to it.

The same change needs a stable place for an extension to depend on: the narrow waist (`kian-core`
concepts and seam traits) plus the frozen wire client (`kian-sdk`). Nothing in the tree bound those
two together, so an extension would have had to depend on both and follow their versions
separately.

A second boundary was examined in the same round. `kian-store` holds the truth-path modules
(`event_store`, `inbox`, `wake`, `migrations`) and, beside them, peripheral state that is
infrastructure rather than truth (`cron`, `archive`, `snapshots`, `views`, `artifact`). The plan for
externalizing capability moves or deletes most of that peripheral state; splitting it into crates
first would be churn paid twice. The boundary that matters now is the direction of the dependency,
not the physical crate split.

## Decision

1. **The hook contract is `kian-core::hook`.** The port trait, `SettleCtl`, `SessionSetGuard`, the
   view structs and the wire helpers move to `crates/kian-core/src/hook/` (`ports.rs`, `views.rs`,
   `wire.rs`). They are plain serde data plus small pure functions — no runtime type, no bus, no
   process, no I/O — which is exactly what the narrow waist is for. `kian-core` gains one workspace
   dependency edge, `sha2` (already pinned in the workspace; no new package arrives).

2. **`kian-plugin` re-exports the contract.** `kian-plugin::hooks` re-exports `kian_core::hook::*`, so
   `kian_plugin::hooks::{HookPorts, FrameInfo, SettleView, …}` stays the assembly path for every
   existing caller, and the trait is the *same* trait, not a parallel definition. The runtime keeps
   what is genuinely runtime: `HookId`, `GrantSet`, `HandlerId`, the registry, `Disposer`, tier-0
   dispatch and the sidecar supervisor. A re-export test fails if the two paths ever diverge into
   distinct traits (`crates/kian-plugin/tests/contract_reexport.rs`).

3. **`kian-loop` depends on no plugin crate.** The loop receives `Arc<dyn HookPorts>` by injection and
   constructs the views over the narrow waist. `kian-plugin` moves to `[dev-dependencies]`, where the
   integration tests still build a real `HookBus` to exercise a full turn; production code never names
   it. A guard test pins the loop's `kian-*` dependency set and asserts that `src/react.rs` contains
   no `kian_plugin` token (`crates/kian-loop/tests/narrow_waist.rs`).

4. **`kian-abi` is the extension facade.** The new crate re-exports the narrow waist (`kian_core`, and
   with it `hook`, `seams`, `events`, `control`, `model`, `state`, …) and the frozen wire types
   (`kian_sdk`, also aliased as `kian_abi::wire`), and adds nothing of its own. An out-of-tree
   extension depends on this one crate. The direction is one-way: the runtime never depends on an
   extension. Its version follows the workspace, and its `kian-*` dependency set is pinned to exactly
   `{kian-core, kian-sdk}` by a surface test that also implements `HookPorts` from outside
   (`crates/kian-abi/tests/extension_surface.rs`).

5. **`LoopDriver` is not an extension point yet.** The trait's associated `Ctx` is the orchestrator's
   drain context (`DrainCtx`, `crates/kian-orchestrator/src/engine.rs`), so an external implementation
   would drag `kian-orchestrator` and `kian-store` into the extension surface — the opposite of a
   narrow waist. A differently-shaped loop stays a fork of the built-in path until a drain-handle port
   is designed and reviewed. The seam trait keeps its current definition; this decision records where
   the extension boundary deliberately stops.

6. **The store peripheral split is deferred to the deletions that need it.** No module moves crates in
   this round. Instead `crates/kian-store/tests/waist_boundary.rs` pins the direction: the truth
   modules must not mention `crate::cron`, `crate::archive`, `crate::snapshots`, `crate::views` or
   `crate::artifact`, and each peripheral module must go through `crate::event_store`. When a later
   phase externalizes scheduling or the read surface, those modules move or disappear — the test
   keeps the boundary honest in the meantime.

7. **No event kind, wire frame or config key changes.** This is a dependency-shape decision: the
   event vocabulary, the API contract and the config grammar are untouched, and `kian-sdk` does not
   change at all. A session's bytes and its replay are unaffected.

## Consequences

- An out-of-tree hook implementation depends on `kian-abi` alone: no plugin runtime, no sidecar
  supervisor, no `sha2`-for-digest indirection, no registry.
- `kian-loop`'s production dependency set shrinks to core + llm + orchestrator, so the loop compiles
  and reasons about itself without the plugin surface. The dev-dependency keeps the end-to-end hook
  test that a turn with a real bus still runs through the loop.
- `kian-core` grows one module and one dependency edge; its public surface grows by the contract that
  used to be reachable only through `kian-plugin`.
- The re-export is a compatibility promise: `kian_plugin::hooks::*` must keep resolving, and the
  doc comments at both ends say so.
- The store boundary is pinned by test rather than by crates, so the later externalization can delete
  the peripheral modules without a second move.

## Rejected alternatives

- **Put the contract in `kian-abi`.** Rejected: `kian-abi` re-exports `kian-sdk`, which depends on
  `reqwest`; `kian-plugin` and `kian-loop` do not speak HTTP and would inherit the client stack to
  name a data type. The contract belongs beside the other seam traits in the waist, and the facade
  re-exports it from there.
- **Keep the contract in `kian-plugin` and make extensions depend on `kian-plugin`.** Rejected: that
  is the dependency being removed — an extension that brings its own bus would still compile the
  plugin runtime, its registry and its sidecar supervision.
- **Split `kian-store` into crates now.** Rejected: the peripheral modules are the ones a later phase
  removes, so moving them first pays the churn twice and leaves an empty crate behind. The boundary
  test gives the same guarantee for the direction that matters.
- **Expose `LoopDriver` through `kian-abi` now.** Rejected: with `Ctx = DrainCtx` the extension would
  depend on the orchestrator and its store, and the trait's contract would harden around internals
  that a drain-handle port has not yet isolated.
- **Duplicate the view structs so each crate has its own.** Rejected: two definitions of a serde view
  drift silently and break the byte identity of the hook payloads.

## Verification

- `cargo check --workspace --all-targets`.
- `cargo fmt --all -- --check`.
- `cargo clippy -p kian-core -p kian-plugin -p kian-loop -p kian-abi --all-targets -- -D warnings`.
- The four guard tests: `crates/kian-loop/tests/narrow_waist.rs`,
  `crates/kian-abi/tests/extension_surface.rs`, `crates/kian-plugin/tests/contract_reexport.rs`,
  `crates/kian-store/tests/waist_boundary.rs`.
- `cargo test -p kian-cli --test docs_map` (the crate map and every document link still resolve).

## Limits and unverified items

- Out-of-tree extensions are compiled against a path dependency during development; no crate is
  published for them and no registry version is promised yet.
- `kian-abi` deliberately has no runtime behaviour: a facade cannot be exercised beyond its re-exports
  and the object-safety of the traits it re-exports. The extension's own end-to-end coverage arrives
  with the first externalized capability, not with this decision.
- A `HookBus` implementation that lives outside `kian-plugin` is type-checked by the abi surface test
  but is not exercised against a live turn yet.
- The store boundary test is textual: it catches a new cross-module path in code lines, not a
  semantic dependency introduced through a helper that re-exports the same types.
