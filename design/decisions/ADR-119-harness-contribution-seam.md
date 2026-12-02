# ADR-119 — Extension hosts contribute named harness mounts

- Status: accepted (2026-12-02)
- Related: [ADR-098](ADR-098-extension-host-composition-root.md) (the extension host as a
  composition root), [ADR-105](ADR-105-out-of-tree-loop-drivers.md) (out-of-tree loop drivers),
  [ADR-106](ADR-106-kernel-owned-seams.md) (kernel-owned seams), [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md)
  (the extension contract in the narrow waist), [ADR-046](ADR-046-harness-request-capture.md)
  (request capture), [ADR-049](ADR-049-per-agent-harness-selection.md) (per-agent harness
  selection), [HARNESS-BRIDGE](../HARNESS-BRIDGE.md) §6/§7/§10, [DESIGN](../DESIGN.md) §6
  (the composition root), [SPEC §5](../../docs/SPEC.md) (scope)

## Context

The harness bridges — the shared skeleton (`kian-harness`), the Claude Code and Codex adapters
(`kian-claude`, `kian-codex`), the dsh driver (`kian-dsh`) and the request-capture proxy — are
compiled into the kernel workspace and named by kernel types: a closed `HarnessKey` vocabulary
(`crates/kian-cli/src/config.rs:1142-1188`), typed `BridgeMountSpec`/`BridgeKind`
(`crates/kian-cli/src/config.rs:1190-1209`), the `DrainBridgeCtx`/`DrainDshCtx` context ports
(`crates/kian-cli/src/superagent.rs:1008-1184`) and the capture hub
(`crates/kian-cli/src/capture.rs`). Moving the adapters out of tree needs a contribution point;
otherwise every out-of-tree adapter would need kernel code.

ADR-105's `ExtensionHost::loop_driver` is not that point: it takes over *every* ordinary
session's drain and is refused together with the `superagent:` bundle (ADR-105 decision 4),
whereas a bridge is one inner worker loop selected per worker template or roster entry inside a
bundle serve, running beside the built-in kian loop.

## Decision

1. **The host contributes named harness drivers.** `crates/kian-cli/src/host.rs` grows:

   ```rust
   pub struct HarnessContribution {
       pub drivers: BTreeMap<String, Arc<dyn ExtensionLoopDriver>>,
   }
   ```

   and a defaulted `fn harnesses(&self, config: &ServeConfig, hooks: &kian_plugin::hooks::HookBus)
   -> Result<HarnessContribution, ServeError>` returning an empty contribution. The kernel host
   contributes none. The hook bus is lent so an out-of-tree adapter can build its own `tool/pre`
   port without a kernel bridge type.

2. **The kernel keeps selection, validation and the marker.** A contributed name must parse as a
   declared harness name, may not be `kian` (the built-in loop is not a mount), and must be
   declared in `superagent.harness` — otherwise assembly refuses (fail-closed). Selection
   (`superagent.worker.harness`, `superagent.roster[].harness`), the per-spawn
   `session/created.bridge` marker bytes, per-assignee resolution and the tool-ownership rules
   stay kernel-owned and byte-identical.

3. **The bundle mounts the contribution without naming an adapter type.** `BundleSeamInput`
   carries the contribution; `assemble_harness_mounts` validates it and records it in
   `HarnessMounts.host`; `bridged_inner` returns the host mount wrapped once by
   `kian_orchestrator::ExtensionLoop`, so the kernel holds `WorkerInnerDriver::Host(Arc<ExtensionLoop>)`
   rather than a concrete adapter. When both a host mount and an in-tree adapter exist for a
   name, the host mount wins — the seam is the replacement point.

4. **It is additive to ADR-105, not a replacement.** The session-wide `loop_driver()` remains
   exclusive with the bundle; named harness mounts are per-assignee worker loops inside a bundle
   serve and never claim the drain. This record states both so the two mechanisms cannot be
   read as contradicting.

5. **No wire, event, store or config-grammar change.** `HarnessContribution` is a library seam;
   `superagent.harness` and its error strings are unchanged; no event kind is added; no session's
   bytes change.

## Consequences

- Moving `kian-harness`/`kian-claude`/`kian-codex`/`kian-dsh` out of the kernel becomes a host
  change plus deletion: the host contributes the drivers, and the kernel keeps the selection,
  marker and validation surface. Until then the in-tree adapters mount exactly as today.
- The kernel still owns the closed harness vocabulary this phase (`kian | dsh | claude | codex`).
  Fully dynamic harness names — a host-defined section under `superagent.harness` — would change
  the config grammar and its load-time error strings; deferred until a host needs a name the
  kernel cannot parse, and it needs its own decision.
- Capture ownership stays kernel-side: the `request_bytes` classification is derived from the
  presence of `superagent.harness.capture`. An out-of-tree capture proxy needs a later seam or
  must own that classification; not decided here.
- The `tool/pre` port stays kernel-side (`crates/kian-cli/src/harness_hooks.rs` adapts the hook
  bus), and the host can build its own from the lent `HookBus` once the adapters leave.

## Rejected alternatives

- **New wire methods per harness.** Rejected: it distributes the execution surface. A bridge is
  an inner loop inside a drain, not a remote executor.
- **Reuse `loop_driver()` for a bridge.** Rejected: it is session-wide and bundle-exclusive, while
  a bridge is one inner worker loop selected per assignee; one serve must run a bridged worker
  beside a built-in one.
- **Host-supplied marker bytes.** Rejected: the marker is audit metadata projected from the event
  stream and its bytes are contract ([EVENT-MODEL](../EVENT-MODEL.md) §3,
  [HARNESS-BRIDGE](../HARNESS-BRIDGE.md) §4.7); the kernel derives it from the harness name so a
  host cannot change the audit trail.
- **Open the config vocabulary in the same change.** Rejected: it changes load-time failures and
  the normative grammar in [HARNESS-BRIDGE](../HARNESS-BRIDGE.md) §6, and it is not needed to
  move the adapters out; the contribution is validated against the declared names.

## Verification

- L1: `crates/kian-cli/tests/extension_host.rs` — a contributed mount wins over the in-tree
  adapter, and a host contribution assembles through the bundle.
- L2: the same suite boots `Server::from_config_with` with a declared `superagent.harness.claude`
  and a probe host, and an undeclared mount refuses assembly; the kernel-host path still boots.
- Gate set: `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`,
  `cargo test --workspace -- --test-threads=1`, `cargo test -p kian-cli --test docs_map`.
- Unverified: a real bridged worker session driven through a host-contributed driver (no
  out-of-tree adapter exists yet; the in-tree path still serves), and the live bridge suites
  (env-gated, unchanged).
