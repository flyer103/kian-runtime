# ADR-122: The harness bridges are an extension, not kernel crates

- **Status**: accepted (2026-12-02)
- **Date**: 2026-12-02
- **Supersedes**: the crate placement of ADR-043 (the bridge implementations), and the bundle
  ownership of the capture proxy and the `tool/pre` port recorded in ADR-120. The contracts those
  decisions established — the mapping, the approval policy, the durable marker, the capture
  semantics — are unchanged.
- **Related**: [ADR-010](ADR-010-dsh-session-mapping.md) (dsh contract v0),
  [ADR-043](ADR-043-multi-harness-bridge.md) (multi-harness bridge),
  [ADR-045](ADR-045-harness-approvals-at-tool-pre.md) (`tool/pre` dispatch),
  [ADR-046](ADR-046-harness-request-capture.md) (request capture),
  [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md) (extension contract),
  [ADR-105](ADR-105-out-of-tree-loop-drivers.md) (out-of-tree loop drivers),
  [ADR-119](ADR-119-harness-contribution-seam.md) (named harness contribution),
  [ADR-120](ADR-120-bundle-owned-capture-and-tool-pre-port.md) (bundle-owned capture and port),
  [ADR-121](ADR-121-adapter-neutral-harness-launch-plans.md) (adapter-neutral launch plans).

## Context

The harness bridges were kernel crates: `kian-harness` (the shared skeleton),
`kian-claude`, `kian-codex` and `kian-dsh`. `kian-cli` named their types in config
resolution (ADR-121 moved that to adapter-neutral launch plans), the reference bundle
constructed them and owned the request-capture proxy and the hook-bus `tool/pre` port
(ADR-120), and `kian-bin` compiled the fixture peers so its mounted bridge suites could
spawn them.

Nothing in the kernel's contract depends on which harnesses exist. The durable semantics — the
event kinds a bridge maps onto, the fence/append path, the per-spawn `session/created.bridge`
marker, the per-assignee selection, the assembly refusal of an undeclared mount — are all
kernel-owned and were already separated by ADR-119 (a named contribution point) and ADR-121
(adapter-neutral plans). Keeping the adapters in the workspace made the kernel build four
external-protocol clients and two child-process protocols it never invokes itself, and made the
kernel's tests the only place where the bridges were evidence.

## Decision

1. The bridge implementations move to the `kian-ext` workspace: `kian-ext-harness`, `kian-ext-claude`,
   `kian-ext-codex` and `kian-ext-dsh`. They depend on `kian-abi` and adapt the engine's drain
   handle themselves, erasing each driver behind `ExtensionLoopDriver` (`kian-ext-harness`
   carries the bridge ctx adapter, `kian-ext-dsh` its own).
2. The request-capture proxy and the bridge `tool/pre` port move with them into the extension
   host. The kernel keeps the `superagent.harness.capture` grammar, `CaptureSettings`, the
   `request_bytes` classification and the marker bytes; the host records and forwards the bytes.
3. The kernel keeps the grammar, the adapter-neutral launch plans, the per-assignee selection,
   the assembly validation and the `session/created.bridge` marker bytes. It compiles in no
   adapter.
4. The reference bundle reconciles declared `superagent.harness` names against the drivers the
   host contributes, fail-closed in both directions: a declared harness with no contributed
   driver refuses assembly, and a contributed driver whose name is not declared refuses assembly.
   The kernel mounts what the bundle hands it and names no adapter type.
5. Therefore a `superagent.harness.*` declaration is served only by an extension host (for
   example `kian-ext-host`). The in-tree `kian` binary refuses it at assembly with an actionable
   error instead of silently dropping the session onto the built-in loop.
6. No event kind, wire method, store schema, config key or config shape changes. The
   `session/created.bridge` payload is byte-identical because the marker is still computed in the
   kernel from the same declaration.

## Rejected alternatives

- **Keep the adapters in the kernel workspace.** They are protocol clients of external tools; the
  kernel's narrow waist (constraint 10, ADR-097) is the wrong home for them, and the runtime's
  promise is the durable session, not any one harness.
- **Turn the adapters into a `kian-core` seam.** A bridge is a loop driver, and `LoopDriver` is
  already the seam; a second adapter-specific seam would put claude/codex/dsh vocabulary in the
  core.
- **Have the host supply the marker bytes.** The marker is an audit fact of the session contract
  ([EVENT-MODEL](../EVENT-MODEL.md), HARNESS-BRIDGE §4.7); a host-supplied payload could drift
  per deployment. The kernel derives it from the declaration, as before.
- **Delete the bridges outright.** They are the product's proof that the durability layer is
  harness-neutral; the capability stays, its placement changes.

## Consequences

- The kernel workspace has eighteen crates; `kian-cli`'s production dependency graph, the
  reference bundle's and `kian-superagent`'s name no bridge crate.
- The mounted `kian serve` bridge e2e and the live harness suites move to the extension
  workspace with the fixture peers. The per-agent marker e2e
  (`kian-bin/tests/superagent_multiagent.rs::per_agent_harness_markers_ride_each_spawn`) was
  deleted rather than ported: it drove the in-tree Codex fixture peer, which no longer exists
  here. The marker derivation itself remains kernel-owned and unit-tested; the mounted
  per-spawn marker path is unverified in this repository. **Unverified in this repository afterwards:** K's binary-level
  harness mount path (covered by an L2 assembly-refusal test instead), the live Claude/Codex/dsh
  legs, and the deleted `dsh_conformance` suite's exact coverage (the mapping rows are pinned by
  `kian-ext-dsh/tests/driver_bridge.rs`, but the retired suite also asserted both directions and
  byte-identical re-import replay).
- The capture proxy's loopback proxy is host-owned; the kernel keeps the grammar and the audit
  classification. A host that does not implement capture cannot make a bridge session `exact`.
- Docs, runbooks and the contributor peer guide point at the `kian-ext` workspace for the bridge
  crates and their live evidence.

## Verification

- `cargo check --workspace --all-targets`, `cargo fmt --all -- --check`,
  `cargo clippy --workspace --all-targets -- -D warnings` and the full serialized workspace test
  suite are green after the move.
- The kernel's assembly-refusal contract is pinned by an L2 test: a config that declares
  `superagent.harness.claude` with no host contribution refuses startup with an error naming the
  declaration and the missing driver.
- The reference bundle's reconciliation (declared without driver, driver without declaration),
  the marker bytes and the per-assignee selection are unchanged at the type level.
- The extension workspace's own gates cover the moved crates and their fixture peers.
