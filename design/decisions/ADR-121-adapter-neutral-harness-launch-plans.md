# ADR-121: Adapter-neutral harness launch plans in the kernel config

- Status: Accepted (2026-12-02)
- Supersedes: none
- Related: [ADR-043](ADR-043-multi-harness-bridge.md), [ADR-119](ADR-119-harness-contribution-seam.md), [ADR-120](ADR-120-bundle-owned-capture-and-tool-pre-port.md)

## Context

The kernel config (`crates/kian-cli/src/config.rs`) parsed the `superagent.harness.{claude,codex,dsh}`
sections and constructed adapter types directly: `kian_claude::ClaudeConfig`,
`kian_codex::CodexConfig`, `kian_dsh::DshDriverConfig` and `kian_harness::ApprovalPolicy`. That made
four bridge crates production dependencies of `kian-cli`: the kernel named every bridge
implementation even though the mounts are built by the reference bundle ([ADR-119](ADR-119-harness-contribution-seam.md))
and the capture proxy and `tool/pre` port had already moved there ([ADR-120](ADR-120-bundle-owned-capture-and-tool-pre-port.md)).

The grammar, the validation (bypass refusal, never policy, step bounds), the `HarnessKey` vocabulary,
the per-agent selection rule and the `session/created.bridge` marker bytes are kernel contract
([HARNESS-BRIDGE](../HARNESS-BRIDGE.md) sections 4.7 and 6). Only the *construction* of an adapter is a
bundle concern.

## Decision

1. The kernel config resolves **adapter-neutral launch plans** and never names an adapter crate in
   production code: `BridgeMountSpec { name, kind, policy, max_steps, step_timeout_ms }` with
   `BridgeKind::{Claude(BridgeLaunch), Codex(BridgeLaunch)}`, `BridgeLaunch { command, args, model,
   cwd, approval_policy, startup_timeout_ms, env }`, `BridgeDecision` / `BridgeRule` /
   `BridgeApprovalPolicy`, and `DshMountSpec` returned by `DshHarnessConfig::to_runtime`.
2. The reference bundle converts the plans into adapter configs in
   `crates/kian-bundle/src/harness.rs`; that conversion is the only place mount construction names
   `kian_claude`, `kian_codex`, `kian_dsh` or `kian_harness` types.
3. Approval-rule parsing and matching semantics stay in `kian-harness`: the kernel keeps the YAML
   grammar, rule ordering and every refusal message (a local `parse_bridge_rule` reproduces
   `Rule::parse`), emits ordered neutral rules, and the bundle maps them onto
   `kian_harness::ApprovalPolicy`.
4. Everything else is unchanged: the grammar, the validation messages, the closed `HarnessKey`
   vocabulary, per-agent selection, the marker bytes, the mount table, the wire, the events, the
   store and the config shape.
5. `kian-cli` drops the four adapter crates from `[dependencies]`; they stay dev-dependencies (the
   live bridge suites drive them directly) and workspace members until the crates themselves move
   out of tree.

## Rejected alternatives

- **Keep naming the adapters in the kernel.** That is the dependency being extracted; a launch plan
  is the narrowest form that keeps the grammar and validation kernel-owned.
- **Open the harness vocabulary to arbitrary names in this change.** Dynamic harness names need a
  separate decision about marker and selection ownership; mixing it into the plan extraction would
  change the config contract while the behavior is meant to be byte-identical.
- **Reimplement approval-rule matching in the kernel** so the config tests can keep evaluating
  decisions: that duplicates policy semantics across crates and lets the two copies drift.
- **Move `ApprovalPolicy` into `kian-core`.** It is a bundle-only concern; widening the narrow waist
  for it contradicts the ownership rule of [ADR-106](ADR-106-kernel-owned-seams.md).

## Consequences

- The production graph of `kian-cli` no longer contains `kian-harness`, `kian-claude`, `kian-codex`
  or `kian-dsh`; they are bundle-only until the crates move out of tree.
- Kernel config tests assert the neutral plan fields (default decision, ordered rules) instead of
  evaluated decisions; decision evaluation is covered by the adapter driver-bridge suites and the
  end-to-end `harness_bridge` / `dsh_bridge` suites.
- An out-of-tree host converts the same launch plans, so the config grammar stays kernel-owned while
  implementations leave.

## Verification

- `cargo check --workspace --all-targets`, `cargo fmt --all -- --check`,
  `cargo clippy --workspace --all-targets -- -D warnings`,
  `cargo test -p kian-cli --test docs_map`, and the full
  `cargo test --workspace --no-fail-fast -- --test-threads=1`.
- L2: `cargo test -p kian-bin --test harness_bridge --test dsh_bridge` runs unchanged and pins the
  `session/created.bridge` marker bytes and the mapped events end-to-end.
- Unverified: the live bridge suites remain environment-gated (`KIAN_CLAUDE_BIN`, `KIAN_CODEX_BIN`,
  `KIAN_DSH_BIN`, `KIAN_DSH_PEER`).
