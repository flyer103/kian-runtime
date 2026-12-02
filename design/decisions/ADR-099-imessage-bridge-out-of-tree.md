# ADR-099 — A process-isolated component may leave the workspace without a kian dependency

- Status: accepted (2026-12-02, operator gate approved)
- Related: [ADR-042](ADR-042-imessage-channel.md) (the iMessage channel),
  [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md) (the extension contract),
  [ADR-098](ADR-098-extension-host-composition-root.md) (the extension host),
  [CHANNEL-IMESSAGE §3](../CHANNEL-IMESSAGE.md) (the bridge ABI),
  [DESIGN §7](../DESIGN.md) (crate map), [SPEC §5](../../docs/SPEC.md) (scope)

## Context

ADR-097 and ADR-098 covered two ways out of the kernel: a capability crate that depends on
`kian-abi`, and a composition-root host that links the assembly crate. Neither fits the macOS
iMessage bridge. `kian-imessage-bridge` is a standalone daemon whose whole surface is a loopback
HTTP ABI: it supervises one `imsg rpc` child, reads `chat.db` under Full Disk Access, sends through
Messages.app under Automation, and owns a disposable `rowid` cursor. Its own docs already said no
kian crate is a dependency and that a different bridge implementation could replace it. The kernel
reaches it over HTTP through `kian-superagent::imessage`, so the bridge is a peer of the runtime,
not a capability inside it.

Leaving it in the workspace cost every kernel gate compile time and an `rusqlite` dependency edge
(no other kernel crate reads SQLite directly; the runtime's own store is `sqlx`), while nothing in
the kernel's semantics depended on the crate's presence. Three carriers were already precedents
for a component living outside the runtime: `kiand` is a separate daemon, the plugin sidecar is a
stdio child process, and the `kian-ext` host binary is a separate composition root.

## Decision

1. **A component whose only kernel contact is a documented wire/ABI contract and that links no kian
   crate may leave the workspace.** The iMessage bridge moves to the `kian-ext` workspace as
   `kian-ext-imessage-bridge`; its `[lib]` name (`kian_imessage_bridge`) and `[[bin]]` name
   (`kian-imessage-bridge`) are unchanged, so operators' LaunchAgent paths, config files, and
   `kian imessage check` keep working.
2. **The contract does not move.** The bridge ABI (health/updates/attachment/send, the sample row,
   cursor and generation discipline) stays normative in [CHANNEL-IMESSAGE §3](../CHANNEL-IMESSAGE.md),
   and the kernel adapter stays in `kian-superagent::imessage`. A replacement bridge needs no
   kernel change; a change to the ABI is a `design/CHANNEL-IMESSAGE.md` change on both sides.
3. **The sample row ships on both sides of the ABI.**
   `crates/kian-ext-imessage-bridge/tests/fixtures/row-with-attachment.json` (kian-ext) and
   `crates/kian-superagent/tests/fixtures/row-with-attachment.json` (kernel) are the same 25-line
   sample, each asserted by its own side's test. There is no shared path across repositories, so a
   field renamed on one side fails its own test and the two copies are reconciled by the ABI
   contract, not by a build-time link.
4. **No wire, seam, event or config change.** No JSON-RPC method, SSE frame, event kind, hook port,
   `ServeConfig` field or `kian-sdk` surface changes; no session's bytes are affected. The kernel
   loses one workspace member, its `rusqlite` workspace dependency, and the bridge's compile time
   from every gate.
5. **The kernel binary is unchanged.** `kian serve` still speaks HTTP to a bridge at the configured
   loopback endpoint; nothing about reachability, allowlists, privacy filtering or voice I/O moves.

## Consequences

- The bridge is built from the `kian-ext` checkout (`cargo build -p kian-ext-imessage-bridge
  --release`), while `kian imessage check` and the LaunchAgent still run the same binary name. The
  runbook records the separate clone.
- The bridge no longer participates in the kernel's four gates. It is compiled and tested in the
  `kian-ext` gates instead, so kernel CI cannot catch a drift in the bridge's own tests — only the
  ABI-level sample row on the adapter side.
- A kian-ext-only checkout cannot build the bridge without the same macOS system libraries the
  kernel previously pulled in transitively; that cost now belongs to whoever builds the bridge.
- Contributors reading the workspace no longer find the bridge source next to the adapter. DESIGN
  §7 and both channel documents name the out-of-tree location to keep discovery direct.

## Rejected alternatives

- **Keep the crate in the workspace.** Rejected: it is a peer process with a wire ABI, so the
  kernel gate pays for code no kernel crate calls, and the `rusqlite`/Full-Disk-Access dependency
  family sits in the runtime's dependency graph for one optional channel.
- **Express the bridge as a `kian-abi` capability crate.** Rejected: there is nothing to contribute
  in-process — the adapter already owns the kernel side and the bridge owns the macOS side, and
  making it depend on `kian-abi` would add a dependency it does not need.
- **Put the ABI in the extension workspace and link the kernel adapter to it.** Rejected: the
  adapter is core-bundle code; linking the kernel to an out-of-tree crate would invert the one-way
  dependency rule of ADR-098. The ABI is a contract document, not a shared type crate — the two
  sides share JSON, and the sample row is the witness.
- **Move the adapter too.** Rejected: the adapter consumes the kernel's channel seam, dedupe and
  receipt accounting (`channel/delivered`), which cannot be reproduced from outside without a wire
  change (see ADR-098's rejected wire carrier).

## Verification

- `cargo check --workspace --all-targets` and `cargo fmt --all -- --check`; `cargo clippy
  --workspace --all-targets -- -D warnings`; `cargo test --workspace -- --test-threads=1`, including
  `crates/kian-superagent/tests/imessage_channel.rs::the_shared_abi_row_arrives_with_its_attachment_metadata`
  (the adapter still carries the sample row's attachment metadata).
- `cargo test -p kian-cli --test docs_map` (ADR series contiguous, crate map complete, links resolve).
- `kian-ext`: `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`,
  `cargo test --workspace` for `kian-ext-imessage-bridge` (its L1/L2 suites moved with it).

## Limits and unverified items

- The move is source-and-build only: the L3 round trip recorded on 2026-11-20 (real Mac + iPhone)
  was not re-run against the kian-ext-built binary. The binary name and ABI are unchanged, but
  TCC/LaunchAgent attribution follows the installed path, so a re-install must re-verify §7.
- The two fixture copies are kept in sync by review, not by a test that reads both repositories.
- `kian-ext` is unpublished; the bridge is built from source against no kian path dependency.
- The `NOTICE` file still names SQLite-family bindings because `sqlx`'s sqlite driver remains a
  kernel dependency; only the direct `rusqlite` edge left.