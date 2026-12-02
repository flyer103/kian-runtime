# ADR-120 — The reference bundle owns the harness capture proxy and the tool-pre port

- Status: accepted (2026-12-02)
- Deciders: kian maintainers
- Related: ADR-046 (harness request capture), ADR-045 (tool/pre consultation), ADR-119 (named harness contribution)

## Context

The kernel used to own two files that only the harness bridges need:

- `crates/kian-cli/src/capture.rs` — the loopback request-capture proxy (ADR-046). It records every
  model-visible request body before forwarding it, and refuses (502, no forward) when it cannot
  record. `request_bytes:"exact"` in the `session/created.bridge` marker is defined by the presence
  of the `superagent.harness.capture` section, and the proxy is what makes that claim true.
- `crates/kian-cli/src/harness_hooks.rs` — `BusToolPre`, the `kian_harness::ToolPrePort` adapter that
  turns a bridge `tool/pre` call into the plugin bus `tool/pre` hook (ADR-045), with the
  `surface:"harness"` view.

ADR-119 moved bridge construction into the reference bundle: the bundle now builds the declared and
host-contributed drivers, adapts `BridgeCtx`/`DshCtx` onto `DrainAccess` and erases them behind
`ExtensionLoopDriver`. The capture hub and the tool-pre port are construction-time collaborators of
exactly those drivers — the kernel no longer has a place to inject them, and it would keep a
`kian_harness` dependency for types only the bundle consumes. Leaving them in the kernel keeps the
kernel naming bridge crates it no longer needs (the goal of the extraction).

## Decision

1. `kian-bundle` owns the capture proxy (`crates/kian-bundle/src/capture.rs`, `CaptureHub`) and the
   bridge tool-pre port (`crates/kian-bundle/src/harness_hooks.rs`, `BusToolPre`). `capture` is a
   public module (the live capture tests and operators reference `CaptureHub`); `harness_hooks` stays
   crate-private.
2. The kernel keeps the config grammar `superagent.harness.capture`, the `CaptureSettings` type, the
   `request_bytes` classification (present capture section = `exact`) and the marker bytes. The marker
   is an audit contract (EVENT-MODEL §3, HARNESS-BRIDGE §4.7) and stays kernel-owned.
3. The bundle starts the hub inside `assembly` (unchanged ordering: after config validation, before
   drivers are built), passes its base URL to the claude/codex adapters and wires `BusToolPre` into
   every bridge driver. `kian serve` behavior is byte-identical: same listen-on-loopback, same
   fail-closed 502, same forwarded headers, same hook view.
4. An out-of-tree harness host that wants `request_bytes:"exact"` must own its capture proxy and the
   classification of that claim. Today the kernel computes it from kernel config, so an out-of-tree
   host cannot yet serve that combination; the ownership question moves with the config vocabulary in
   the next slice (HARNESS-BRIDGE grammar ownership) and is recorded here as an open item, not
   silently dropped.

## Rejected

- **Hoist capture into a `kian-core` seam now.** No out-of-tree consumer exists yet, and a new
  narrow-waist trait (with a new ADR and a new drift surface) buys nothing while the only
  implementation and only consumer are in the same crate.
- **Pass a `CaptureSource` handle through the harness contribution input.** That would let a host
  supply a hub while the kernel still classifies `request_bytes` from a config section the host does
  not own — a claim the kernel cannot verify.
- **Keep both files in the kernel.** The kernel would keep a `kian_harness` dependency for a port it
  no longer constructs and for a proxy no kernel code starts; the bundle would reach across the
  boundary for them.

## Consequences

- The kernel loses two modules (~440 lines with their unit tests) and the `axum`/`reqwest` imports
  they carried; `kian-bundle` gains `axum` and `reqwest` workspace dependencies.
- No event, wire, store, config-shape or CLI change. `superagent.harness.capture` still parses
  identically, still gates capture, still moves the marker byte.
- `CaptureHub` is reachable as `kian_bundle::capture::CaptureHub`; the two live capture suites
  (`live_capture_resume`, `live_claude_capture_resume`) import it from there. Those suites stay
  environment-gated and were not run here.
- A future out-of-tree harness host does not inherit request capture; it must provide its own proxy
  and the marker classification must follow it. That is the open item above.

## Verification

- `cargo check --workspace --all-targets`, `cargo fmt --all -- --check`,
  `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test -p kian-cli --test docs_map`,
  `cargo test --workspace -- --test-threads=1`.
- L2: `crates/kian-bin/tests/harness_bridge.rs` and `crates/kian-bin/tests/dsh_bridge.rs` (fixture
  peers, marker bytes and honest ends) pass unchanged.
- Unverified: the two environment-gated live capture suites (need real `claude`/`codex` binaries and
  provider credentials); an out-of-tree host with capture (not implemented until the config-ownership
  slice).
