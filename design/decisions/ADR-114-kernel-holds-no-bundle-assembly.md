# ADR-114: The kernel holds no bundle assembly

Status: Accepted (P2, slice B)
Date: 2026-12-02

## Context

ADR-113 extracted the reference bundle assembly into `kian-bundle` and kept the inline arm in
`server.rs` as a one-release fallback, so an out-of-tree host that had not adopted
`ExtensionHost::assemble` kept booting. That fallback has done its job: the extension workspace
host now links `kian-bundle` and delegates `assemble` to it (kian-ext commit for the host-owned
assembly), so no supported host depends on the kernel arm any more.

Keeping the arm is not free. It is a second assembly path that must stay behaviorally identical to
`kian-bundle`, it keeps the super-agent assembly (agents, channels, harness mounts, capture,
cron/job lowering) compiled into the kernel library, and it hides the one seam ADR-112 exists to
define: a host that supplies no bundle must be told so, not silently served a kernel-side bundle.

## Decision

The kernel holds no bundle assembly. A `superagent:` config whose host returns no
`BundleAssembly` is refused at startup with `ServeError::Assembly` and the message
`the config declares the superagent: bundle but the extension host supplies no bundle assembly`
([ADR-112](ADR-112-host-owned-bundle-assembly.md), [ADR-113](ADR-113-bundle-assembly-crate.md)).

- **One path.** The inline arm, its private helpers (`env_credential`,
  `assemble_harness_mounts`), the `AssembledServices` enum and the `ServeLoopDriver::SuperAgent` /
  `JobOnly` variants are deleted. The drain driver is the host's `BundleAssembly::driver` result
  (`ServeLoopDriver::Host`), the built-in loop (`Plain`), the memory merge or a host loop driver;
  nothing else.
- **The kernel observes, it does not assemble.** The plan assertions that used to reach private
  `Server` fields stay possible through three read-only accessors (`views_maintenance_armed`,
  `views_plan_board_enabled`, `child_inactivity_ticker_armed`). They expose the kernel's own
  composed plan, not bundle state.
- **Test fixtures boot through the reference host.** `kian-testkit` re-exports the bundle host and
  offers `assemble` / `assemble_file`, so an integration test boots the same way `kian-bin` does.
  The unit tests that used those fixtures moved into an integration test
  (`crates/kian-cli/tests/assembly_plans.rs`): a dev-dependency cycle means the testkit links a
  second copy of `kian-cli`, whose `Server` type is not the crate-under-test's, so a unit test
  cannot use a dev-only helper that returns that type.
- **No wire, event, store or config change.** The refusal reuses `ServeError::Assembly`
  (ADR-098's host contract); no event kind, wire method, stored byte or config key changes.

## Rejected alternatives

- **Keep the fallback indefinitely.** Two assembly paths drift; the kernel library then also owns
  the super-agent policy assembly, which is the coupling this slice removes.
- **Have the kernel link `kian-bundle` when no host assembles.** It inverts the arrow: the kernel
  would depend on the bundle it is supposed to be independent of, and a kernel-only binary would
  start shipping bundle policy again.
- **Ignore `superagent:` silently with a warning.** An operator asking for the bundle would get a
  server without it; the honesty rule of the design applies to configuration too.
- **Feature-gate the arm.** A cargo feature selects what a binary *contains*; the question here is
  which side owns a policy assembly, and a feature would leave both owners in the tree.

## Consequences

- One assembly path exists and it lives outside the kernel. The in-tree binary (`kian-bin` ->
  `kian-bundle`), the out-of-tree host (`kian-ext-host` -> `kian-bundle`) and any host that
  implements `assemble` itself all run the same seam.
- A host that serves `superagent:` without an assembly now fails loudly at startup instead of
  booting in-kernel. This is the intended observable change; the refusal names the missing
  capability.
- `kian-cli` no longer compiles the super-agent assembly body: its dependency edge into
  `kian-superagent` is the plugin registration the host supplies, not the assembly that builds it.
- The fallback window is closed: ADR-113's transitional state ends here, and the release note
  carries the boot requirement (an assembly host, or no `superagent:` section).

## Verification

- Workspace `cargo check`, `cargo fmt --check`, `cargo clippy -D warnings` and the serialized
  full test suite are green.
- The negative test is the seam's contract: `Server::from_config` (kernel host) on a `superagent:`
  config returns `ServeError::Assembly` containing `no bundle assembly`.
- Every in-process bundle suite boots through `kian-testkit::assemble*` (which links
  `kian_bundle::BundleHost`); every `CARGO_BIN_EXE_kian` suite boots the in-tree binary, which
  links the same host.
- The out-of-tree host was exercised against the real binary in the extension workspace: a
  `superagent:` config served by `kian-ext-host` boots and answers `/healthz` (host repo
  verification), so both composition roots are covered.
- Unverified: byte-identity of the two binaries (impossible across a package split; acceptance is
  observable behavior), and any third-party host implementing `assemble` itself (the seam is
  public and documented; no such host is known).
