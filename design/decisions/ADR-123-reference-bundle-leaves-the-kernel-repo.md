# ADR-123: The reference bundle leaves the kernel repository

- **Status**: accepted (2026-12-02)
- **Date**: 2026-12-02
- **Supersedes**: the crate placement in ADR-112 (host-owned assembly), ADR-113 (bundle assembly
  crate), ADR-114 (kernel holds no bundle assembly), ADR-115 (cron policy in the bundle), ADR-116
  (job trigger coordinator in the bundle) and ADR-117 (job policy in the bundle). The contracts
  those decisions established — the assembly seam, the two-phase lifecycle, the job policy seam,
  the cron policy loop, the trigger coordinator — are unchanged; only the repository the reference
  implementation lives in changes.
- **Related**: [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md) (extension contract),
  [ADR-098](ADR-098-extension-host-composition-root.md) (host composition root),
  [ADR-105](ADR-105-out-of-tree-loop-drivers.md) (out-of-tree loop drivers),
  [ADR-109](ADR-109-bundle-runtime-handle.md) (bundle runtime handle),
  [ADR-111](ADR-111-binary-is-its-own-package.md) (binary is its own package),
  [ADR-118](ADR-118-read-model-cost-and-off-peak-stay-in-the-kernel.md) (kernel read planes),
  [ADR-122](ADR-122-harness-bridges-out-of-tree.md) (harness bridges out of tree).

## Context

The kernel workspace contained the only reference implementation of the extension contract:
`crates/kian-bundle` (about 19.5k lines), the `BundleHost` that implements
`ExtensionHost::assemble`. `kian-bin` linked it to serve a `superagent:` config, to run the job
and cron verbs and to run `self evidence` / `self verify`; `kian-testkit` depended on it so an
in-process test could boot the bundle; and 30 end-to-end suites across `kian-cli` and `kian-bin`
required it to boot.

Every durable semantic was already kernel-side, and the preceding decisions had reduced the
kernel's coupling to the bundle to seams: `BundleAssembly`/`BundleRuntime` (ADR-109, ADR-112),
the `JobBundlePolicy` seam (ADR-117), the cron policy loop armed by the assembly (ADR-115), and
the harness reconciliation done by the bundle over kernel-owned launch plans (ADR-122). What
remained was placement: the kernel's build still compiled the bundle's worktree executor, publish
tool, job conductor adapters and operator verbs, its test suite treated bundle policy as kernel
evidence, and the product's core claim (a durable execution kernel) could not be built without
the super-agent bundle.

## Decision

1. The reference bundle moves to the `kian-ext` workspace as `crates/kian-bundle`. It keeps the
   `BundleHost` implementation, the assembly, the cron policy loop and its worktree executor, the
   job policy and trigger coordinator, the conductor store/port adapters, the publish tool and
   worker tool scope, the harness mount reconciliation, and the bundle background services.
2. The bootstrap test fixtures move with it: `crates/kian-testkit` is copied to the `kian-ext`
   workspace (same package and module surface, `publish = false`) so the moved suites compile
   unchanged. The kernel keeps `kian-testkit`, minus its bundle dependency, its
   `assemble_bundle`/`BundleHost` re-export and the media probe host; its `assemble` boots the
   kernel host exactly as the `kian` binary does.
3. The kernel becomes kernel-only: `crates/kian-bin` no longer links a bundle crate, and
   `kian serve` refuses a `superagent:` config because no host bundle is assembled
   (`ServeError::Assembly`). This is the ADR-114 contract finally enforced by the only in-tree
   binary.
4. The bundle's operator verbs move to the extension host binary: `job list|status|run|resume|cancel`,
   `cron list|run-now|logs|rm`, `self evidence` and `self verify` are served by `kian-ext-host`.
   `kian self inspect` and every kernel operator surface stay in the kernel binary.
5. The 30 end-to-end suites that boot a bundle move to the extension workspace's
   `kian-ext-host/tests`, where the binary they spawn is `kian-ext-host`. The kernel keeps the
   suite coverage that does not need a bundle: the store, engine, recovery, wire, CLI, read-model
   and kernel-host assembly tests.
6. The kernel keeps every durable semantic and every seam: the cron schedule/firing tables and
   cursor in `kian-store`, the inbox, channel admission/dedupe/receipts/outbox/routing, the job
   status/metrics/cost read planes, `BundleAssembly`/`BundleRuntime`, `JobBundlePolicy`, the
   `superagent:` config grammar, and the harness declaration/selection/marker contract. The bundle
   owns policy and assembly; it owns no event, wire or store shape.
7. `kiand` stays a kernel crate; its entry point is a thin `main` over a library `run_argv`, so the
   extension host can ship its own `kiand` binary for the worker/daemon suites it hosts.
8. No event kind, wire method, store schema, config key or config shape changes. The moved suites
   assert the same committed bytes they asserted in the kernel.

## Rejected alternatives

- **Keep the bundle in-tree.** It is the reference *bundle*, not the kernel: keeping it makes the
  kernel build compile bundle policy, keeps e2e evidence coupled to a specific policy assembly, and
  leaves the product unable to present itself as a durable kernel with an optional reference
  bundle.
- **Make the bundle a `kian-core` seam.** The bundle is policy on top of the seams that already
  exist; a second, bundle-shaped core seam would put Router/Worker vocabulary in the core and
  invert the narrow waist.
- **Add wire methods for the moved verbs.** The verbs are operator surfaces over kernel read
  planes and bundle policy; a wire method per verb would grow the frozen contract for no semantic
  gain. The out-of-tree host links the assembly library instead.
- **Delete the bundle instead of moving it.** The bundle is the product's proof that the
  durability layer composes into a super-agent; deleting it would remove the evidence, not just
  the placement.
- **Move `kian-superagent` at the same time.** Its Router/Worker types are still named by
  kernel-owned ports and its config grammar is still parsed by the kernel; moving it requires
  opaque-ing that grammar and inverting the port direction, which is a separate change.

## Consequences

- The kernel workspace has seventeen crates; `kian-cli`'s production graph, the kernel binary and
  the kernel test suite name no bundle crate.
- `kian serve` with a `superagent:` section now fails closed instead of booting the reference
  bundle. Serving a super-agent requires an extension host (`kian-ext-host`), including the moved
  verbs. This is a deliberate behavior change, documented in SPEC and advanced.md.
- Bundle policy e2e coverage lives in the extension workspace and is gated by its CI, which pins a
  kernel revision; the kernel's own suite no longer boots a bundle.
- `kian-testkit::assemble` boots the kernel host; tests that need a bundle use the extension
  workspace's copy of the fixtures.
- Docs, runbooks and model documents point at the `kian-ext` workspace for the bundle crate, its
  operator verbs and its e2e evidence.

## Verification

- Kernel gates after the move: `cargo check --workspace --all-targets`, `cargo fmt --all --
  --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test -p kian-cli --test
  docs_map` and the full serialized workspace suite are green; the kernel-host assembly tests pin
  the `superagent:` refusal and the extension-tool/channel contribution paths.
- Extension-workspace gates after the move: build, clippy, and the full serialized suite (including
  the 31 moved suites and the host web-tool L3 test) are green.
- The moved suites assert the same event chains and bytes as before; the kernel suite keeps every
  non-bundle contract.

## Unverified

- The kernel binary's former in-process bundle serve path no longer exists by design; there is no
  test for it (there is nothing to serve). The refusal is covered.
- The extension workspace's CI has not run on GitHub Actions for this revision; the local gates
  above are the evidence, and the workflow pins `KIAN_EXT_KERNEL_REF` until the kernel change
  merges.
- The env-gated live harness legs remain environment- and model-dependent and can honestly fail.