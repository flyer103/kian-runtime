# ADR-108: The engine runs one erased driver handle

Status: Accepted (P2)
Date: 2026-12-02
Extends: [ADR-105](ADR-105-out-of-tree-loop-drivers.md) (the drain-scoped driver port),
[ADR-107](ADR-107-extension-assembly-plugins.md) (host-contributed assembly).
Related: [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md),
[ADR-106](ADR-106-kernel-owned-seams.md).
Supersedes: nothing.

## Context

P2 moves the multi-agent bundle's assembly out of the kernel. The kernel's engine handles were typed
`Engine<ServeLoopDriver>`, and `ServeLoopDriver` is an enum defined in `kian-cli/src/superagent.rs` —
bundle-owned assembly code that leaves the kernel in P2. That typing has two consequences:

- The kernel's `Server::engine`, the bundle inbox port and the service-startup path all name a type
  that is about to move out, so an out-of-tree host could not hand the kernel its driver without
  the kernel keeping a reference to the bundle crate.
- `Engine<D>` stores `Arc<D>` and its `D` must be a sized `LoopDriver`; handing over a
  `Arc<dyn LoopDriver<Ctx = DrainCtx>>` directly makes inference pick the unsized `dyn` type.

`LoopDriver` itself is a contract seam and stays in `kian-core::seams` (ADR-097). What is missing is
the engine-side handle that makes the driver object-safe at the assembly boundary.

## Decision

1. **One named handle.** `kian_orchestrator::SharedDriver` wraps
   `Arc<dyn LoopDriver<Ctx = DrainCtx>>` and implements `LoopDriver` by delegation. It lives in the
   orchestrator because it is engine composition, not a contract seam — the trait stays in the core.
2. **Resolve, then erase once.** Assembly still picks a concrete variant (the built-in loop, the
   bundle router, the memory router or an out-of-tree driver), and the memory merge still reads the
   concrete enum before wrapping. The erased `SharedDriver` is constructed once, immediately before
   `Engine::new`; `Engine<D>` keeps storing `Arc<D>`, so the handle adds one allocation and one
   delegation call, never a per-event or per-request change.
3. **No kernel engine handle names a bundle driver.** `Server::engine`, the bundle inbox port and
   service startup are typed `Engine<SharedDriver>`. The in-tree `ServeLoopDriver` enum remains the
   *assembly selector* while the bundle is in-tree; when assembly moves out (P2 slice B) the host
   returns a `SharedDriver` and the kernel keeps this exact engine type.
4. **No blanket `Arc` impl.** `impl<D: LoopDriver + ?Sized> LoopDriver for Arc<D>` also compiles,
   but it makes `Engine<Arc<dyn ...>>` store `Arc<Arc<dyn ...>>` and lets inference choose the
   unsized type; a named wrapper keeps `D` sized and states the seam in one place.
5. **No wire, event, store or config change.** The driver objects, their `drive` calls and the
   assembly order are identical; only the static type of the engine handle changes.

Alternatives rejected:

- **Keep `Engine<ServeLoopDriver>`.** Blocks P2: the type is defined in code that is leaving the
  kernel, and the host would have to link bundle assembly just to name the engine.
- **Make `Engine` non-generic by storing `Arc<dyn LoopDriver<Ctx = DrainCtx>>` internally.** A
  wider change to `kian-orchestrator` than the extraction needs, and it would remove the generic
  bound that keeps custom in-tree drivers (tests, cron settling drivers) statically typed.
- **Return the erased handle from `ExtensionHost` without a wrapper type.** The kernel would still
  need a sized `D` for `Engine<D>`; the wrapper is that `D` and documents the erasure point.

## Consequences

- The kernel's server and engine signatures no longer name bundle driver types, so P2 slice B can
  return a driver across the host seam as `SharedDriver` with no further engine change.
- Every existing driver path (plain, superagent, job-only, memory, external) is wrapped the same
  way, so behavior is unchanged and covered by the existing e2e/L2 suites.
- `ServeLoopDriver` remains a kernel-internal assembly enum; it is not part of the extension
  contract and can move out with the bundle's assembly without changing this decision.

## Verification

- Workspace gates: `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D
  warnings`, `cargo test --workspace -- --test-threads=1`, `docs_map`.
- Driver paths: the plain, superagent/job-only and memory assemblies are exercised by the existing
  L2/e2e suites; the external (host) variant by
  `crates/kian-cli/tests/extension_host.rs` (`a_host_loop_driver_runs_the_drain_and_the_kernel_writes_the_end`).
- Unverified: the bundle's own assembly extraction and the bundle-runtime read surfaces — P2 slice B.

## References

- [ADR-105](ADR-105-out-of-tree-loop-drivers.md) — the object-safe drain port and `ExtensionLoop`.
- [ADR-107](ADR-107-extension-assembly-plugins.md) — host-contributed assembly plugins.
- [DESIGN](../DESIGN.md) §6.4 — the extension host seam.
- [DESIGN](../DESIGN.md) §7 — the crate map.