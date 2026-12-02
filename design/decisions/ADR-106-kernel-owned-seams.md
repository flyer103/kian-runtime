# ADR-106: Seams the bundle consumes but the kernel implements live in the narrow waist

Status: Accepted (P2 prerequisite)
Date: 2026-12-02
Extends: [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md) (the `kian-abi` facade),
[ADR-105](ADR-105-out-of-tree-loop-drivers.md) (the drain-scoped port).
Related: [ADR-038](ADR-038-memory-injection-for-internal-sessions.md) (the session-bootstrap seam).
Supersedes: nothing.

## Context

P2 moves the multi-agent bundle out of the kernel. The bundle is not only a consumer of kernel
semantics — it is also a *caller* of hooks the kernel implements. The session-bootstrap seam
(ADR-038) is the first such case: creation-time memory injection lives in the kernel (the memory
plane is a kernel capability through P4), while the unattended session creators that must run the
hook before the first admit — the resident Router, delegated workers, cron targets — live in the
bundle. The trait was defined in `kian-superagent`, which means the kernel implemented a trait
owned by a crate that is scheduled to leave the tree: the kernel would then depend on a bundle
crate for a seam the bundle only calls.

The direction of the dependency is the whole point of the narrow waist (constraint 10): the kernel
must be able to name every seam it implements without naming the bundle, so the definition belongs
to the kernel side of the edge — kernel → seam ← bundle. The same reasoning already produced the
hook port contract in `kian-core` (ADR-097 decision 1) and the drain-scoped extension port
(ADR-105); a trait definition is not "bundle behavior" merely because the bundle calls it.

Alternatives rejected:

- **Leave the trait in `kian-superagent`.** It works today only because the kernel links the
  bundle. Any extraction of the bundle (P2) either drags the definition along (and the kernel
  cannot implement it) or leaves a duplicated trait with two incompatible identities.
- **Move the memory plane into the bundle.** Creation-time injection is kernel semantics (an event
  appended before the first admitted input, with the A-section invariants); it is P4 scope, and the
  seam must be stable before it moves.
- **Keep a bundle-side trait and a kernel-side trait plus an adapter.** Two trait identities for one
  hook, an adapter at every call site, and no compile-time guarantee that the implementations stay
  in sync.

## Decision

1. **`SessionBootstrap` moves into `kian-core::seams`.** The trait keeps its exact shape
   (one method, `BoxFuture<'static, Result<(), String>>`, ordering-bearing contract unchanged).
   `kian-superagent::bootstrap` re-exports it, so `kian_superagent::SessionBootstrap` and
   `kian_superagent::bootstrap::SessionBootstrap` remain valid import paths and existing
   implementors (tests, assemblies) need no change.
2. **Kernel call sites name the core trait.** `kian-cli`'s assembly, cron engine and rotation
   planner import `kian_core::seams::SessionBootstrap`; no kernel file names the bundle for this
   seam.
3. **The rule generalizes.** A seam is kernel-owned when the kernel implements it and the bundle
   (or a host) calls it; it is bundle-owned only when the bundle defines both the trait and every
   implementation and the kernel merely passes values through. This split is what makes P2's
   extraction mechanical: the kernel keeps a store-free definition, the bundle keeps the policy.
4. **No wire, event, store or config change.** The trait keeps its object-safe form and its
   no-op-when-absent semantics; every assembly with no bootstrap behaves byte-identically.

## Consequences

- The kernel no longer implements a bundle-owned trait for session creation, so P2 can move the
  bundle's session creators without touching the memory plane.
- Future extractions follow the same test: if the kernel has an `impl` for the trait, the
  definition belongs in `kian-core` (or `kian-abi` when wire types are involved).
- `kian-superagent` keeps a re-export module for the old path; the re-export is compatibility
  only, not a second definition.

## Verification

- `cargo check -p kian-core -p kian-superagent -p kian-cli --all-targets` is green.
- The workspace test suite and `docs_map` stay green; no test asserts the old definition site.
- Unverified: nothing behavioural changes, so no L2/L3 run is required; the seam's behaviour is
  covered by the existing worker-lifecycle and cron bootstrap tests.

## References

- [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md) — the extension contract lives in the
  narrow waist.
- [ADR-105](ADR-105-out-of-tree-loop-drivers.md) — the drain-scoped extension port.
- [MEMORY-MODEL](../MEMORY-MODEL.md) §6 — creation-time injection.
- [DESIGN](../DESIGN.md) §6.2 — seam three roles.
