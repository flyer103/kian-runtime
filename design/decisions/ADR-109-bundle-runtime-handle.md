# ADR-109: The kernel holds a bundle runtime handle, not a bundle type

**Status:** Accepted (P2 prerequisite)
**Date:** 2026-12-02

Extends [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md),
[ADR-105](ADR-105-out-of-tree-loop-drivers.md), [ADR-108](ADR-108-object-safe-engine-driver.md).

## Context

`Server` named `kian_superagent::SuperAgentRuntime` directly and served three
read surfaces from it: the `/metrics` bundle fragment, the `mock_channel_send`
ops method, and the GitHub webhook hand-off. That made the kernel assembly
*declare* a bundle type, so an out-of-tree host could never hand the kernel a
runtime it had assembled itself, and moving the bundle out of the kernel
started from a type-level dependency instead of a seam.

## Decision

1. `crates/kian-cli/src/bundle.rs` defines `BundleRuntime`, the kernel's only
   surface for an assembled bundle: `metrics_fragment` (a pure projection of
   committed streams), `mock_channels` / `inject_mock` (the ops plane renders
   the receipt itself), `ingest_github` (the webhook hand-off), and `as_any`
   for a caller that owns the concrete type.
2. `Server` stores `bundle: Option<Arc<dyn BundleRuntime>>` and exposes
   `bundle_runtime()`. Assembly erases the concrete runtime exactly once, at
   construction. The kernel names no bundle type.
3. The trait method is named `metrics_fragment`, not `metrics_report`: the
   inherent `SuperAgentRuntime::metrics_report` keeps the projection body, and
   the trait forwards to it, so there is exactly one implementation and no
   name-resolution ambiguity.
4. `as_any` is the only escape hatch. The e2e tests that capture mock-channel
   deliveries and reach the recall port downcast; no production kernel path
   downcasts.
5. No wire, event, store or config change: the `/metrics` JSON, the ops
   receipts and the webhook status matrix are byte-identical.

## Rejected alternatives

- Keep the concrete field and add a host hook that returns the same concrete
  type: it would re-introduce the bundle type in the kernel assembly and make
  the later move impossible without another rewrite.
- Put `BundleRuntime` in `kian-core`: it references `kian_store::EventStore`
  and serves kernel HTTP surfaces, so it is composition, not a contract seam.

## Consequences

The kernel assembly and `Server` no longer depend on a bundle type. A host can
hand back any `Arc<dyn BundleRuntime>` once the assembly seam lands. The
kernel keeps exactly the three read surfaces the merged HTTP router must
serve; everything else is the bundle's own business.

## Verification

`cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets --
-D warnings`, `cargo test --workspace -- --test-threads=1` (the e2e suites
that capture mock deliveries and the recall port pass through the downcast)
and `cargo test -p kian-cli --test docs_map`.

Unverified: the host-owned assembly that constructs the runtime out of
process; that is the next P2 slice.

## References

- [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md) — the narrow waist
- [ADR-105](ADR-105-out-of-tree-loop-drivers.md) — the host-owned loop driver
- [ADR-108](ADR-108-object-safe-engine-driver.md) — the erased engine driver