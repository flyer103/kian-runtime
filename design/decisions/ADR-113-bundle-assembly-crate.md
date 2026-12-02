# ADR-113: The reference bundle assembly lives in its own crate

Status: Accepted (P2, slice B)
Date: 2026-12-02

## Context

ADR-112 moved the super-agent bundle assembly behind `ExtensionHost::assemble`, but the assembly
body still lived inline in `kian-cli`'s `server.rs` and ran for every host. The in-tree `kian` binary
must keep serving the bundle while an out-of-tree host gains the same capability, so the assembly
needs a home that is neither the kernel library nor the bin target:

- it cannot stay in `kian-cli` and also become a dependency of the binary that already depends on
  `kian-cli` (a package cycle: the bundle crate must use `ServeConfig`, `SuperAgentPlugin`,
  `SuperAgentServices`, `start_services`, `RotationStreamFn`, `JobCatalog`, `WebhookLimits` and the
  other assembly types owned by `kian-cli`);
- it cannot move into `kian-superagent`: DESIGN §7 forbids that crate from depending on `kian-store`,
  and the assembly needs the store, the artifact store, the plugin set and the assembly config;
- the bin target (`kian-bin`, ADR-111) must stay a thin composition root that links the assembly
  library and writes nothing itself.

## Decision

A new in-tree crate, `kian-bundle`, owns the reference assembly.

- **Shape.** `kian-bundle` depends on `kian-cli` (the assembly library) and exposes one composition
  root: `BundleHost` implementing `ExtensionHost`, whose `name` is `superagent-bundle` and whose
  `assemble` delegates to the crate's free `assemble` function. The dependency edge stays acyclic:
  `kian-bin` -> `kian-cli` + `kian-bundle`, `kian-bundle` -> `kian-cli`.
- **Contents.** The assembly body (router/worker agents, channel adapters for the in-tree types,
  harness mounts, capture hand-off, the boot rotation, the plugin registration and the cron/job
  catalog lowering) moves out of `server.rs`, together with its two private helpers
  (`env_credential` and `assemble_harness_mounts`). The phase-two methods resolve the bundle's
  services from the activated registry, exactly as the inline arm did.
- **One-release fallback.** The kernel keeps the inline arm as a fallback so an out-of-tree host
  that has not adopted `assemble` keeps booting; the fallback is deprecated from the start and its
  deletion is the next slice (the kernel then refuses a `superagent:` config that no host
  assembles). Both paths run the same assembly semantics; the fallback exists for boot continuity,
  not for behavior.
- **No wire, event, store or config change.** The extraction is an in-process composition change.
  `ServeError` gains no variant (ADR-098's host contract), and the refusal string for a missing
  bundle is the existing `ServeError::Assembly`.

## Rejected alternatives

- **Keep the arm in `kian-cli` behind a feature or a private module.** A bin target cannot gain a
  crate it does not declare as a package dependency, and a feature cannot express "this side owns
  that side".
- **Move the assembly into `kian-superagent`.** It would drag `kian-store` and the assembly config
  into a crate DESIGN §7 keeps storage-free and policy-only.
- **Make `ServeConfig` config-independent so the bundle needs no assembly crate.** That relocates a
  large part of `kian-cli` into kernel crates for no semantic gain.
- **Delete the fallback in the same change.** The out-of-tree host can only add `kian-bundle` after
  this crate exists; dropping the kernel arm immediately would break every `superagent:` config
  served by a host that has not upgraded.

## Consequences

- `kian-cli` becomes a pure assembly library: it builds the server and names no bundle type or
  bundle assembly value. The in-tree composition root is `kian-bin` plus `kian-bundle`.
- The crate map grows by one (`kian-bundle`, in-tree, `publish = false`-free but a product crate):
  three composition postures exist - kernel only (no `superagent:`), in-tree bundle
  (`BundleHost`), out-of-tree host (its own `assemble`).
- An out-of-tree host serves the bundle by depending on `kian-bundle` and delegating `assemble`; the
  host keeps ownership of its own contributions and remains free to implement the seam itself.
- The transition window is explicit: kernel fallback present (this change) then deleted (next
  change). The deletion is a behavior change for a host that serves `superagent:` and supplies no
  assembly - it will refuse at startup with a named error instead of silently assembling in-kernel.

## Verification

- Workspace `cargo check`, `cargo fmt --check` and `cargo clippy -D warnings` are green, and the
  full serialized test suite passes.
- The in-tree binary serves every bundle e2e suite through `BundleHost` (the moved
  `CARGO_BIN_EXE_kian` suites), while the in-process suites keep exercising the kernel fallback, so
  both paths are covered before the fallback is deleted.
- The crate is mapped in DESIGN §7 and docs/overview §4, which `docs_map` asserts.
- Unverified: literal byte-identity of the two paths' binaries (impossible across a package split;
  acceptance is observable behavior), and out-of-tree adoption of `assemble` (it lands in the
  extension workspace's own release).
