# ADR-112: The host owns the bundle assembly

Status: Accepted (P2, slice B)
Date: 2026-12-02

## Context

ADR-098 made the extension host the composition root for values that must exist before the tool
slot is built, and ADR-107 let it register assembly plugins before activation. The super-agent
bundle still assembles inside the kernel binary, though: `kian-cli`'s `server.rs` registers
`SuperAgentPlugin`, resolves `SuperAgentServices`/`JobOnlyServices`, lowers the cron schedule
vector and the job catalog, assembles the harness mounts and starts the bundle's background
services. Moving the bundle out of the kernel therefore needs more than a plugin handle: the
bundle's assembly *outputs* are values the kernel's `Server` keeps (the drain driver, the inbox,
the webhook contract, the cron schedules, the job catalog, the resident rotation, the child
inactivity plan, the runtime handle).

Two properties of the current assembly decide the seam's shape:

1. **It straddles activation.** The bundle plugin must be registered before
   `plugins.activate`, and its services are only resolvable after. The engine exists only after
   activation, and the inbox installs and the background services need that engine.
2. **It reads the store before the engine exists.** The boot-time re-arm walk and the rotation
   read the event stream (`kian_superagent::rearm::resolve_re_arm` over
   `crate::rotation::resident_stream`) while the bundle is still assembling.

## Decision

The extension host assembles the bundle, in two phases, behind one object-safe handle.

- **Phase one.** `ExtensionHost::assemble` receives a borrowed `BundleSeamInput` (the validated
  config, the opened store, the artifact store, the media edge, the hook bus, the startup-order
  recorder, the claimed host channels, the redactor, the open plugin set, the typed service
  registry, and a kernel-lent `RotationStreamFn`) and returns
  `Option<Box<dyn BundleAssembly>>`. It registers the bundle's plugins into the lent set and
  keeps whatever it must own: the handle is `'static`.
- **Phase two.** After the engine exists the kernel asks the handle for the drain driver
  (`driver`), installs its inbox (`install_inbox`), copies its `Server` fields
  (`server_fields`, including the defaults for an absent bundle), keeps its resident rotation
  (`resident_rotation`) and calls `start` with a borrowed `BundleStartInput` to launch the
  background services; `start` returns the `BundleRuntime` the kernel erases into `Server`.
- **The kernel keeps every durable semantic.** The engine, the fencing, the single end write, the
  recovery loop, the tickers that consume the fields, channel admission/dedupe/receipts/routing and
  the read planes stay in the kernel. The bundle owns policy assembly only: plugin registration,
  the loop/harness construction, cron schedule lowering, the job catalog, the GitHub webhook
  contract, capture and the background services.
- **`RotationStreamFn` is lent, not reimplemented.** The kernel keeps the store read private and
  passes it as a closure, so a bundle never needs `kian-store`'s inbox internals and
  `kian-superagent` keeps its no-`kian-store` rule.
- **Fail-closed.** A config that declares the `superagent:` bundle, served by a host whose
  `assemble` returns `None`, is refused with `ServeError::Assembly` instead of serving a
  runtime whose bundle silently vanished. `ServeError` gains no variant (ADR-098: it is the
  de-facto host contract and not `#[non_exhaustive]`).
- **No wire, event, store or config change.** The seam is in-process: `BundleSeamInput`,
  `BundleServerFields` and `BundleStartInput` are Rust handles, not a contract on the wire.

## Rejected alternatives

- **One-phase assembly returning every value.** Impossible: the driver's services are resolvable
  only after `plugins.activate`, and the inbox install and `start_services` need the engine,
  which exists after activation.
- **Let the bundle read the store directly.** That would put `kian-store` into
  `kian-superagent`'s dependency graph, which DESIGN §7 forbids (the bundle must not embed a
  storage path), and would let policy code bypass the kernel's re-arm semantics.
- **Move the bundle's executors (job conductor, cron dispatcher) into the host as well.** Those
  are in-kernel drains and tickers whose authority is the engine; P3 owns their evaluation. This
  ADR moves assembly only.
- **A new `ServeError` variant for a missing bundle.** Breaks the host contract for no gain; the
  existing `Assembly` string carries the diagnostic.

## Consequences

- `kian-cli` becomes an assembly library that names no bundle type: the bundle arm of
  `server.rs` is replaced by `host.assemble(...)` plus the four phase-two calls, and the
  environment-credential and harness-mount helpers move with the bundle.
- The in-tree binary serves the bundle through a `BundleHost` that delegates to the bundle crate;
  an out-of-tree host does the same through `kian-bundle`.
- A host that supplies no bundle is refused at startup for a `superagent:` config, which is the
  intended kernel-only posture.
- The bundle crate depends on `kian-cli` (the assembly library), not the other way around; the
  dependency edge stays acyclic.

## Verification

- Seam types are added without call-site change first (this ADR's landing commit): `cargo
  check`/`clippy -D warnings` are green and a unit test proves the handle is object-safe and its
  server-field default is empty.
- The bundle extraction that fills the seam verifies observable identity: `kian --version`,
  `Server::startup_order()`, plugin registration order/count, persisted event bytes, provider
  request bytes, and the super-agent/worker/harness end-to-end suites.
- Unverified at decision time: literal byte-identity of the produced binaries (impossible across
  the extraction; the acceptance is observable behavior), and the exact private-field surface of
  `SuperAgentPlugin` (a compile error surfaces any non-public field when the arm moves).
