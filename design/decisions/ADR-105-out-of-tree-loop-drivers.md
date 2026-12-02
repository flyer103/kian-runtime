# ADR-105: Out-of-tree loop drivers over a drain-scoped port

Status: Accepted (P2 prerequisite)
Date: 2026-12-02
Extends: [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md) (the ``kian-abi`` facade),
[ADR-098](ADR-098-extension-host-composition-root.md) (the extension host).
Supersedes: nothing.

## Context

The durable half of a drain is the engine's: it claims a session under a fencing epoch, hands the
driver a `DrainCtx`, supervises the outcome and writes the single session end. The control flow
inside the drain is a driver — today the built-in ReAct loop, the super-agent three-way router, or
the memory assembly. The `LoopDriver` seam (`kian-core::seams`) leaves its context abstract: its
only implementors name `Ctx = kian_orchestrator::DrainCtx`.

P2 moves the multi-agent bundle out of the kernel. Its assembly constructs the bundle's drivers, so
an out-of-tree host must be able to *implement* a loop driver. It cannot: `DrainCtx` lives in
`kian-orchestrator`, and naming it would make an extension depend on the orchestrator and (through
it) the store — the exact inversion the dependency rule forbids. [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md)
recorded this as a known limit (decision 5: `LoopDriver` is not an extension point while its context
is `DrainCtx`).

The alternatives were rejected:

- **Move `DrainCtx` into the narrow waist.** It would drag the append path, retry machinery and
  store-shaped errors into `kian-core`, and the engine would still need the concrete type to keep
  its CAS and end-write discipline.
- **Let the host depend on `kian-orchestrator`.** That inverts the dependency rule and does not help
  when the engine's context moves; an extension would track internal layout across minor releases.
- **Make `LoopDriver` object-safe by erasing `Ctx`.** The type is already object-safe; the problem is
  that the concrete context is the orchestrator's, so erasing it loses the append semantics the
  driver needs.

## Decision

1. **A drain-scoped, object-safe port in the narrow waist.** `kian-core::seams` gains
   `DrainAccess`, `DrainAccessError` and `ExtensionLoopDriver`. The port exposes what the control
   flow actually uses, and nothing more: `session`, `epoch`, `in_turn`, `interrupt_requested`,
   `events`, fenced `append`, `begin_turn` / `end_turn`, `take_eligible_inputs`,
   `has_eligible_inputs` and `artifact_bytes`. It exposes no store, no engine handle, no budget
   mutation and no end write.

2. **The orchestrator adapts, it does not delegate the durable half.** `kian-orchestrator::ExtensionLoop`
   wraps an `Arc<dyn ExtensionLoopDriver>` behind `LoopDriver<Ctx = DrainCtx>`; its `CtxDrainAccess`
   delegates every call to the real `DrainCtx`, so the append still carries the claim's epoch and the
   engine's `expectedSeq` CAS still rejects stale writes. The error mapping keeps the distinction
   honest: `StoreError::StaleEpoch` and `SeqMismatch` surface as `DrainAccessError::Fenced`, and
   every other engine error as `Stream`; a port refusal never claims a write that was fenced.

3. **The host contributes the driver at assembly.** `ExtensionHost::loop_driver` returns
   `Option<Arc<dyn ExtensionLoopDriver>>` and defaults to `None`; `ServeLoopDriver` gains an
   `External` variant that delegates to the adapted driver. `KernelHost` contributes nothing, so the
   kernel binary's assembled driver selection is unchanged.

4. **Exactly one driver per session, fail-closed.** A contribution and the `superagent:` bundle are
   mutually exclusive: the bundle's assembly registers its own plugin and drivers, so the pair
   refuses startup instead of silently preferring one. A `memory:` section may still wrap the
   external driver — the memory router only adds the dream side for dream-marked streams.

5. **No event, wire, store or metrics change.** The port is a library seam: the driver appends
   through the same fenced path, the same event kinds and the same envelope; it cannot introduce a
   kind or a wire method. The end write, the end reason and the recovery outcome stay the engine's.

6. **The extension side is proven on the facade.** The out-of-tree `kian-ext-loop` crate implements
   the port with `kian-abi` and `futures` only and drives a fake drain in its tests; the kernel's L2
   suite proves the same driver shape through a real engine — one host driver, one executed drain,
   the kernel's own end write, and the refusal when the bundle is declared.

## Consequences

- P2's bundle extraction has its missing handle: an out-of-tree host can construct and contribute
  the bundle's drivers, while the engine keeps claim, fencing, the atomic end and recovery.
- The port is deliberately narrow: a driver that needs tool execution holds the provider handles its
  own assembly gave it (the host is the composition root), so tool invocation does not become a
  kernel seam.
- The budget gate is readable but not mutable through the port: the outcome `AwaitingBudget`
  carries the projection the driver evaluated, which is the same rule the in-tree loops follow.

## Rejected

- **A process boundary for drivers.** The engine's fencing and the single end write are in-process
  invariants; a wire-level driver would need a second protocol and would put the durable half behind
  a call that can fail without a durable trace.
- **A general plugin ABI / dynamic library.** ADR-098 already rejected it for capabilities; the host
  binary remains the composition root, so an extension is a crate linked into a host, not a
  runtime-loaded artifact.

## Verification

- `kian-abi::tests::extension_surface` pins the new traits as object-safe and proves an
  out-of-tree type implements `ExtensionLoopDriver` with only the facade.
- `kian-orchestrator::extension_driver` unit tests pin the error mapping (fenced, boundary, append-budget,
  terminal, other) and the port delegation.
- `kian-cli::tests::extension_host` L2: a host driver executes one drain, the mock provider sees no
  request (the in-tree loop did not run), the stream carries the driver's `turn/start` / `turn/end`
  and the engine's `session/ended`; a contribution plus `superagent:` refuses assembly.
- `kian-ext-loop` (separate workspace) unit tests drive a fake `DrainAccess` and assert the driver
  reads the admitted input and settles.

Unverified: no production out-of-tree driver exists yet (P2 slice B); the `memory:` wrap of an
`External` driver has no dedicated L2 test (only the assembly path is compile-checked), and no
live/postgres scenario applies because the port touches no store directly.
