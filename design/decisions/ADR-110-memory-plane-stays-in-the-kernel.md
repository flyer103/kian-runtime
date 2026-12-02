# ADR-110 — The memory plane stays in the kernel (P4 evaluation)

- **Status**: Accepted (P4 evaluated)
- **Date**: 2026-12-02
- **Extends**: ADR-019 (governed memory), ADR-038 (creation-time injection), ADR-106 (kernel-owned seams)
- **Related**: ADR-097 (extension contract), ADR-107 (assembly plugins), ADR-109 (bundle runtime handle)

## Context

The extension program asks, as phase P4, whether memory and dreaming can move out of the kernel
the way the channel transports, the media tools and the web tools did. The kernel today owns:

- the `memory/note` kind bytes and their fold (`crates/kian-core/src/memory.rs`), including the
  N1–N6 invariants and the verified⇔`verified_by` rule;
- creation-time injection: one synthetic `input/admitted` row carrying the additive `memory`
  marker, emitted after `create_session` and before its RPC returns, and called by every internal
  session creator through the kernel-owned `SessionBootstrap` seam;
- the dream run as an ordinary drain of a memory session: the reserved `{content, dream}` envelope,
  the durable idempotency key `dream:<source>:<from>:<to>`, the head/range guards and the exactly-one
  inbox row, admitted only by the `memory_dream` ops method;
- the frozen index renderer and the injection caps (20 items / 4096 bytes);
- the dream prompt header, the marker bytes and the answer validation that the driver applies.

The only genuinely policy-shaped bytes are the dream prompt *body* and the dream answer *parser*:
both are model-visible, and both are contract-enforcing rather than free policy — a parser change
alters which notes are admitted, and a body change alters a frozen prompt prefix.

## Decision

The memory plane stays in the kernel through P4. P4 is an evaluation, not a migration: the
extension repository consumes the existing public surfaces instead of re-implementing them.

1. **Event semantics stay.** The note kind, its fold, the non-context rule, the injection row's
   marker and the idempotency keys are properties of the event stream, not of a capability. Moving
   them would move event truth out of the kernel, which no seam may do.
2. **The frozen prompt is not split.** The dream prompt header, the marker bytes and the answer
   validation stay kernel-owned; the prompt body and the parser are not extracted, because the
   value of moving roughly a kilobyte of prompt text and one parser is smaller than the cost of a
   model-visible contract that the kernel's gates no longer see.
3. **Injection stays a kernel composition step.** `SessionBootstrap` is a kernel-owned seam
   (ADR-106) precisely because the kernel calls it and internal bundle creators invoke it; an
   out-of-tree injector would need a store read port in `kian-abi` and would re-derive the
   exactly-once and quiet-admit invariants the kernel currently gets by construction.
4. **Read-time views are the only extractable layer, and they are not extracted now.** The search,
   map, list and show projections are rebuildable reads over notes; an extension may consume them
   over the public event stream later, but they are not a reason to change the kernel.

## Rejected alternatives

- **Move the whole plane (kind + fold + injection + driver + wire).** The `memory_dream` ops method
  is part of the frozen API contract, and the typed `memory:` config section refuses unknown keys,
  so removal is a breaking wire and upgrade change on top of moving event truth. Rejected.
- **Move the dream driver only, behind a drain decorator.** The kernel allows exactly one loop
  driver (a host driver and the `superagent:` bundle are refused together), memory currently wraps
  whichever driver is assembled, and the kernel's plain driver is never exposed as an extension
  driver. A decorator seam plus an agent-loop authority surface would add several hundred lines of
  new contract for a policy split of low value. Rejected.
- **Move the prompt body and parser alone.** Feasible with a kernel-owned `DreamPolicy` trait plus
  a host contribution, roughly a thousand lines of kernel churn and a new extension crate. It
  leaves the contract normative in the kernel while moving only its bytes, and it splits a frozen
  model-visible prefix across two repositories. Rejected for P4; it remains the only defensible
  shape if a future requirement forces a split.

## Consequences

- No code, wire, event, store, config or metrics change: the kernel binary and the extension host
  behave exactly as before this decision.
- The extension repository's P4 row is marked evaluated. Consumers that want memory behaviour use
  the kernel surfaces: the `memory:` section, the `memory_dream` ops method, the `kian memory`
  verbs and the `memory` metrics fragment.
- Any future extraction must land a new ADR that supersedes this one and names the seam it adds.

## Verification

Evaluation only: the decision was checked against the sources named above (note fold, injection
path, dream admission, prompt bytes, ops and config), and the documentation gates stay green. No
new test asserts behaviour because no behaviour changed.

## References

- `design/MEMORY-MODEL.md` — the normative memory contract.
- `design/EVENT-MODEL.md` — the `memory/note` kind and the non-context rule.
- `design/API-CONTRACT.md` — the `memory_dream` ops method.
- Neighbouring decisions: ADR-019, ADR-038, ADR-106.