# ADR-118 — Read-model, cost and off-peak stay in the kernel (P1 closure)

- **Status**: Accepted (P1 closure)
- **Date**: 2026-12-02
- **Extends**: ADR-097 (extension contract), ADR-098 (extension host composition root), ADR-106 (kernel-owned seams)
- **Related**: ADR-104 (media tools out of tree), ADR-115 (cron policy in the bundle), ADR-117 (job policy in the bundle)

## Context

The extension program listed read-model, economics and off-peak among the P1 candidates to move out
of the kernel. The channel transports, the media tools and the web tools have moved
(ADR-099–ADR-104), and the cron, job and self-evolution policy now lives in the reference bundle
behind kernel-owned seams (ADR-115–ADR-117). These three did not move, and this record states why.

The kernel today owns:

- **Read model** (`design/READ-MODEL.md`, `crates/kian-store`): versions plus unchanged/delta reads,
  resumable streams, verified snapshots (state and model context), materialized views over the event
  stream, bounded-staleness reads, and the opt-in export-only archive. Every shape is a projection
  rebuilt from the append-only stream; the serving form is a contract, not a capability.
- **Cost** (`crates/kian-cli/src/{cost,pricing}.rs`): the integer micro-currency projection over
  `step/request` usage and the deployment price book. It renders `kian cost` *and* the `cost` field
  of the frozen job-status view (`JobStatusRead.cost`), and its fold feeds the exported operator
  surfaces.
- **Off-peak** (`crates/kian-cli/src/defer.rs`, `kian-orchestrator` consumption): `submit`/`queue`
  with `defer: "off_peak"` and a cron resident schedule with `defer: off_peak` resolve to an
  `eligible_at` decision taken in the same admission transaction that writes the inbox row; the
  orchestrator only consumes the resulting eligibility.

## Decision

All three stay in the kernel through P1. Their policy surface is either the serving form itself or a
step that must share the admission transaction with the durable row it governs.

1. **The read model is the serving form of the event stream.** Verified snapshots, delta reads and
   bounds on staleness are guarantees about what the kernel serves, not policy an extension can own:
   an out-of-tree projection would be a second, eventually consistent copy of truth with its own
   contract. The existing extension seam is the export surface — `kian session export`, SSE and the
   fan-in stream — and an extension may build its own projections from those without a kernel change.
2. **Cost is a frozen read plane, so it cannot cross the bundle edge.** The job-status wire is served
   with no bundle assembled (`API-CONTRACT` §5.5; the `/metrics` `jobs` key is present even then),
   and the status view carries the cost projection. Moving the projection into a bundle crate would
   either give the kernel an edge to the bundle (forbidden, ADR-109) or degrade an always-available
   contract. The price book is deployment configuration over the event stream, not event state.
3. **Off-peak is an inbox eligibility decision, not a scheduler.** It decides when an already-admitted
   input becomes eligible, and it must commit in the same transaction as the inbox row and its wake
   intent ("admit before wake"); an extension can already choose its own timing from outside by
   choosing `defer` and when to submit. Extracting the gate would duplicate admission semantics while
   leaving the row and eligibility column in the kernel.

## Rejected alternatives

- **Move the read model behind a kernel-owned `ReadModelPolicy` facet.** The store-backed projections
  (snapshots, views, archive) need the event store and the serving-form guarantees; a facet would add
  a cross-crate contract for bytes the kernel must produce anyway, and splitting serving from truth
  invites drift between the two.
- **Move only the `kian cost` renderer.** It would split the frozen status render from the projection
  it consumes and buy roughly a few hundred lines for a new kernel→bundle or bundle→kernel edge; the
  job-status read plane still needs the projection in the kernel.
- **Move the off-peak decision to a host timer.** The host would have to re-derive eligibility and
  wake ordering the inbox admission transaction already guarantees, and a crash between the two
  writes would break NoLostWork.

## Consequences

- No code, event, wire, store, metric or config shape changes; P1 closes with the out-of-tree
  channels/media/web and the bundle-owned cron/job/self-evolution policy, plus these three recorded as
  kernel semantics.
- An extension that wants its own analytics or archival view consumes the export/SSE surface and owns
  the eventual consistency; it does not fork the serving form.
- If a future deployment needs a different price source, that is a config change (`pricing:`), not a
  reason to move the projection.

## Verification

- L1: the existing `read_path_e2e`, `cost_projection`, `job_status`/`api_job_status`, `defer` and
  `cron` suites stay green through the P1–P3 series (full workspace suite: 199 suites, 0 failures).
- L2/L3: no runtime behavior change, so no new live run is required for this record.
- Unverified: none — this record moves no code.
