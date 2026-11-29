# ADR-087 — An operator may assume no effect once and resume a held job step

- Status: accepted (2026-11-29, operator gate approved)
- Related: [ADR-052](ADR-052-job-model.md) (job model),
  [ADR-085](ADR-085-the-publish-tool.md) (unresolved write intent),
  [ADR-089](ADR-089-channel-delivery-idempotency.md) (keyed external delivery)

## Context

The job model correctly refuses to retry a non-idempotent write after a tool call may have reached
an external system. It currently converts that uncertainty into a failed run verdict immediately.
That is safe but unnecessarily terminal: an operator can inspect the external system and assert
that the earlier attempt did not land. The runtime cannot prove that assertion, but it can record
who made it, why, and which prior evidence it applies to before authorizing one continuation.

A terminal run verdict is immutable and the run index treats it as settled. If the first uncertainty
already commits `failed effect_unknown`, a later command cannot safely turn that history into a
successful retry without rewriting authority. The resumable state therefore has to exist before the
run verdict. The event stream must still remain the sole authority, duplicate operator actions must
converge, and an old terminal v1 run must not silently acquire new semantics.

## Decision

1. **A needs-operator effect enters an unsettled hold.** When the effect gate cannot prove whether
   a write landed, the conductor commits the step verdict with outcome `needs_operator` and a failed
   `effect_gate` check. It does not commit a run verdict. The run drain ends `failed`, which is a
   resumable session end, and the run reads as operator status `interrupted`; the step attempt
   remains the direct evidence that it needs an operator. No alert is raised at this point because
   there is no run verdict.

2. **Resume is an additive control action on the existing control carrier.** The trusted operator
   path admits the reserved inbox row
   `{"kian":{"type":"control","action":"effect-assumption", ...}}`. The drain consumes it into the
   existing non-context `control/confirm` event kind with the additive payload value
   `"action":"effect-assumption"`. No event kind is added. An `effect-assumption` payload has
   exactly `run` (the run session id), `step`, `prior_attempt`, `assumed:"no_effect"`, `reason`,
   `requested_at_ms`, and `requested_by` only when an operator id is supplied; confirmation-only
   payloads keep their existing exact shape.

3. **Eligibility is recomputed from committed facts before acceptance.** The run must have a valid
   frozen marker, no run verdict, a latest step verdict for `step` with outcome `needs_operator`,
   a failed `effect_gate` check naming unknown external effect, no later attempt for that step, no
   consumed cancel, and an unexpired run deadline. The named step must declare `effect: write` and
   must not be marked idempotent. An unresolved publish or delivery intent qualifies only while it
   has no committed negative result proving that no external effect started. `awaiting_input`,
   `awaiting_budget`, schema failure, ordinary tool failure and already-settled runs do not
   qualify.

4. **Only a trusted operator may assert the assumption.** The operator CLI is the accepting
   surface: `kian job resume <run-id> --step <id> --assume-no-effect --reason <text>
   [--requested-by <id>]`. The command first reads the run and its current epoch, then admits the
   control row. A Router session, job step, model tool call, unauthenticated public RPC, webhook,
   alert or channel message may not submit the action. The assertion is audit data, not proof; the
   operator remains responsible if the effect did land.

5. **The action authorizes exactly one new attempt.** Acceptance increments the attempt from
   `prior_attempt` to `prior_attempt + 1` and dispatches that attempt once. The continuation attempt
   is an explicit exception to the automatic retry predicate, not a refund of `retries`, not a
   change to the frozen plan, and not a second resume lane. The continuation does not receive a
   second operator attempt after it starts. Its timeout is the frozen `timeout_ms`; if it expires
   or the original run deadline passes, the final attempt fails honestly.

6. **The control action is idempotent by unresolved attempt.** Its inbox key is
   `effect-assumption:<run-session>:<step>:<prior-attempt>`. Replaying the same command deduplicates
   to the same row. Once an accepted assumption record or a later attempt exists, another request
   for the same `(step, prior_attempt)` is refused as `already_resumed`; it does not append a second
   attempt. A different assumption for the same unresolved attempt is also refused because the first
   durable decision wins.

7. **The run verdict waits for the final attempt.** The conductor folds a successful, unverified,
   failed, interrupted or timed-out continuation through the normal run-outcome rules and then
   commits the one run verdict. Before that verdict, status continues to expose the prior
   `needs_operator` attempt and the continuation attempt in stream order. If the continuation again
   settles `needs_operator`, it is final: the conductor commits run verdict `failed` with reason
   `effect_unknown`, failed step and the complete attempt history. A hold that is cancelled settles
   `cancelled`, never failed effect-unknown. Cancellation is the only terminal action that may close
   the run before the continuation attempt settles. A run deadline that passes while the run is in
   an operator hold does not create an automatic terminal verdict: the run remains interrupted and
   the hold stays readable until an accepted resume or an explicit cancel closes it.

8. **The ledger is append-only and never rewritten.** The original step verdict, the assumption
   action and the continuation verdict all remain committed facts. The first accepted
   `effect-assumption` for an unresolved attempt is final; a stale-epoch drain, repeated drive or
   concurrent operator cannot create a split-brain attempt because every append uses the existing
   epoch fence and expected-sequence CAS.

9. **Crash windows resolve without a second authorization.**
   - Crash after control-row admission and before consumption: the row survives; takeover consumes
     it under the current epoch.
   - Crash after the assumption event and before the dispatch record: the accepted event is the
     authorization; re-drive creates the same derived attempt and dispatch identity.
   - Crash after the dispatch record and before child admission: the existing dispatch-window repair
     admits the same child; it does not resume again.
   - Crash while the continuation child is observable: takeover observes that same attempt.
   - Crash after the continuation step verdict and before the run verdict: the final step verdict
     decides the one run verdict.
   - Crash after the run verdict and before the end: the existing verdict-first end repair applies.

10. **Concurrent control follows first committed event.** Cancel, resume and the final verdict use
    normal stream order. A consumed cancel before acceptance wins and refuses the resume. If an
    assumption is accepted first, a later cancel interrupts the outstanding continuation and closes
    the run cancelled. Once a run verdict is committed, cancel and resume are no-ops or refusals;
    neither rewrites the verdict.

11. **Legacy terminal runs are not migrated.** A run that already has a committed v1 run verdict,
    including a verdict `failed` with reason `effect_unknown`, is settled forever. Resume refuses
    it with `already_settled`. Reopening old terminal runs is a separate data-migration decision,
    outside this ADR.

## Consequences

- An operator can repair an uncertain write without asking the runtime to pretend the first effect
  was certain.
- Failure alerts are delayed until the continuation or an explicit final failure creates a run
  verdict; the hold itself is visible as an interrupted run and a needs-operator step.
- The extra attempt is bounded and auditable; it cannot become an unbounded retry loop.
- A wrong `no_effect` assertion can still duplicate an external effect. Runtime safety depends on
  operator inspection and, where available, an adapter's logical idempotency key.

## Rejected alternatives

- **Add a `control/effect-assumption` event kind.** The reserved row and the non-context control
  family already carry durable control decisions; a new kind adds catalog and replay surface
  without a new fact.
- **Commit `failed effect_unknown` immediately and mutate it later.** A run verdict is final;
  rewriting it would violate append-only authority.
- **Treat the assumption as an automatic retry.** An automatic retry cannot make the operator's
  assertion auditable or bounded to one attempt.
- **Let the Router or the agent decide the assumption.** The model cannot inspect the external
  effect with the authority of the operator and may be the source of the mistake.
- **Allow multiple resume commands until one succeeds.** That creates a retry loop outside the plan
  budget and makes duplicate effects likely.

## Limits and unverified items

- `no_effect` is an operator assertion. The runtime does not prove it and must not present the
  continuation as safe for arbitrary external systems.
- Keyed channel delivery can make a wrong assumption harmless only when the adapter implements
  ADR-089's capability. Other writes retain the duplicate risk.
- The CLI `kian job resume`, the carrier row consumed into `control/confirm`, the conductor's
  hold/one-continuation rule, duplicate/divergent refusal and the interrupted status rendering are
  implemented and covered at L1/L2. Multi-replica concurrent-resume races, process force-kill at
  every listed window and a PostgreSQL-backed store remain unverified.
