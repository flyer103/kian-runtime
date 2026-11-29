# ADR-091 — Enforced step timeouts and job-child cancellation

- Status: accepted (2026-11-29, operator gate approved)
- Related: [JOB-MODEL](../JOB-MODEL.md), [WORKER-MODEL](../WORKER-MODEL.md),
  [EVENT-MODEL](../EVENT-MODEL.md), [ADR-014](ADR-014-durable-interrupt-intent.md),
  [ADR-035](ADR-035-worker-release-and-idle-reclaim.md),
  [ADR-052](ADR-052-job-model.md) (supersedes decision D10)

## Context

The job model currently observes step timeouts but does not terminate the timed-out child. The
conductor commits its verdict and abandons the child; the child may continue holding its worker
binding, and a later retry can be blocked behind that binding. Run cancellation has the same gap:
the conductor settles the run but has no path that asks the child to stop.

That gap cannot be closed by letting the control plane append to a child stream. The layered iron
rule permits the control plane to write inbox rows and read committed facts; only the child's own
drain may append to the child's stream. It also cannot be closed by treating every interrupt as a
job cancellation: an ordinary operator interrupt is a resumable `interrupted` end, while a job
child that has been cut off by its parent must never be resumed by the job conductor.

The parent conductor is the only component with the frozen plan, the attempt identity, and the
effect declaration needed to decide what happened at a timeout. The child may stop itself or fail;
it cannot decide that the parent's attempt was cut off. This ADR supersedes decision D10 in
[ADR-052](ADR-052-job-model.md).

## Decision

1. **The parent conductor is the only authority that cuts off an attempt.** For an agent attempt,
   only the conductor commits the attempt's first step verdict for `timed_out`, `interrupted`, or
   `needs_operator` at a timeout, deadline, or run cancellation. A worker command timeout, provider
   timeout, child terminal end, lease expiry, or cancellation acknowledgement is evidence the
   conductor reads; none of them may settle the attempt independently. An already committed step
   verdict remains final under the first-final rule.

2. **A timeout is classified from the attempt's committed effect facts.** At
   `dispatch_ts + timeout_ms`, capped by the run deadline, the conductor reads the child stream and
   commits the attempt verdict:

   - an attempt whose child already has a terminal fact is settled from that fact, not from the
     timeout;
   - a read step with no terminal fact is `timed_out`;
   - a write step with no committed `tool/call`, receipt, or other observable external-effect fact
     is `timed_out`;
   - a write step with any committed `tool/call`, even without a `tool/result`, is
     `needs_operator`;
   - a write step with a committed receipt or other observable external-effect fact is
     `needs_operator`;
   - a write step whose child stream cannot be read at the cutoff is `needs_operator`, because the
     conductor cannot prove that no effect began.

   A `needs_operator` cutoff is never retried and never relabelled `failed`. The step verdict carries
   the `timeout` check and the `effect_gate` ledger entry that names the evidence.

3. **The cutoff order is attempt verdict, child-cancel intent, then dependent settlement.** For a
   timeout or deadline, the conductor commits the attempt verdict before requesting child
   cancellation. It then durably admits the terminal child-cancel intent and may proceed to retry
   eligibility or run settlement only after the intent write returns `accepted`, `deduplicated`, or
   proves the target is already terminal. A write failure or ambiguous admission result makes the
   parent park and retry the same idempotent intent; it never skips the intent and never invents
   `failed`.

   For run cancellation the order is:

   committed attempt verdict -> durable child-cancel intent -> run settlement.

   "Run settlement" is exactly one cancelled run verdict followed by the engine's one atomic
   `session/ended{cancelled}` for the run. No run verdict may be committed while an outstanding
   child still lacks either a durable cancel intent or a proven terminal state.

4. **A job-child cancellation is an additive terminal form of the existing interrupt intent.** The
   control row and the consumed `control/interrupt` payload use:

   ~~~json
   {
     "action": "interrupt",
     "reason": <str|null>,
     "requested_by": <str|null>,
     "requested_at_ms": <u64>,
     "target_epoch": <u64|null>,
     "terminal": true,
     "cause": "job_child_cancel"
   }
   ~~~

   `terminal` is additive and absent means `false`; `cause` is required when `terminal` is true and
   is the closed value `job_child_cancel` in this phase. A terminal intent without the known cause,
   or a cause without `terminal: true`, is malformed and is refused before admission. The outer
   reserved envelope remains `{"kian": {"type": "control", ...}}`. No new event kind is introduced.

   Job-child cancellation has the idempotency key
   `kian:job:child-cancel:<run>:<step>:<attempt>:<target_epoch>`, distinct from an operator
   interrupt key. A generic interrupt and a job-child cancellation therefore cannot deduplicate
   each other.

5. **The parent writes only the child inbox.** A bundle-owned child-cancel port admits the durable
   row to the child session and may fire the advisory wake after admission. It never appends
   `control/interrupt`, `session/ended`, or any other event to the child stream. The child's own
   drain consumes the row, appends its audit event, and applies the terminal stop.

   A terminal child-cancel intent is consumable when the child is running, recoverable, or sitting
   at a resumable end (`interrupted`, `failed`, `awaiting_input`, or `awaiting_budget`). On
   consumption it dominates ordinary resume work: the child performs no further model or tool work
   and ends `session/ended{cancelled}`. This is a terminal close, not `interrupted`. A child that
   already has a terminal end is satisfied without a new row. A dispatch reservation with no child
   session has no live execution to cancel and is satisfied without a child write.

6. **Child cancellation is terminal in the worker liveness projection.** A child whose last end is
   `session/ended{cancelled}` is `Released` once it has an accepted input. A
   `thread/completed{interrupted}` followed by the cancellation end is also `Released` because the
   last terminal fact wins. A reservation with no accepted input remains `NeverStarted` until its
   existing timeout; cancellation does not manufacture liveness or release a binding early.

7. **At run cancellation, the conductor settles every outstanding attempt before the run verdict.**
   After promoting the cancel row, it derives outstanding attempts from committed dispatch records.
   For each attempt without a step verdict it commits one verdict before sending its child-cancel
   intent:

   - a read attempt, or a write attempt with no effect fact, is `interrupted` with check
     `cancelled`;
   - a write attempt with a `tool/call`, receipt, or other observable external-effect fact is
     `needs_operator` with check `cancelled` plus the effect evidence;
   - an attempt with no child session is settled from the same rules using the absence of any child
     effect.

   An attempt verdict committed before the cancel remains unchanged. After all required child-cancel
   intents are durable, the conductor commits exactly one run verdict with outcome `cancelled`,
   reason `cancelled`, and the final step states, then yields the terminal-cancel stop so the engine
   writes exactly one `session/ended{cancelled}`. The run's outcome remains `cancelled` even when a
   cut-off step is `needs_operator`.

8. **Cancellation refusal and error semantics are explicit.**

   - Cancelling an unknown run is an error and admits nothing.
   - Cancelling a run that already has a run verdict is an `already_terminal` no-op and emits no
     second verdict or end.
   - A duplicate cancel deduplicates by `kian:job:cancel:<run_id>` and produces the same single
     settlement.
   - A child already at a terminal end satisfies the cancellation obligation; `session_terminal`
     from a concurrent close is also treated as satisfied after re-reading the child projection.
   - A missing child session is satisfied because there is no execution target.
   - Any other inbox admission refusal, store error, or ambiguous result leaves the run
     unsettled, parks the conductor, and retries the same intent key. It never treats an
     unconfirmed write as a requested termination.

9. **Crash recovery follows the same order.** A crash after an attempt verdict but before its
   intent resumes by deriving the unsettled attempt and admitting the same intent. A crash after
   some intents re-admits only missing intents; existing rows deduplicate. A crash after all
   intents but before the run verdict resumes at run settlement. A crash after the run verdict but
   before the run end writes only the missing end because all child intents were already durable.
   A crash before any attempt verdict cannot skip a verdict and proceed directly to run
   settlement.

10. **Concurrency is resolved by committed facts.** Cancellation is consumed before observation,
    retry, and dispatch. If an attempt verdict commits before cancellation is consumed, that verdict
    is preserved and the run is still cancelled. If cancellation is consumed first, the conductor
    commits the cut-off verdict and no later child fact changes it. The child may finish between the
    parent's read and the intent admission; the intent then becomes terminal or stale, while the
    first attempt verdict remains final.

## Consequences

- A timed-out child receives a durable request to stop without violating the rule that only its
  drain writes its stream.
- A cancelled job child is terminally `cancelled`, so it cannot resume into work for a run that is
  already over. Once it has started, the worker liveness projection releases its binding.
- A write whose effect may have happened remains visible as `needs_operator`; cancellation does not
  convert uncertainty into a clean failure.
- Parent and child can settle at different times. The attempt verdict, the intent, and the child end
  are separate committed facts, joined by derived attempt identity and the idempotency key.
- A non-cooperative model or tool call can still delay consumption of the intent. The parent's
  timeout is enforced, but physical process termination is not claimed.

## Rejected alternatives

- **Keep timeouts observational and merely abandon the child.** Rejected: it leaves the worker
  binding held by work whose attempt is already final and leaves cancellation eager but ineffective.
- **Let the worker or child mark the parent attempt timed out or cancelled.** Rejected: they lack
  the frozen effect declaration and cannot author the run-stream verdict.
- **Have the control plane append a cancellation event to the child stream.** Rejected: it violates
  the layered iron rule and turns the control plane into an execution writer.
- **Use an ordinary interrupt for job-child cancellation.** Rejected: it ends the child resumable
  and can be resumed after the run has settled.
- **Add a new `control/cancel` event kind.** Rejected: an additive terminal form of the existing
  interrupt payload carries the same intent without widening the event-kind catalog.
- **Settle the run before requesting child cancellation.** Rejected: a crash then leaves a
  cancelled run with live children and no durable obligation to stop them.
- **Treat every cancelled write as interrupted.** Rejected: a committed tool call may already have
  changed the world; `needs_operator` is the honest step outcome.

## Limits and unverified items

- This decision does not force-kill a process or interrupt a provider future in flight. Cancellation
  becomes effective at the child's next safe boundary; a wedged non-cooperative operation can still
  hold its worker until it returns or its own bound fires.
- No cancellation acknowledgement is required before the parent can finish run settlement. The
  durable intent is the contract; child completion remains observable on the child stream.
- PostgreSQL parity, multi-replica admission races and a live worker cancellation soak remain
  unverified; the conductor matrix covers the L1/L2 ordering, idempotency and child-release facts.
- No recovery path for an unknown write effect is added here. [ADR-087](ADR-087-resuming-an-unknown-effect.md)
  supplies the separate operator `--assume-no-effect` assumption; cancellation still does not resume.
