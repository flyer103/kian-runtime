# ADR-095 — Parallel step execution: read-only fan-out with one transition per step

- Status: accepted (2026-11-29, operator gate approved)
- Related: [ADR-052](ADR-052-job-model.md) (job model)

## Context

`max_parallel` is already part of the frozen job plan, but validation admits only `1`, a tick takes
at most one state transition, observation watches only the first in-flight step, and `busy_workers`
counts only child streams that project live. Those assumptions are safe for a serial conductor and
wrong for parallel execution:

* a committed dispatch record may reserve a worker before its child exists; `NeverStarted` then
  makes that reservation invisible to the current busy-worker scan;
* several independent steps can be in flight, but observing only the first delays every other
  terminal child;
* a tick may need to start several independent read steps to make parallelism useful;
* a deliver step has no child session, but it still consumes execution capacity.

The P3 cancellation seam is a separate, additive change: the conductor can cancel a child through
an inbox intent, still observes a timeout at its own cutoff, and never writes the child stream.
Parallel execution therefore must not multiply possible write effects or make cancellation depend
on that seam.

## Decision

1. **`max_parallel` is a validated work-slot ceiling.** The accepted range is `1..=32`; the default
   remains `1`. `1` preserves serial dispatch byte-for-byte. A value of `0` or greater than `32`
   refuses the whole plan at load. The effective ceiling is
   `min(limits.max_parallel, number_of_plan_steps)`.

2. **Only read agent attempts may overlap.** A step with effective effect `read` is a parallel work
   unit. An agent step whose effective effect is `write`, and every deliver attempt, is an exclusive
   work unit:

   * it starts only when there is no other work unit, including a child left live by a settled
     timed-out attempt;
   * while it is in flight, no other step starts;
   * it still counts as one occupied work slot.

   This keeps `max_parallel > 1` from introducing concurrent non-idempotent writes before the P3
   cancellation seam exists. A publish step is an agent step with `publish_ok` and a write effect,
   so it is exclusive as well.

3. **A work unit is committed work, not only a live child.** The conductor counts every outstanding
   attempt for the slot budget:

   * an agent dispatch record with no committed step verdict for that `(step, attempt)`;
   * a child that is still live, including a child for a settled timed-out attempt that has not
     released its worker;
   * a deliver `job.deliver` intent with no committed step verdict for that `(step, attempt)`.

   A dispatch reservation counts immediately, before the child session or task row exists.
   `NeverStarted` never creates free capacity. Duplicate facts for one attempt count once, keyed by
   `(step, attempt)`.

4. **The tick advances at most one transition per step, not one transition per run.** A tick may
   advance several independent steps. For each step it may perform at most one of:

   * settle one currently in-flight attempt;
   * dispatch a new first attempt;
   * dispatch one retry whose backoff is already due.

   A step that transitions in a tick is fenced from a second transition until the next tick. In
   particular, an attempt settled in this tick cannot be retried in the same tick.

   The conductor tick is:

   ```text
   promote and apply cancel
   facts = derive(all committed run facts)
   for each in-flight attempt in plan declaration order:
       observe it and write at most one step settlement
   facts = re-derive
   if run verdict exists: ensure one end and finish
   if halted and no work remains: settle the run
   if all steps decided and no work remains: settle the run
   if deadline passed: settle every in-flight attempt, then settle the run
   slots = max_parallel - work_units(facts)
   for each ready first attempt in plan declaration order:
       apply the write/deliver exclusivity barrier
       dispatch while slots remain
   for each retry due in plan declaration order:
       apply the write/deliver exclusivity barrier
       dispatch while slots remain
   park until the next durable due time
   ```

   Cancellation remains before observation and dispatch. Each in-flight attempt is settled; the
   insertion order is plan declaration order so two re-drives derive the same order. A halted run
   continues to observe and settle work that was already in flight, but starts no new work.

5. **All in-flight attempts are folded, not only the first.** `facts_from` exposes every
   `(step, attempt)` with committed work and no terminal step verdict. Observation iterates that set
   in plan declaration order. A terminal child, timeout or spawn refusal settles only its own
   attempt. A failure that halts the run stops new dispatch but does not stop observing or settling
   attempts that were already in flight.

   Each observation decision is derived from that attempt's own child stream and committed
   `(step, attempt)` facts. A later tick never folds a late child fact into a settled attempt.

6. **Committed reservations are authoritative for worker busy state.** Placement excludes the union
   of:

   * a worker named by any dispatch record whose attempt has no committed step verdict;
   * a worker whose referenced child stream is live.

   The first arm closes the fresh-reservation gap now present in `busy_workers`, where a
   `NeverStarted` child is not reported live. The second preserves the existing 1:1 rule for an
   abandoned but still-running child. A settlement verdict alone does not free a worker whose child
   is still live.

   Work-slot accounting and worker-busy accounting are related but distinct. A read step waiting for
   a free worker is not yet a work unit; a committed reservation is both a work unit and a busy
   worker fact.

7. **Delivery counts as work and is exclusive.** A committed `job.deliver` intent with no step
   verdict occupies one slot for the purpose of accounting and blocks every other start. A second
   deliver attempt cannot run beside it. A read-only fleet therefore cannot bypass the work ceiling
   merely because a deliver step has no child session.

8. **Read fan-out remains deterministic.** Candidate work is considered in plan declaration order.
   Within one tick, each successful reservation updates both the remaining slot count and the busy
   worker set before the next candidate is placed. Two runs of the same frozen plan, the same
   committed facts and the same worker catalog therefore reserve the same ordered prefix of work.

   A read step whose dependencies are satisfied may start while another independent read step is in
   flight. A dependent step still waits for the success predicate in the existing readiness rule.
   The declaration order is the tie-break; completion order never changes placement or the failure
   reason chosen from simultaneous facts.

9. **Settlement, outcome and effect-ledger rules remain per attempt.** Parallelism does not combine
   retries, share effect ledgers, or weaken evidence:

   * every settled attempt still writes at most one `evidence/verdict`;
   * the first verdict at `(gate, attempt)` remains final;
   * `effect_gate` is computed from the facts of that one attempt;
   * step outcomes remain total and disjoint in the existing precedence order;
   * the run outcome remains the existing fold over all required and optional steps;
   * when simultaneous failures make more than one run reason applicable, the existing fixed
     precedence and declaration-order tie-break decide the one run verdict;
   * a skipped dependent still has no attempt and no fabricated verdict.

10. **Refusal is fail-closed and produces no invented work.** An out-of-range cap refuses load. A
    placement refusal settles only the candidate attempt. A dispatch-record identity conflict
    settles that attempt failed without adopting a second child. If a reservation cannot be
    re-driven, it remains outstanding until its timeout or the run deadline rather than being
    treated as free capacity.

11. **No new event kind is required.** Concurrency is represented by multiple existing
    `thread/started`, `tool/call`, child session and `evidence/verdict` facts. The additive job keys
    retain their current `(run, step, attempt)` identity; there is no run-level in-flight counter to
    drift.

## Consequences

- Independent read work can use several workers in one run, while writes and deliveries retain the
  serial effect boundary of the current runtime.
- A tick can drive several children without making that batch atomic. Each write remains keyed and
  independently recoverable; a crash between two settlements or dispatches is repaired from the
  committed prefix.
- Counting reservations removes the race in which two attempts select the same fresh worker before
  either child appears live.
- The conductor may observe several terminal children in one tick, reducing head-of-line delay
  without changing the verdict lattice.
- With `max_parallel: 32`, a deadline or timeout can abandon up to 32 children until the P3
  cancellation seam lands. The existing honesty rule still records the abandoned attempts; it does
  not claim they stopped.

## Rejected alternatives

- **Allow parallel writes with the current cancellation model.** Rejected: a timeout would multiply
  unknown effects and force `needs_operator` decisions that the current control plane cannot bound
  or compensate safely.
- **Count only live child streams as in flight.** Rejected: a committed reservation before child
  creation would be free capacity, allowing a second binding or exceeding `max_parallel`.
- **Settle one child per tick.** Rejected: independent completed children would wait behind an
  unrelated child and make declared parallelism operationally serial.
- **Retry a settled attempt in the same tick.** Rejected: it turns one derivation point into a loop
  and can consume backoff and retry budget without another durable observation boundary.
- **Apply `max_parallel` as a global worker-pool limit.** Rejected: it conflates steps in one run
  with runs or workers across the process; placement's 1:1 binding remains the worker authority.
- **Give deliver steps a synthetic child so they count automatically.** Rejected: delivery is a
  conductor action with receipt evidence, not a worker-bound attempt.

## Limits and unverified items

- The parallel scheduler is implemented and covered at L1/L2: the derived work graph, reservation counting, read fan-out, exclusive writes and deliveries, declaration-ordered multi-child observation and the unchanged `max_parallel = 1` serial path. Real provider-backed parallel read children, the 32-child timeout blast radius and cross-process fairness are unverified.
- Enforced cancellation and bounded orphan cleanup are P3 capabilities. This ADR changes neither
  the "timeout is observed, not enforced" rule nor the write-with-tool-call `needs_operator` rule.
- Cross-process scheduling fairness is not a new guarantee. The cap bounds work in one run; global
  process load remains placement and worker-pool policy.
- The exact per-driver schedule for observing multiple children during a takeover, concurrent
  delivery receipts on one run stream, and the L3 32-child timeout blast radius require integration
  evidence before acceptance.
