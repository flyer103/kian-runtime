# ADR-093 — Job cost and token accounting is an estimate over committed child usage

- Status: accepted (2026-11-29, operator gate approved)
- Related: [JOB-MODEL](../JOB-MODEL.md), [DESIGN](../DESIGN.md),
  [EVENT-MODEL](../EVENT-MODEL.md), [ADR-052](ADR-052-job-model.md),
  [ADR-053](ADR-053-economics-cost-projection.md) (refined here),
  [ADR-085](ADR-085-the-publish-tool.md)

## Context

`kian cost` already derives token totals and estimated money from committed `turn/end.usage`
payloads, provider/model attribution, and the configured price book. A job run currently exposes
attempts and outcomes but not the usage attributable to each attempt, step, or run. Operators can
add the child sessions manually, but that loses the frozen dispatch mapping and counts abandoned
children that are no longer part of the run's outcome.

The projection must not create a mutable job-cost row or attach prices to events. It must also
distinguish three different facts that are easy to collapse into zero: usage was reported, usage
was omitted, and a model has no price entry in the configured book. This ADR refines
[ADR-053](ADR-053-economics-cost-projection.md) for the job namespace.

## Decision

1. **Job accounting is a pure, read-only projection.** Its inputs are:

   - committed `thread/started.job` dispatch records on the run stream, which map child session,
     run, step, attempt, and execution worker;
   - committed `turn/end.usage` events on each dispatched child stream;
   - the existing `step/request` and `slot/fallback` attribution needed to identify the
     provider/model that served each turn;
   - committed step verdicts on the run stream;
   - the deployment's current price book and the request's committed timestamp.

   Nothing is written: no event, job/step cost column, metrics counter, cached total, or price copy.
   Rebuilding the projection from the same committed streams produces the same attempted
   attribution; re-rendering under a changed price book intentionally changes the estimate.

2. **The run stream is the attempt index; the child stream is the usage source.** The projection
   starts at each committed dispatch record and never scans unrelated sessions. A child turn counts
   only when its child is reachable through that dispatch record and the turn is inside the
   attempt's committed cutoff. Duplicate projection reads and repeated child ids never double-count.

3. **The first committed step verdict is the attempt cutoff.** For an attempt with a verdict, only
   committed child usage at or before that verdict's committed timestamp is included. A later
   `turn/end` from an abandoned, timed-out, or cancelled child is not charged to the attempt, even
   though it remains on the child's stream. A retry has a new attempt identity and therefore a
   separate cutoff; it never folds into the previous attempt.

   While an attempt has no verdict, its currently committed child usage is included and the attempt
   is marked `open`. The next read may add newly committed usage. Once the first verdict appears,
   the accounting boundary is frozen by that committed fact; a duplicate verdict does not move it.

4. **A step sums over attempts and a run sums over steps.** All attempts of a step contribute,
   including failed, timed-out, interrupted, and `needs_operator` attempts that incurred model
   usage. The step total is the sum of its attempt totals. The run total is the sum of all step
   totals, including skipped steps as zero. There is no second aggregate that double-counts the same
   child turn.

5. **Conductor-only actions cost zero; model work remains model work.** A `deliver` step and the
   retired conductor-owned `publish` action have no child model turn and contribute zero requests,
   zero tokens, and zero estimated cost. An `agent` step that invokes the publish tool still pays
   for every model turn in that child and is accounted as an ordinary agent step. This distinction
   prevents a zero-cost label from hiding a model-backed publish.

6. **Usage availability and price availability are independent axes.** For every attributed turn:

   - no `usage` payload means unknown usage; it increments `usage_unknown_requests` and contributes
     no invented token or monetary value;
   - known usage with no matching provider/model price means known tokens and an unpriced request;
     it increments `unpriced_requests` and contributes no `0` price;
   - known usage with a matching price contributes its priced token components and estimate;
   - a failed or fallback turn uses the same last `step/request` or `slot/fallback` target rule as
     the existing session cost projection.

   Reports expose known positive components separately from unknown and unpriced counts. A run or
   step total is labelled complete only when every included request has known usage and a matching
   price. Otherwise `estimated_cost_micros` is `null`; an explicitly named priced subtotal may be
   shown for priced requests, but it is never presented as the total cost.

7. **The price book is evaluated at request time and is an estimate.** The projection identifies the
   request timestamp, uses the provider/model selected for that request, and applies the currently
   loaded price book's peak/off-peak rule and holiday calendar to that timestamp. It does not use the
   run verdict time, read time, or retry time as the quote instant. A provider fallback is priced as
   the target that actually ran.

   The result is explicitly `basis: "estimate"`. Changing the configured book changes the
   re-rendered estimate for historical usage; the event stream keeps provider usage, not a frozen
   invoice. Provider discounts, request-count billing, failed requests without usage, taxes, and
   invoice reconciliation are not priced.

8. **The serving surface is `kian job status --json`.** Each RunView, StepView, and AttemptView gains
   an additive `cost` object carrying known token components, request counts, coverage, priced
   subtotal, total estimate or `null`, current currency, and price-book availability. The run object
   names its settled/open state and `as_of_ms`; step and attempt objects use the same shape at their
   scope. Human output may summarize the run object, but the JSON is the stable contract.

   No `kian job cost` verb is required by this decision. No HTTP route, SDK frame, event kind, or
   authoritative table is added.

9. **`/metrics` gets no job, run, or step labels.** The existing `jobs` metrics remain keyed only by
   the bounded `action` and outcome vocabularies. Job/step cost is a CLI read projection; adding
   per-run or per-step labels would create unbounded cardinality and would duplicate a value that
   is rebuilt from streams.

10. **Read failures and unavailable inputs are honest.** An unreadable child stream makes that
    attempt's usage unknown rather than zero. A malformed usage object counts as unknown for the
    fields it does not provide. An absent price book renders known tokens with cost unavailable;
    it does not turn every request into a priced zero. Invalid pricing configuration remains a
    fail-closed CLI error under ADR-053.

## Consequences

- `kian job status --json` can answer what a run, step, and each attempt consumed without a second
  accounting system.
- Failed and retried work is visible as cost, which matches operational reality and discourages
  treating only successful outputs as the denominator.
- A cancelled or timed-out child cannot keep changing a settled attempt's total through late usage.
- Reports distinguish complete estimates from partial knowledge instead of printing a misleading
  `$0`.
- Price edits are intentionally retrospective estimates, not invoice records.

## Rejected alternatives

- **Write a priced `cost` field on each event or a job-cost table.** Rejected: it makes a derived
  estimate authoritative, freezes a deployment price into the stream, and creates a second truth.
- **Count a child's entire lifetime after the run verdict.** Rejected: work after the attempt
  cutoff belongs to an abandoned child, not to the settled attempt.
- **Charge only successful attempts.** Rejected: failed and retried model work consumes provider
  tokens and must remain visible.
- **Treat missing usage or missing prices as zero.** Rejected: zero is a measured value; absence is
  unknown or unpriced.
- **Let the first seen model determine the whole step cost.** Rejected: retries, fallbacks, and
  maintenance turns must be attributed to the target that actually ran.
- **Add run/step ids to `/metrics`.** Rejected: unbounded label cardinality and a costly projection
  at every scrape.
- **Create a new `kian job cost` storage model.** Rejected: status already has the run/step/attempt
  projection; accounting is another read-only field over the same facts.

## Limits and unverified items

- This is token-price accounting only. Media per-call pricing, search/fetch charges, provider
  credits, taxes, and invoice adjustments remain unpriced.
- Cross-stream timestamp ordering is sufficient for an estimate but is not a billing ledger. A
  provider-side invoice remains the settlement authority.
- Usage emitted by a child after its attempt verdict is intentionally excluded, so the run total can
  be lower than all child sessions observed in the store.
- Exact cutoff behavior around equal timestamps, an unreadable child stream during projection,
  fallback attribution and the `kian job status --json` rendering are covered at L1/L2. PostgreSQL
  parity and a live serve status read remain unverified.
