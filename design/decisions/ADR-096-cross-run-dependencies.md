# ADR-096 — Cross-run dependencies: exact frozen run-step references through a read-only lookup

- Status: accepted (2026-11-29, operator gate approved)
- Related: [ADR-052](ADR-052-job-model.md) (job model),
  [ADR-094](ADR-094-event-and-parent-triggers.md) (event and parent triggers),
  [ADR-095](ADR-095-parallel-step-execution.md) (parallel step execution)

## Context

P4 needs one run to wait for work from another run. A "latest run" or "current job version" lookup
would make a frozen plan's readiness depend on later configuration and mutable run history. It would
also make two re-drives of the same run disagree about which upstream result was observed.

The dependency must therefore name an exact upstream run and step. The reference is part of the
canonical plan and is frozen in A1 with every other step field. The conductor can read the target run
through a new read-only port; it cannot use the bounded CLI run index, a latest-run cache, or a live
tail.

## Decision

1. **A step may declare `depends_on_runs`.** The field is additive and omitted when empty, so every
   existing frozen plan re-serializes to the same bytes and digest:

   ```yaml
   - id: publish-report
     action: agent
     depends_on_runs:
       - job: digest
         slot: "2026-11-23T09:00:00+08:00"
         step: compose
         accept_unverified: false
     # prompt, inputs and all other step fields are unchanged
   ```

   Each entry names exactly one `(job, slot, step)`:

   * `job` uses the job-id grammar;
   * `slot` is a non-empty exact slot token, never `*`, `latest`, a range or a version selector;
   * `step` uses the step-id grammar;
   * `accept_unverified` defaults to `false`.

   The target run id is `job@slot`; no separate alias, mutable binding or per-run override exists.
   `depends_on_runs` gates readiness only. It does not import the target artifact, merge the target
   stream into model context, or make the target run a child of this run.

2. **Same-plan and cross-run edges must both succeed.** A step is ready only when every existing
   `depends_on` step and every `depends_on_runs` entry is satisfied. The local edge rules do not
   change. A cross-run edge is not an attempt and writes no child by itself.

3. **The reference is frozen in A1.** Canonicalization includes the new field and its default.
   `plan_digest` therefore changes for every plan that declares a cross-run edge. Once admitted,
   editing the source job, adding a newer source run, changing a slot alias or removing the target
   job cannot alter which bytes the conductor evaluates. Re-drive reads the same exact reference and
   step.

4. **The success set is closed.** For an entry with `accept_unverified: false`, the edge is
   satisfied only when:

   * the exact target run has a committed run verdict;
   * that run verdict's digest matches the target run's A1 plan digest;
   * the target run outcome and the exact target step outcome are both `succeeded`.

   With `accept_unverified: true`, the pair may be `succeeded`, or the exact target step outcome may
   be `unverified` while the target run verdict is `unverified`. Any other pair is a failed edge:
   `failed`, `cancelled`, `timed_out`, `interrupted`, `invalid_output`, `needs_operator`, skipped,
   missing, or an unaccepted `unverified`.

   The edge never treats a child completion, a passing step check without a run verdict, a latest
   run, or `session/ended.completed` as target success.

5. **`RunLookupPort` is read-only and resolves exact run facts.** P4 adds a bundle-owned port:

   ```text
   lookup(job, slot) -> {
     run_id,
     session,
     marker,                  # parsed A1 identity and plan digest
     run_verdict?,            # the committed run-gate verdict
     step_verdicts?           # committed step-gate verdicts, keyed by step
   }
   ```

   The assembly implementation derives the target session with the existing `run_session(job, slot)`
   identity, reads its committed stream, and returns the committed facts. The port has no write
   method and never reads the bounded CLI run index at
   `crates/kian-cli/src/job_status.rs`. The index is a convenience projection; it is not execution
   authority and may be truncated.

   If the derived session has no A1 marker, the target run is absent. A present marker that disagrees
   with the requested `(job, slot)`, run id, plan digest or frozen identity is an identity conflict,
   not an alternative run.

6. **Readiness has four observable outcomes.** For each cross-run entry the conductor derives:

   * **satisfied** — apply the closed success set above;
   * **pending** — the target marker, run verdict or exact step verdict is not committed yet;
   * **failed** — a committed fact proves the success set can never hold;
   * **unreadable** — a transient port/store error means the conductor cannot decide.

   A pending or unreadable edge keeps the consuming step undispatched and writes no attempt or
   verdict. Waiting is bounded by the run's `defer_budget_ms`, anchored at the consuming run's input
   timestamp, and ultimately by `deadline_ms`. At the defer bound, the consuming step settles failed
   with a conductor-added `dependency_failed` check; its detail names `run_not_found`,
   `run_unreadable`, `run_failed`, `step_failed`, `unverified_not_accepted`, or
   `run_identity_conflict` as applicable. A failed check is terminal for that attempt and is not
   retried. At the run deadline, the existing deadline reason takes precedence.

   A committed failed/cancelled target or a committed non-success target step settles the consuming
   step failed immediately. A transient read error is retried on later ticks without consuming a
   step attempt until the bound expires.

7. **Shape, self, duplicate and cycle refusals happen at load.** The whole plan is refused,
   path-qualified, if:

   * any entry has an empty or malformed job, slot or step;
   * the target `job` equals the declaring job id, for any slot;
   * the same `(job, slot, step)` appears more than once on one consuming step;
   * the entry names a selector such as `latest`, `version`, `*`, a range or an undeclared field;
   * a declared-job reference graph contains a cycle or a self-edge.

   The load-time cycle test deliberately follows job ids as a conservative graph: if a declared job
   can refer to another declared job that can refer back, the cycle is refused even when particular
   slots would not form that cycle. A target job that is absent from current config is allowed because
   the exact run may already exist; its runtime lookup is fail-closed. A lookup whose exact target is
   the consuming run, or a frozen historical run whose lookup chain returns to an already visited run,
   refuses `dependency_cycle` with a bounded visited set.

8. **Parallel scheduling treats waiting as a gate, not in-flight work.** Multiple independent steps
   may wait on different exact runs. A pending lookup consumes neither a `max_parallel` work slot nor
   a worker reservation. When the target facts become satisfied, eligible read steps follow the
   deterministic parallel dispatch order in [ADR-095](ADR-095-parallel-step-execution.md); an
   exclusive write or deliver still blocks all other starts.

   The conductor does not poll the target from the child loop or watch a live target tail. It performs
   bounded lookups on its own tick. Target completion does not mutate the consuming run's committed
   plan; it changes only the derived readiness state.

9. **Parent-triggered runs use the same exact identity.**
   [ADR-094](ADR-094-event-and-parent-triggers.md)'s `trigger_ref.occurrence.source_run` is the run
   id formed from the same exact `(job, slot)`. A plan may independently declare a cross-run
   dependency on that source run or one of its steps; trigger causality and dependency readiness
   remain separate facts. Neither aliases a latest run.

10. **No new event kind or state table is required.** A cross-run edge is a frozen step field. Its
    live state is derived by reading the target run's committed events through `RunLookupPort`. The
    consuming run's verdict remains its sole outcome record; an upstream verdict is never copied or
    rewritten.

## Consequences

- Two re-drives, replicas or processes resolve the same exact upstream run and step from the frozen
  plan and committed target stream.
- A consumer cannot accidentally attach to a newer upstream run that was created concurrently with
  it.
- Lookup cost is one derived target session plus a committed stream read, not a scan of the bounded
  CLI index. Repeated lookups may be cached by a disposable projection, but cache contents never
  decide authority.
- Missing or failed upstream work becomes an observable failed dependency rather than an indefinite
  park.
- A declared-job cycle is caught before any run exists; an old or external frozen cycle fails closed
  at runtime.

## Rejected alternatives

- **Depend on the latest run of a job.** Rejected: a later run would silently change the input of an
  already frozen plan.
- **Depend on a job version or declaration digest.** Rejected: a plan names work, not a mutable
  catalog pointer; multiple valid runs can share the same version.
- **Use the CLI run index to resolve the target.** Rejected: that index is bounded, rebuildable and
  explicitly non-authoritative; truncation would turn dependency truth into a CLI convenience limit.
- **Treat an upstream step verdict without the run verdict as complete.** Rejected: a later required
  step can still fail the upstream run, so early readiness would consume an unsettled result.
- **Treat `unverified` as success by default.** Rejected: unverified is a first-class non-success;
  accepting it must be an explicit edge policy.
- **Pass the upstream artifact automatically.** Rejected: the artifact handoff contract requires an
  explicit input edge and cap checks. Cross-run dependency is only a readiness gate in this phase.
- **Wait forever for an exact run that never appears.** Rejected: that is a silent hang, not durable
  execution; the existing defer and deadline bounds produce an honest failure.

## Limits and unverified items

- The contract is implemented and covered at L1/L2: the frozen `depends_on_runs` field, V38
  admission and the config-level cycle refusal, the bundle-owned `RunLookupPort` and its
  `EventStore` adapter over `run_session`, the deterministic readiness gate, defer-budget
  settlement, the closed `dependency_failed` details and the bounded runtime cycle probe. No live
  multi-process target-drain contention or cross-process handoff run is executed; the stalled-read
  bound is covered with a fake port at the conductor level and with the real store adapter in the
  CLI integration test.
- Cross-run dependencies do not carry artifacts, merge contexts, transfer budgets, or cancel the
  upstream run. Those require separate contracts.
- Exact target lookup reads the current runtime store. Cross-store federation and remote-run lookup
  are out of scope.
- Treating a pending lookup as non-work assumes `RunLookupPort` can return a bounded snapshot without
  holding a drain or worker reservation. The L2 integration test must prove that a stalled read
  cannot exceed the conductor tick bound or deadlock a target drain.
- The job-graph load check is conservative and may refuse a slot-specific DAG that is acyclic; this
  false-positive cost is accepted until an exact slot solver has a reviewed authority model.
