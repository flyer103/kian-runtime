# ADR-094 — Event and parent triggers: committed-source admission with occurrence identity

- Status: accepted (2026-11-29, operator gate approved)
- Related: [ADR-052](ADR-052-job-model.md) (job model),
  [ADR-081](ADR-081-channel-dedupe-across-session-incarnations.md) (channel admission is
  deduplicated by a channel-scoped key), [ADR-034](ADR-034-cron-scheduler.md) (cron scheduler)

## Context

The job contract currently admits runs from cron, manual commands and alerts. P4 must add a run
triggered by another run's committed verdict and runs triggered by channel or session events. These
sources do not have the same ordering or durability shape:

* a run verdict is already the sole outcome record for a run;
* a channel event has an adapter-scoped occurrence id and already enters the durable admission
  pipeline through `SubscriptionService`;
* a session stream has a per-session sequence but no global order across sessions.

The implementation also has a vocabulary drift that must be closed. The trigger marker parser
accepts any string, while [EVENT-MODEL](../EVENT-MODEL.md) §3 limits the `input/admitted.job.trigger`
value to `cron | manual | alert`. A new trigger that is accepted by code and rejected by the event
contract cannot produce a valid run stream.

The admission rule is the same for every source: a trigger observes an occurrence, resolves the
target job's frozen plan, admits one durable first input, and does nothing else. The conductor remains
the only driver of that run. There is no event-trigger scheduler, run table or live event bus.

## Decision

1. **One coordinator evaluates sources in a fixed order.** Each bounded trigger pass processes:

   1. parent run-verdict triggers;
   2. channel-event triggers;
   3. session-event tail triggers.

   The order is an admission order, not a run priority. A source contributes at most one bounded
   batch per pass, so a busy parent stream cannot starve the other sources indefinitely. Parent
   verdicts are ordered by `(verdict.ts, source_session, verdict.seq)`, channel events retain the
   order accepted by `SubscriptionService`, and a session tail is ordered by `seq`.

   The coordinator only writes durable run admissions. The selected run session is then driven by
   the ordinary job conductor; a trigger never writes a step, verdict or session end.

2. **The declaration is a closed, source-discriminated value.** Configured `kind` is one of
   `cron | parent | event`. `alert` remains a synthetic-only trigger. `parent` and `event` disable
   every cron-only field rather than ignoring it.

   A parent trigger:

   ```yaml
   - id: notify-after-digest
     job: notify
     kind: parent
     parent:
       job: digest
       outcomes: [succeeded, failed]
   ```

   `parent.job` is the source job id. `parent.outcomes` is a non-empty, duplicate-free subset of
   `succeeded | unverified | failed | cancelled`. `expr`, `tz`, `catch_up`, `overlap`,
   `coalesce_ms`, `max_concurrent` and `event` are refused when present.

   A channel-event trigger:

   ```yaml
   - id: review-main
     job: review
     kind: event
     event:
       source: channel
       channel: github
       match: {topic: main}
   ```

   `event.channel` must name a declared channel. `event.match` uses the existing subscription
   matcher vocabulary exactly: `always`, `{mentions: <string>}`, or `{topic: <string>}`.

   A session-event trigger:

   ```yaml
   - id: follow-session
     job: follow
     kind: event
     event:
       source: session
       session: "99be60b5-c4d7-52ec-8563-6de7b8697856"
       kinds: [evidence/verdict, session/ended]
   ```

   `event.session` is one exact session UUID. `event.kinds` is a non-empty, duplicate-free set of
   existing durable event kind names. Payload predicates, wildcards, all-session watches and a
   "latest event" selector are refused as unknown fields.

   Every trigger id is unique across cron schedules and job triggers. Parent and event triggers
   accept `enabled`; a declared-but-disabled trigger is validated and listed but observes nothing.

3. **A parent trigger observes a committed run verdict.** It never infers completion from
   `session/ended` and never reacts to a step verdict. After a source conductor commits its run
   verdict it calls the same idempotent parent-admission path used by the alert path; if that process
   dies before admission, the settlement sweep re-reads the committed verdict and calls the same
   path.

   A trigger added or enabled after a source run settled does not backfill that run. Its initial
   durable parent watermark starts at the source job's current settled head. A source job id equal
   to the target job id, a source under the reserved `alert.` prefix, and every cycle in the declared
   parent-job graph are refused at load.

4. **A channel trigger uses the existing channel admission pipeline.** Every accepted
   `ChannelEvent` is passed to `SubscriptionService`, which evaluates all matching channel-event job
   triggers in declaration order independently of the single ordinary Router/passthrough/session
   route. The adapter's non-empty `event_id` remains the source occurrence id and
   `chan:<channel>:<event_id>` remains the existing channel dedupe key.

   The job trigger then admits the run under the job run's idempotency key. The run marker stores the
   channel occurrence by reference; the channel payload is not copied into the plan marker and is
   not model-visible merely because the trigger matched. An empty `event_id` is an invalid source
   occurrence: no run is admitted and the refusal is audited.

5. **A session trigger reads a bounded committed tail through a read-only port.** P4 adds the
   bundle-owned `EventSourcePort`:

   ```text
   tail(session, after_seq, limit) -> {
     version,
     events: committed events (after_seq, version],
     terminal
   }
   ```

   The implementation reads the store's committed stream; it does not subscribe to an SSE stream,
   read a process-local cache, or follow the live head. The caller supplies a positive batch bound
   and advances a durable per-`(trigger_id, source_session)` cursor only after every event in the
   returned batch has been evaluated. A crash before the cursor write re-evaluates the batch; the
   run admission key makes that replay harmless. A read error does not advance the cursor.

   A cursor ahead of the source head is `cursor_ahead` and yields no run until an operator resolves
   the store inconsistency. An unknown or empty source session is not a run; the trigger remains
   waiting. A permanently refused matching event advances the cursor after its refusal is audited,
   so it cannot block every later event.

6. **Occurrence identity is explicit and deterministic.** The marker widens its closed `trigger`
   value to `cron | manual | alert | parent | event`. Every parent- or event-triggered run carries:

   ```json
   "trigger_ref": {
     "id": "<trigger-id>",
     "source": "parent|channel|session",
     "occurrence": { }
   }
   ```

   The occurrence is:

   ```json
   {"kind":"parent","source_run":"<run-id>","verdict_seq":42}
   {"kind":"channel","channel":"github","event_id":"<adapter-id>"}
   {"kind":"session","session":"<uuid>","seq":42}
   ```

   Canonical JSON is used for identity. The slot and key derivations are:

   ```text
   occurrence_id = uuid5(
     KIAN_NS,
     "kian:job:trigger:" + trigger_id + ":" + canonical_json(occurrence)
   )
   slot          = ("parent:" if source == "parent" else "event:")
                   + trigger_id + ":" + occurrence_id
   run_id        = job_id + "@" + slot
   run_input_key = "kian:job:run:" + run_id
   ```

   The run session and all child identities continue to derive from `(job_id, slot)` through the
   existing job identity functions. A different event-trigger id is deliberately a different
   occurrence edge: two triggers of the same job that match one source event produce two runs.

7. **Observation is at least once; execution identity is at most one.** A source occurrence is
   observed again after a crash, duplicate parent scan, channel redelivery or cursor rewind whenever
   the source makes it available again. Every observation resolves to the same canonical admission
   and the same `run_input_key`.

   The first committed input row wins. A repeated observation with identical frozen identity is
   `deduplicated` and returns the existing run; it never starts a second drain. A repeated
   observation whose source fields disagree for the same derived run identity is refused with
   `event_trigger_identity_conflict` and never overwrites the existing row. A store or inbox error
   leaves the source cursor unchanged so the occurrence remains pending.

8. **An event-driven run cannot fire itself or one of its ancestors.** A trigger-created marker
   carries:

   ```json
   "trigger_ref": {
     "id": "<trigger-id>",
     "source": "<source>",
     "occurrence": { },
     "ancestry": ["<source-run-id>", "<its-source-run-id>"]
   }
   ```

   A parent source contributes its run id and that run's already frozen ancestry. A session source
   contributes the source run and its ancestry when the source session is a job run or a child of
   one. A channel source carries no synthetic ancestry unless the channel event itself has a durable
   run origin.

   Before admission, the coordinator refuses `event_trigger_cycle` if the target job id equals the
   job id of any ancestor run. For session triggers the cursor advances after that permanent refusal;
   for parent and channel triggers the occurrence is recorded as an intentional no-run outcome. The
   existing alert-chain prohibition remains in force.

9. **No new event kind is required.** Parent verdicts, channel events and session tails are existing
   durable facts. The new run facts are additive A1 `trigger` values and `trigger_ref` on
   `input/admitted`. The session cursor is durable positioning state, never outcome authority:
   deleting it may cause re-observation, but cannot create a second run because the run input key is
   the idempotency authority.

## Consequences

- A committed run verdict, a channel occurrence and a session event can each start an ordinary job
  run without a second scheduler, a Router dependency or an execution write from the control plane.
- Replays after a conductor crash, settlement-sweep race or source redelivery converge on one run
  per `(trigger_id, source_occurrence)`.
- The event contract and the code share one closed trigger vocabulary, so an admitted run cannot
  produce a marker rejected by readers.
- Parent and session cursors may lag their sources; that lag is observable and safe, and it never
  permits a gap because the cursor moves only after admission or a permanent refusal.
- Channel-triggered jobs inherit the channel adapter's occurrence quality and delivery window. An
  adapter that emits an empty or unstable event id cannot support an exact-one-run guarantee.

## Rejected alternatives

- **Mutate the command parser and keep `trigger` as an open string.** Rejected: it leaves the
  event-contract drift in place and lets an unreadable marker create a durable run.
- **Use one global event tail for every source.** Rejected: channel events and parent verdicts have
  different incarnation, dedupe and recovery rules, and the store has no global sequence across
  sessions.
- **Key a run by source job and occurrence only.** Rejected: two configured triggers of one job can
  intentionally select the same occurrence for different policies; omitting trigger id collapses
  them.
- **Use the source job id as the event-trigger slot.** Rejected: every later occurrence would map
  to one already-existing run and be silently dropped.
- **Treat `session/ended.completed` as a successful parent verdict.** Rejected: completion of the
  session is not evidence that the run's plan succeeded; the run verdict is the only outcome record.
- **Backfill every historical verdict when a trigger is enabled.** Rejected: adding a declaration
  would unexpectedly create work for an unbounded history.
- **Use a live subscriber queue as the session-event cursor.** Rejected: queue copies can drop and
  process memory is not durable. The tail must be read from committed events.

## Limits and unverified items

- The trigger contract is implemented and covered at L1/L2: occurrence identity and ancestry, the coordinator, the durable `job_trigger_cursors` migration, parent verdict observation, session tails and channel observation through the subscription service. No L3 `kian serve` run with real adapters, restart or multi-replica cursor handoff has been executed.
- Session triggers select exact event kinds only. Payload matching, cross-session fan-in, wildcard
  session selection and unbounded historical backfill are out of scope.
- A triggered run records a source reference, not a copied source payload. Passing channel or event
  payload bytes into a step as an artifact or prompt input is out of scope.
- At-least-once observation begins with an accepted source occurrence. A best-effort adapter that
  drops a source occurrence before surfacing it, or supplies a non-unique id, cannot satisfy the
  guarantee; that remains the adapter's documented degradation.
- Parent triggers react to the current loaded declarations at admission, matching alert policy.
  Reload behaviour, retention-aware cursor repair and multi-replica cursor handoff require L2/L3
  tests before the contract can be declared landed.
- A class-admitted channel event that matches no ordinary route is observed in-process by the
  subscription service only; it writes no durable input row, so a crash between observation and
  trigger admission can lose that occurrence. The periodic pass recovers channel events that
  became durable inputs, not unrouted ones.
