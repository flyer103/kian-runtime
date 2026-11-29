# ADR-088 — Job status is served as a versioned RunView without a second status model

- Status: accepted (2026-11-29, operator gate approved)
- Related: [ADR-017](ADR-017-read-model-and-snapshots.md) (read model),
  [ADR-052](ADR-052-job-model.md) (job status and RunView)

## Context

Job status already exists as a pure projection over a run stream, plus a read-only runtime
observation used by the CLI. Introducing an HTTP or JSON-RPC status model would duplicate field
names, outcome precedence and completion rules. The serving surface needs the existing `RunView`,
but it also needs a read version so clients can distinguish an exact committed prefix from a later
one.

The server has per-session event-stream primitives, but a job run is named by `job@slot`, not by an
event UUID. Callers need one direct lookup by run id and one status-only SSE shape that is cheap,
deterministic and independent of the process's current worker catalog.

## Decision

1. **The status value is the existing `RunView`.** The CLI and every new status surface use the same
   projection. There is no web-specific job DTO and no second status enum. The projection reads the
   run's frozen marker and committed events; it never reads a status column or mutable scheduler
   state.

2. **Every response is `{"version":V,"view":RunView}`.** `V` is the run session's committed stream
   version (`last seq`, or `0` before the first event) and the view is derived from exactly the
   events `1..V`. A concurrent append may make the response stale, but it cannot mix fields from
   different prefixes. `version` is an envelope field, not a new `RunView` field.

3. **HTTP status is `GET /jobs/{run}`.** `{run}` is the percent-decoded, canonical `job@slot` run
   id. A valid run returns HTTP 200 and the envelope. A malformed or ambiguous run token is a
   request error; an absent valid run is `-32009 unknown_job_run`.

4. **JSON-RPC status is `job_status`.** Its params are `{"run":"<job@slot>"}` and its result is the
   same `{"version","view"}` envelope. A missing, non-string or malformed `run` is `-32602`; an
   absent valid run is `-32009`. The method is a read and writes no inbox row, event or wake.

5. **The status stream is one committed snapshot.** `GET /jobs/{run}/events` is SSE
   `text/event-stream`. It performs one status read, emits exactly one
   `event: status` frame whose data is the `{"version","view"}` envelope, then emits
   `event: done` with data `ended` and closes. It emits no `event: kian`, does not poll for later
   versions, does not inspect runtime liveness and does not define `Last-Event-ID` resumption. A
   reconnect is a fresh read of the then-current committed prefix.

6. **The basis is deterministic and runtime-free.** These surfaces call the stream-only status fold:
   `status_basis` is `"stream_only"`. They do not blend live drain facts, worker catalogs, lease
   state or binding observations, and they do not synthesize `next_due_ms` values that require those
   facts. Retry backoff derived from verdict timestamps remains available; an all-busy deadline that
   needs runtime observation is omitted rather than guessed.

7. **A never-promoted run may be pending.** If the run stream has no events but the durable first
   input row with `kian:job:run:<run>` exists, version is `0` and the view is the existing pending
   projection from that frozen marker. No row and no event is `-32009`. This is the same durable
   admission fact the CLI already uses; it is not runtime liveness.

8. **Only job runs are served.** A session UUID or a stream without a raw frozen job marker is
   `-32009 unknown_job_run`. A raw marker that is malformed, duplicated or digest-mismatched is
   `-32000 internal` with an audit-safe detail; it never becomes a successful `RunView`, while the
   underlying session stream remains available for audit.

9. **`-32009 unknown_job_run` is append-only.** The code means no admitted row and no valid job run
   exists for the canonical run id. Archived runs continue to use the existing `-32007 archived`
   semantics. The status SSE surface uses `event: error` to carry the same coded refusal and then
   closes.

10. **Document order follows authority.** `READ-MODEL` is updated first with the status view,
    version envelope, pending-row rule and stream-only basis. `API-CONTRACT` is then updated with
    the route, method, SSE frames and error mapping. Code and SDK fixtures follow. No authoritative
    state, event kind, run table or scheduler table is added.

## Consequences

- Operators see identical run, step and attempt semantics through CLI, HTTP, JSON-RPC and SSE.
- A status response has an explicit committed-prefix version and can be cached or compared.
- The status stream cannot claim to know whether a claimed-but-unended run is alive.
- Status reads remain compatible with archived-session behavior and do not create execution work.

## Rejected alternatives

- **Return a bespoke wire model.** It would drift from the CLI's outcome precedence and step/attempt
  fields.
- **Use live runtime facts for the HTTP surface.** That makes the answer depend on which replica
  served it and turns observability state into apparent authority.
- **Make `/jobs/{run}/events` a long-lived event tail.** The requested surface is a status snapshot;
  per-session event history already has its own resumable stream.
- **Reuse `-32001 unknown_session`.** A valid UUID may exist without being a job run, and callers
  need a distinct job-run lookup result.
- **Store the latest status in a table for fast reads.** That creates a second authority and can
  disagree with the verdict.

## Limits and unverified items

- `status_basis:"stream_only"` treats an unended claim as `running` as an approximation. It is not
  evidence that the process is alive.
- Route escaping, SDK error mapping, SSE termination and the pending-row read are covered by
  contract fixtures and an in-process HTTP/JSON-RPC/SSE integration test. Multi-replica pending-row
  races and a live `kian serve` with a remote client remain unverified.
- This decision does not add list/query endpoints, watch streams, authentication, or cross-run
  aggregation.
