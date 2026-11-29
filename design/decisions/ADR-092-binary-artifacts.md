# ADR-092 — Binary job artifacts reuse the disposable content-addressed blob store

- Status: accepted (2026-11-29, operator gate approved)
- Related: [JOB-MODEL](../JOB-MODEL.md), [DESIGN](../DESIGN.md),
  [EVENT-MODEL](../EVENT-MODEL.md), [ADR-052](ADR-052-job-model.md),
  [ADR-056](ADR-056-artifacts-and-tool-result-spill.md),
  [ADR-059](ADR-059-maintenance-artifact-gc-and-export-pinning.md)

## Context

Job artifacts are currently text references into committed producer events. Binary bytes do not
belong in the event log or a model prompt: they have no useful UTF-8 representation, can be large,
and need bounded, digest-verified delivery. The runtime already has a content-addressed
`ArtifactStore` with atomic temp-file-plus-rename writes, sha256 ids, deduplication, bounded reads,
and retention GC.

The job conductor lives in `kian-superagent`. It must use that storage capability without making the
bundle depend on `kian-store`, because the bundle is assembled over core seams and must remain
usable with a different store adapter. The seam therefore belongs to the bundle and the adapter
belongs to the assembly edge.

Before this decision the implementation refused the phase at two points:

- `crates/kian-superagent/src/job/plan.rs` around line 1198 rejects
  `ArtifactMedia::Binary` with V11 and `phase_unavailable` V30;
- `crates/kian-superagent/src/job/conduct.rs` around line 1988 rejects every artifact whose
  `media` is not exactly `text`.

## Decision

1. **A binary artifact is an event-carried reference to a disposable blob.** The run stream's
   artifact pair carries the plan artifact identity, media type, size, digest, and blob reference;
   it never carries the bytes. The blob reference is:

   ~~~json
   {
     "artifact": {
       "id": "<64 lowercase hex sha256>",
       "size": <u64>,
       "media_type": "<non-empty media type string>"
     }
   }
   ~~~

   The artifact's `sha256` is `sha256:<id>`. The event stream remains the sole truth for the
   artifact's identity and lineage. The blob is a disposable content cache: losing it makes the
   artifact unavailable but does not erase the fact that the producer declared it.

2. **`kian-superagent` owns an async `ArtifactBlobPort`; the assembly edge adapts
   `kian-store::ArtifactStore`.** The port is a closed bundle seam with, at minimum:

   - `put(bytes, media_type) -> blob_ref`;
   - `stat(id) -> Option<blob_metadata>`;
   - `read(id) -> Option<bytes>`.

   `None` means the blob is absent. Unreadable data, invalid ids, and adapter I/O errors are typed
   port errors and are mapped to `artifact_unavailable`; they are never returned as empty bytes,
   truncated bytes, or success. The `kian-cli` assembly implements the port by calling the existing
   `ArtifactStore` through `spawn_blocking`, preserving its validation, atomic write, deduplication,
   and read semantics. `kian-superagent` imports no `kian-store` type and no storage path.

3. **A binary producer is a committed child-side tool receipt selected explicitly by the frozen
   plan.** A binary `produces` requires an additive selector:

   ~~~yaml
   produces:
     name: report
     media: binary
     max_bytes: 262144
     selector:
       tool: artifact_put
       artifact_name: report
   ~~~

   For text artifacts `selector` is absent and forbidden. For binary artifacts it is required, and
   `artifact_name` must equal `produces.name`. The selector is frozen into the plan digest; an agent
   cannot choose the artifact after dispatch.

   The selected producer fact is a matching pair on the child stream:

   - `tool/call` names the selected `tool`;
   - the matching `tool/result` is successful (`is_error: false`);
   - its `content.output` contains a `name` equal to `selector.artifact_name` and a canonical
     `artifact` object with `id`, `size`, and `media_type`.

   An intent without a result is not a receipt. A result without its call is not a receipt. Exactly
   one successful pair may match the selector. Zero matches is `artifact_unavailable` with detail
   `receipt_missing`; more than one match is `artifact_unavailable` with detail
   `receipt_ambiguous`; malformed metadata is `artifact_unavailable`. None of these cases may fall
   back to another tool result or fabricate an empty artifact.

4. **The conductor verifies the selected bytes before committing the job artifact.** It calls the
   blob port, checks the declared size against `produces.max_bytes`, computes sha256 over the bytes,
   and requires the id, size, and digest to agree. It then commits the ordinary run-stream
   `tool/call`/`tool/result` artifact pair before the step verdict. The pair is idempotent by
   `job:artifact:<step>:<attempt>`. A crash between the appends repairs the missing side without a
   second pair: a missing result is appended after the call, and a result found without its call
   appends the call with `orphan_result: true`.

   Failure mapping is closed:

   - missing blob, missing receipt, unreadable blob, or malformed receipt: `artifact_unavailable`;
   - readable bytes whose sha256 differs from the declared id: `artifact_digest_mismatch`;
   - bytes larger than `produces.max_bytes`: `artifact_within_cap` false;
   - an otherwise unreadable child stream at settlement: `artifact_unavailable`.

   These failures are terminal for the step and never retried by substituting a new producer.

5. **Binary artifacts initially feed `deliver` steps only.** A deliver step may use
   `content.from_artifact` for either media. Its channel adapter must declare support for that
   media class: a deployment whose plan loader can see adapter capability refuses the plan at load,
   and otherwise the conductor refuses the delivery before any intent or send with
   `delivery_media_unsupported`. The conductor verifies the blob
   and digest before appending the delivery intent, then passes the exact bytes to the adapter. If
   the blob disappears before the intent, the attempt fails `artifact_unavailable` and no send
   starts. A missing blob after the intent remains an unknown delivery effect under the existing
   delivery rules.

   A binary artifact may not be an input edge to an agent step. V23 is extended so such an edge is
   refused at plan load. Binary bytes and previews are never rendered into a child task prompt. A
   producing agent may see the tool receipt's bounded metadata as an ordinary tool result, but it
   cannot inline the blob through the job artifact path.

6. **The existing global artifact GC is the only retention policy.** Binary job artifacts use the
   configured `artifacts.gc` mtime retention and total-byte cap, through the same store and the same
   CLI/automatic GC paths. There is no per-blob TTL, reference count, pin manifest, or job-specific
   retention clock in this phase. Deleting a referenced blob is a normal cache loss and surfaces as
   `artifact_unavailable`.

7. **No new event kind or store of record is introduced.** Producer receipts remain ordinary
   `tool/call` and `tool/result` events; job artifacts remain ordinary run-stream artifact pairs;
   delivery remains `tool/call`, `channel/delivered`, and `tool/result`. The additive plan selector
   and binary artifact-ref shape are frozen in the plan and the existing event payloads.

## Consequences

- Binary outputs use the storage primitive the runtime already operates and audits instead of
  adding a second blob system.
- The narrow waist remains intact: the bundle defines the port, the assembly binds the concrete
  store, and core never learns a media-specific storage path.
- Binary delivery loses exact byte replay when GC removes a blob. That loss is explicit in status
  and the evidence gate rather than hidden by empty bytes.
- Plans pay the cost of declaring the producer selector. In return, a model cannot silently choose
  which tool result becomes a job artifact.

## Rejected alternatives

- **Embed binary bytes in a `tool/result` or new artifact event.** Rejected: it grows the log,
  pollutes model context, and duplicates the existing content-addressed store.
- **Make `kian-superagent` depend on `kian-store`.** Rejected: it puts an infrastructure
  implementation in the bundle instead of a seam and narrows replaceability.
- **Infer a binary producer from the last tool result.** Rejected: producer identity would depend
  on incidental call order; the selector must be frozen in the plan.
- **Use the first or last matching tool result when several exist.** Rejected: it makes the
  artifact depend on agent call shape instead of declared identity.
- **Treat a missing blob as zero bytes.** Rejected: it manufactures a different artifact and can
  turn an availability failure into a successful empty send.
- **Pin binary blobs until the run is closed.** Rejected for this phase: it adds per-artifact
  lifecycle state and reference counting; the event stream already records the reference, and loss
  has an honest error path.
- **Feed binary bytes to agent steps through base64 or a preview.** Rejected: it spends context,
  changes prompt bytes, and cannot represent arbitrary binary faithfully.

## Limits and unverified items

- The existing 256 KiB job-artifact cap remains unchanged. Larger binaries need a separate reviewed
  limit; this decision does not silently raise it.
- Only delivery consumes binary job artifacts in this phase. Binary agent inputs, image prompt
  parts, archive/export pinning semantics specific to job artifacts, and per-artifact quotas remain
  out of scope.
- Channel adapters expose media support through the seam capability and implement exact-byte
  sends. Only the mock adapter declares exact-byte media support in this phase; the real channel
  adapters advertise none, so real binary channel delivery, PostgreSQL-backed stores, GC racing a
  settlement, and a blob loss between verification and send remain unverified. The conductor records
  the closed check `delivery_media_unsupported` for an adapter that declares no support.
- Landed: the plan shape, producer receipt selection, event-carried blob reference, bundle port,
  assembly adapter, binary delivery path and status projection are implemented and covered by the
  job-conductor matrix. The upload tool that emits the selected receipt is an assembly capability,
  not a core primitive.
  Its concrete name is deployment-visible but not semantically special to the conductor.
