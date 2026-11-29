# ADR-086 — Structured job outputs use the roster schema vocabulary and preserve the child's exact JSON bytes

- Status: accepted (2026-11-29, operator gate approved)
- Related: [ADR-052](ADR-052-job-model.md) (job model), [ADR-085](ADR-085-the-publish-tool.md)
  (tool results as evidence), [MULTIAGENT-MODEL](../MULTIAGENT-MODEL.md) §3.2.1 and §6.2

## Context

A job step can already declare `output_schema`, but the job contract refuses it before use. The
roster path has the required machinery: a closed schema vocabulary, a canonical-JSON size bound,
and a validator that reports one result per keyword. A second job-specific JSON Schema dialect
would make two model contracts disagree, produce different validation for the same bytes, and
create two compatibility surfaces to maintain.

Structured output is also evidence. A schema pass must be reproducible after the child process is
gone, and an artifact must not be a reserialization whose key order, whitespace, escaping or number
spelling differs from the bytes the child emitted. The raw answer remains on the child stream, so
an invalid answer can be rejected without inventing a replacement artifact.

## Decision

1. **The schema language is the roster's existing closed vocabulary.** A job step's
   `output_schema` accepts exactly the roster validator's supported keywords and type names:
   `type`, `properties`, `required`, `additionalProperties`, `items`, `enum`, `const`,
   `minLength`, `maxLength`, `minimum`, `maximum`, `minItems`, `maxItems`;
   `object`, `array`, `string`, `number`, `integer`, `boolean`, `null`. Unknown keywords, malformed
   keyword values, non-object schemas, and values outside the subset are refused at admission. Job
   validation calls the roster validator implementation; it does not copy, fork or translate the
   vocabulary.

2. **The schema has one size bound: 8 KiB of canonical JSON.** The bound covers the schema value
   only. It is the same `OUTPUT_SCHEMA_MAX_BYTES` bound used by roster output schemas. A result
   artifact remains bounded separately by `produces.max_bytes`; the schema bound is not a second
   artifact cap. `JOB-MODEL`'s 16 KiB wording is superseded by this 8 KiB bound.

3. **The structured result is the child's non-empty final assistant text.** A step with
   `output_schema` must end with one JSON value in that final text. The validator may parse a copy
   of the text, but it never rewrites the source bytes. If the step declares `produces`, the
   artifact references the exact UTF-8 bytes of that final assistant message, with its original
   whitespace, key order, escaping and number spelling. The existing artifact pair records the
   reference, length and sha256; it does not persist a canonicalized copy.

4. **`report_matches_schema` is a parameterless check over the frozen step.** Its schema is always
   `step.output_schema`; a check row cannot carry or override a schema. When `output_schema` is
   present, the conductor appends this check to the step's default checks after
   `final_message_present` and any `artifact_within_cap` defaults. An explicit `verify` list may
   order its other checks, but `report_matches_schema` remains mandatory and cannot be omitted,
   duplicated or given parameters. A plan that declares the check without `output_schema`, or
   `output_schema` on a deliver step, is refused at admission.

5. **The check has three closed refusals.** It fails when the child produced no non-empty final
   assistant output, when that output is not a single JSON value, or when the parsed value does not
   satisfy the schema. All three produce a failed `report_matches_schema` row and step outcome
   `invalid_output`; none produces an artifact, an empty artifact, a coerced value, a partial
   value, or a prose fallback. The detail names the refusal class and the failing keyword or JSON
   path, but never copies the rejected value into the verdict.

6. **The existing attempt lifecycle owns correction and retry.** The child keeps the roster's
   existing at-most-one correction turn when a schema miss occurs. The conductor does not inject a
   second correction prompt. Once the child ends, the conductor validates the final answer. A
   failed check settles `invalid_output`; the existing retry budget and effect gate decide whether
   another step attempt is allowed. A later attempt is a new child and a new artifact reference.

7. **Artifact-first settlement remains ordered.** A valid produced artifact is committed through
   the existing idempotent artifact pair before the step verdict. A crash between the pair appends
   repairs the result without creating a second artifact. A crash after the artifact and before the
   verdict re-derives the same check result from the same child bytes. Re-validating the same stream
   prefix yields the same digest and verdict.

8. **No new event kind, route, table or crate.** The schema is part of the frozen plan in
   `input/admitted.job`; validation evidence is an existing `evidence/verdict`; the artifact is the
   existing `job.artifact` pair. Rollback makes new `output_schema` declarations unavailable while
   leaving committed plans and verdicts readable.

## Consequences

- A job and a roster child accept the same schema bytes and validate them with the same code.
- A downstream step receives an artifact whose digest covers exactly the bytes the child emitted.
- Invalid structured output is an honest failed attempt, not a successful answer with a warning.
- The schema is plan-visible and therefore covered by the existing secret scan and frozen digest.
- Existing plans without `output_schema` remain byte-identical and gain no checks or events.

## Rejected alternatives

- **Define a job-specific JSON Schema dialect.** Two validators would inevitably disagree about
  types, numeric equivalence, required properties or additional properties.
- **Use full JSON Schema.** The accepted vocabulary is deliberately small and implementation
  independent; full draft support adds keywords without a current job requirement.
- **Keep 16 KiB for jobs and 8 KiB for roster schemas.** The same schema could then be accepted in
  one surface and refused in another for reasons unrelated to its meaning.
- **Canonicalize the result before storing it.** That would change the child's bytes and make the
  artifact digest insufficient to recover the model-visible answer.
- **Store invalid output as a best-effort artifact.** A consumer could then treat unvalidated bytes
  as a structured result. The raw bytes remain available on the child stream for diagnosis.
- **Pass the schema as a `report_matches_schema` parameter.** It would make plan authority
  ambiguous and allow two schemas for one step.

## Limits and unverified items

- The closed validator proves conformance to its documented subset, not semantic truth or business
  correctness.
- The 8 KiB schema cap and exact-byte artifact behavior are pinned at L1/L2: admission measures
  the canonical schema, the validator is the roster validator, and the committed artifact carries
  the child's exact JSON bytes. No real provider-backed structured-output run is executed.
- A schema valid at admission can still be large enough to change a provider's prompt-cache prefix;
  that cost is captured by the frozen plan digest and is not hidden by validation.
- This decision does not add model-native structured-output transport. The child's final assistant
  text remains the portable source of the value.
