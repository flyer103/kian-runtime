# ADR-089 — Channel delivery carries an adapter-negotiated logical idempotency key

- Status: accepted (2026-11-29, operator gate approved)
- Related: [ADR-042](ADR-042-imessage-channel.md) (iMessage bridge),
  [ADR-081](ADR-081-channel-dedupe-across-session-incarnations.md) (inbound channel dedupe),
  [ADR-087](ADR-087-resuming-an-unknown-effect.md) (operator effect assumption)

## Context

The iMessage adapter already derives a `client_id` from target and content and the bridge uses it
to collapse duplicate sends. That identity is local to one adapter and is not available to the
channel seam. A job retry can re-read an artifact, shape it again, or produce a different byte
representation, so two attempts for one logical delivery can reach an adapter under different
identities. This leaves a duplicate window exactly where the runtime knows the effect is unknown.

At the same time, most channel adapters cannot promise idempotency. Silently ignoring a requested
key would let a caller believe a retry is safe when it is not. The capability must be explicit and
refusal must occur before any external send.

## Decision

1. **`ChannelDelivery` gains one optional logical key.** The additive field is
   `delivery_key: Option<String>`, absent by default and omitted from serialized legacy deliveries.
   A key is non-empty, at most 256 UTF-8 bytes and opaque to the core. It is a logical message
   identity, never a receipt id, secret, content digest or display value.

2. **The adapter advertises the capability.** `ChannelAdapter` gains a default-false capability
   query, `supports_delivery_idempotency() -> bool`, so existing adapters remain source compatible
   and unkeyed deliveries remain byte-identical. An adapter returning true promises to recognize
   the key across repeated `send` calls and return the original outcome instead of performing the
   logical send again for its declared idempotency horizon.

3. **A keyed send to a non-capable adapter refuses before external work.** The delivery preflight
   checks the capability before appending the step's delivery intent and before calling
   `ChannelAdapter::send`. A refusal settles the attempt failed with the conductor-added check
   `delivery_key_unsupported`; it creates no `tool/call`, no adapter invocation and no unknown
   effect. The refusal is terminal for that step attempt because another attempt against the same
   adapter cannot change a static capability; it does not consume the retry budget. A capability
   check that races adapter assembly is still evaluated on the concrete adapter used for the send.

4. **Every job delivery uses a stable logical key.** The conductor derives
   `job:deliver:<run-session>:<step>` once from the frozen run and step identities. The key is the
   same for `not_started` retries, crash recovery and an ADR-087 continuation. It does not include
   the attempt number. Alert deliveries use the analogous key from their synthetic run and step.
   Generic non-job callers may omit the field or supply their own logical key.

5. **Multi-part identity is deterministic and total.** For a one-part send the adapter uses the
   logical key directly. For a send with `N` parts, part `i` (1-based) gets a key derived from
   exactly `(logical key, i, N)` using a length-framed, domain-separated SHA-256 encoding. The
   derivation is stable across processes and languages. Reusing a logical key with different
   content, target or part count is a caller contract violation and may collapse to the first
   observed result rather than create a second logical message. A capable adapter must dedupe an
   in-flight duplicate against the first send and return its one result.

6. **The committed intent is the retry input.** A job delivery's `tool/call` intent records the
   exact shaped `channel`, `target`, `content`, `delivery_key` and content sha256 before `send`.
   A safe retry does not re-read the source artifact, re-run shaping, re-resolve a channel target or
   recompute content. It copies the committed delivery bytes into the new attempt envelope, changes
   only the attempt-scoped call identity, and presents the same logical key to the adapter. If the
   committed bytes fail their recorded digest, the attempt fails; it does not substitute newer
   content.

7. **Unknown outcomes preserve one key across attempts.** A crash after the send and before the
   receipt remains `needs_operator`. An operator continuation under ADR-087 retains the same
   logical key. If the earlier send reached a capable adapter, the continuation receives its
   original result and produces one receipt; if it did not reach the adapter, the continuation is
   the first send. This is the runtime's no-duplicate-after-crash path.

8. **Receipt evidence is unchanged.** `channel/delivered` still commits the attempt's `call_id` and
   attempt number, and `delivery_receipt` still requires a complete receipt for that attempt. The
   adapter's `deduplicated:true` observation may be recorded in result detail but is not required
   to pass the check: the receipt is the evidence.

9. **The iMessage adapter satisfies the deferred seam requirement.** The capability described in
   `design/CHANNEL-IMESSAGE.md` §5 and §12 is implemented by passing `delivery_key` into the
   existing `client_id` path. Keyed iMessage delivery uses the seam key; unkeyed host deliveries preserve
   the prior content-derived id. The bridge remains responsible for returning the original outcome
   when the same part key repeats.

10. **No new event kind or authoritative store.** The key and exact delivery bytes ride the
    existing delivery intent and receipt. No delivery table is created. Rollback removes keyed job
    delivery; committed intents and receipts remain readable.

## Consequences

- A retry is tied to the same logical message, including when content came from an immutable
  artifact.
- A channel that cannot honor keys fails closed for job delivery instead of claiming unsafe retry
  support.
- The adapter, not the conductor, owns part-level dedupe because only the adapter knows its split
  boundary and external idempotency behavior.
- Existing unkeyed channel traffic remains byte-identical.

## Rejected alternatives

- **Use `call_id` as the adapter key.** A retry has a new attempt-scoped call id and would duplicate.
- **Recompute a content digest as the key.** It changes when shaping, whitespace, escape order or
  artifact formatting differs; it also cannot identify two intentionally identical logical sends.
- **Silently ignore keys on incapable adapters.** The caller would believe an at-least-once path
  was idempotent.
- **Derive part keys only from the logical key.** Part count changes would alias old and new
  partitions.
- **Re-resolve artifacts on retry.** The send would no longer be a retry of the committed effect.
- **Create a delivery-intents table.** The run stream's existing `tool/call` already is the durable
  intent.

## Limits and unverified items

- The no-duplicate guarantee covers a runtime/conductor crash while a capable adapter retains its
  logical-key record. The runtime cannot undo a duplicate after an adapter loses that record or an
  external system ignores the key.
- The adapter's capability is a contract, not a cryptographic proof. Capability conformance in
  this phase is the mock adapter's keyed dedupe plus the seam-level key vectors; repeat-before-
  completion, repeat-after-success, unknown outcome, partial multi-part sends and adapter restart
  within the declared horizon remain unverified for real providers.
- Non-capable adapters remain usable only for unkeyed deliveries. Job delivery to them is
  intentionally unavailable.
- The current iMessage bridge cache is bounded; whether its advertised horizon is durable after a
  bridge restart remains unverified and is not a claim made by this ADR.
