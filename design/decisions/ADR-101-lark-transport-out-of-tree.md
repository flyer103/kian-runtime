# ADR-101 — The Lark transport moves out of the kernel

- Status: accepted (2026-12-02)
- Related: [ADR-100](ADR-100-extension-channels.md) (extension hosts contribute channel adapters),
  [ADR-099](ADR-099-imessage-bridge-out-of-tree.md) (the
  iMessage bridge, the first transport-shaped out-of-tree component), [ADR-042](ADR-042-imessage-channel.md),
  [DESIGN §4](../DESIGN.md) (the super-agent bundle and its channels), [DESIGN §6](../DESIGN.md)
  (the composition root), [CHANNEL-WECHAT.md](../CHANNEL-WECHAT.md) (the same seam, an in-tree
  channel), [SPEC §5](../../docs/SPEC.md) (scope)

## Context

ADR-100 gave an extension host a way to contribute a `ChannelAdapter` at assembly time, with the
kernel keeping admission, dedupe, the honest `channel/delivered` receipt, the outbox and routing.
The first production transport to leave is the Feishu/Lark one: it is the oldest real adapter, has
no kernel-side dependency beyond the seam and one pure cursor helper, and its credentials are
already env-only. Moving it is the smallest proof that a *real* platform transport can live out of
tree without moving a byte of kernel semantics.

Three carriers were available, and two of them were rejected in ADR-100 for the same reasons they
are rejected here: new wire methods make the frozen wire a distributed execution protocol by
asking an external process to append receipts; a plugin contributes typed `Ctx` services, not
entries in the bundle's channel registry. The remaining carrier is host contribution.

## Decision

1. **The transport crate leaves the kernel.** `crates/kian-superagent/src/lark.rs` becomes
   `crates/kian-ext-lark` in the `kian-ext` workspace. It depends on `kian-abi` only (the seam
   traits are re-exported there) and stamps `User-Agent: kian-ext/<version>` on every request; the
   kernel's in-tree clients keep `kian/<version>`. Its adapter-level integration tests move with it
   (`kian-ext-lark/tests/lark_channel.rs`), because they exercise the transport, not the bundle.

2. **The kernel keeps the semantics, not the transport.** Nothing about admission, the channel
   dedupe key (`chan:<channel>:<event_id>`), `channel/delivered`, the outbox, routing, speak-rules
   or the untrusted set moves. The one kernel-side helper the transport used is a pure payload
   cursor read (`kian_superagent::intake::payload_message_cursor`), because the intake projection
   derives the source read position from the admitted event, not from the adapter.

3. **The kernel ships a generic transport-free intake.** `kian-superagent` keeps a generic
   `SourceCursor` derivation over the adapter payload; it no longer names a platform. The
   `lark::payload_message_cursor` symbol is gone from the bundle's public surface.

4. **`type: lark` stays a known channel type; its section becomes opaque extension config.** The
   kernel stops compiling a `LarkChannelSection`, stops presence-locking the `lark:` block and
   stops validating it. The block is carried as the flattened extension value ADR-100 introduced
   and parsed by the host, which owns the transport's config grammar (`topics`, `poll_interval_ms`,
   `api_base`). The kernel still validates the channel *name*, routing shape and trust defaults.

5. **Credentials stay env-only and are declared for redaction.** The host reads
   `KIAN_LARK_APP_ID` / `KIAN_LARK_APP_SECRET`, fails assembly when either is absent or blank, and
   reports both names through the new defaulted `ExtensionHost::secret_env_names`, so the
   assembly's known-value redactor covers a contributed transport's secrets exactly as it covers
   an in-tree channel's. A host that contributes nothing returns an empty list and the kernel's
   redactor input is byte-identical.

6. **Config-load validation of a delivery target degrades for extension channels.**
   `validate_channel_target` no longer knows the `lark` type or its topic shape: an extension
   channel target is checked only as a non-empty object/string. The host that owns the transport
   owns the deeper check. This is a deliberate, documented loss of load-time precision for
   out-of-tree channels; in-tree types keep their presence-locked validation.

7. **No wire, event or session change.** The wire stays additive-only and untouched; no event kind
   is added; a session's bytes are unchanged whether the transport is built in or contributed.

## Consequences

- The kernel binary no longer boots a `lark:` channel: with `type: lark` declared and no
  contributing host, assembly refuses startup (ADR-100 rule 3). Running the lark transport means
  running the extension host's binary.
- `kian-superagent` loses ~886 lines of transport code and its lark adapter suite (~814 lines of
  kernel integration tests); `kian-imessage-bridge` remains the precedent for a component that
  links no kian crate at all, while `kian-ext-lark` proves the ABI-only crate shape for a
  host-contributed transport.
- The kernel's channel coverage tests no longer exercise a real HTTP platform; the generic path is
  still covered by the mock channel and the extension-host probes, and the Feishu HTTP mapping is
  covered in `kian-ext-lark` against its own mock server.
- The extension host now assembles channels too; its failure modes are host-side and fail closed:
  a `lark` entry without a `lark:` block, or with missing credentials, refuses startup with an
  error naming the channel.
- [ADR-013](ADR-013-thread-intake-projection.md) names the old `lark::payload_message_cursor`
  helper; that mention is historical and stays as written (ADRs are append-only) — the live
  symbol is `kian_superagent::intake::payload_message_cursor`.
- A future transport (WeChat, GitHub, iMessage) can leave the same way without another kernel
  seam change; the remaining kernel coupling per transport is its typed config section and its
  CLI verbs, both of which move with the transport.

## Rejected alternatives

- **Keep the lark transport as the kernel's reference adapter.** Rejected: it is the largest
  remaining per-platform code in the bundle, and "reference" is not a semantic role — the seam is
  the reference, and the mock channel is the neutral test transport.
- **New wire methods so lark can run as a separate process.** Rejected for the reasons ADR-100
  recorded: the receipt is an append to session truth, so an external sender would need an
  execution surface, and every extension-only method becomes a permanent wire contract.
- **Keep `LarkChannelSection` in the kernel and have the host reuse it.** Rejected: the kernel
  would keep interpreting the platform's config grammar, and the transport's config and its
  parser would live in different repositories and versions.
- **Delete the transport instead of moving it.** Rejected: the capability is landed and
  documented; deletion would be a scope regression, not an extraction.

## Verification

- `kian` (branch `refactor/kian-ext-p0`): `cargo check --workspace --all-targets`, `cargo fmt
  --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test
  --workspace -- --test-threads=1`, and `cargo test -p kian-cli --test docs_map` all green; the
  new `kian-superagent` unit test pins the generic cursor helper; the extension-host L2 tests
  still prove a contributed channel boots and a kernel-only binary refuses it.
- `kian-ext`: `cargo fmt --check`, `cargo clippy --workspace --all-targets -- -D warnings`,
  `cargo test --workspace`; `kian-ext-lark` carries the 7 unit tests and the 7 adapter integration
  tests that were the kernel's, and `kian-ext-host` has 4 channel-assembly tests (one adapter per
  channel, missing section, missing credentials, no superagent bundle).
- **Unverified:** the live Feishu round trip was not re-run after the extraction (it needs a real
  app id/secret and a chat); the `#[ignore]` live smoke moved with the tests and remains
  env-gated, so CI exercises only the mock-server path.