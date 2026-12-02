# ADR-103: Move the iMessage transport out of the kernel

Status: accepted (2026-12-02). Extends ADR-097 (extension contract), ADR-099 (the macOS bridge
out of tree), ADR-100 (extension-contributed channels) and ADR-101/ADR-102 (the lark and WeChat
transports out of tree).

## Context

The iMessage channel was the last real channel transport implemented inside a kernel crate:
`kian-superagent::imessage` plus the `kian-cli` config section, assembly and the
`kian imessage check` verb. ADR-099 already moved the Mac-side bridge to the `kian-ext`
workspace; the transport half stayed behind for no reason other than landing order.

Hard constraint 10 (narrow waist) says the core crates and the seam traits carry no channel code,
and ADR-100 says a transport is an extension-host contribution. A transport that speaks a
specific HTTP ABI, normalizes a specific handle grammar and implements a specific delivery-key
derivation has no reason to live in `kian-superagent`; every gate it pulls in is billed to the
kernel while the semantics that are core (admission, deduplication, receipts, outbox, routing,
trust marking) stay in the kernel either way.

## Decision

1. **The transport moves to `kian-ext-imessage`**, a crate in the `kian-ext` workspace that
   depends on `kian-abi` only. It owns `ImessageChannel`, the bridge ABI client, handle
   normalization, the delivery-key derivation and the `to_runtime` config projection. The
   kernel crate `kian-superagent` keeps no iMessage code, tests or re-exports.
2. **The `imessage:` config block becomes host-owned opaque data.** `ImessageSection`
   (`bridge_url`, `topics`, `service`, the three timeouts, `max_send_chars`, `attachments`,
   `voice`, `deny_unknown_fields`) lives in `kian-ext-imessage`. The kernel's `ChannelConfig`
   validates only the generic shape — a non-empty `type`, unique names, and every
   cross-reference by channel name — and treats an unknown type as extension-claimed. The host
   parses `channel.extension["imessage"]` and refuses startup with an honest message when the
   block is missing or malformed.
3. **The answer surface is declared through the seam, not through a transport list.**
   `ChannelContribution` gains `answer_types: BTreeSet<String>`; the kernel checks
   `superagent.confirm_answers` against its own in-tree types (today `mock-im`) and accepts an
   extension type only when the host declares it answer-capable. A channel that can answer
   without declaring it fails closed at assembly.
4. **The bridge token stays env-only.** `KIAN_IMESSAGE_BRIDGE_TOKEN` is read by the extension
   host at assembly; `secret_env_names()` names it so the kernel's redactor scrubs it from logs
   exactly as before. It never enters `kian.yaml`.
5. **The preflight moves to the host CLI.** `kian-ext-host imessage check` keeps the contract of
   CHANNEL-IMESSAGE §7.1 (read-only, never sends, never prints the token, one JSON object with
   `--json`, non-zero exit on a failed gate). The kernel CLI loses the verb.
6. **The kernel keeps every semantic half.** Admission (`chan:<channel>:<event_id>`),
   deduplication, `channel/delivered` receipts, the outbox re-drive, routing/`untrusted`
   marking, the confirmation answer gate and the trust boundary are unchanged. No event kind,
   JSON-RPC method, store schema or migration is added or removed by this move.
7. **Observability follows the transport.** The `superagent.channels.imessage.<name>` pause
   projection leaves `/metrics`: a paused loop is no longer a kernel adapter, so the kernel must
   not publish a projection it cannot honestly derive. This is a breaking observable surface;
   the paused state remains visible in the transport's own logs and in the channel's audit
   evidence. The metrics table is updated in the same change.
8. **Job deliver targets are validated generically for extension channels.** The kernel's typed
   `{handle: string}` validation for `channel: imessage` is replaced by the generic
   string/object check every extension channel gets; the host validates the concrete target
   shape at delivery time. A target that names an unknown channel still fails at config
   resolution.

## Rejected alternatives

- **Keep one real adapter in the kernel as evidence.** It did not buy the kernel anything: the
  seam, the event kinds and the tests that matter were already transport-neutral, and the
  adapter's presence only made the kernel's dependency surface and gate time larger.
- **Add wire methods for transport events instead of a host seam.** The kernel is one process by
  design; making delivery intents and receipts distributed would trade a local seam for a remote
  protocol and grow the frozen surface (API-CONTRACT §9).
- **Keep a typed `imessage:` section in `kian-cli` for better error messages.** Every transport
  would then need its own typed section in the kernel, recreating the coupling this move removes.
  The host parses the section at assembly and the error is equally actionable.

## Consequences

- The kernel crate map no longer names iMessage; `kian-superagent` carries `github` and the mock
  channel. The kernel gates and test time shrink by the transport and its L2 suite.
- Three user-visible deltas, all documented: the CLI verb moved to `kian-ext-host`, the
  `imessage:` block is parsed by the host (an unknown key inside it is refused by the host, at
  boot, not by kernel config validation), and the `channels.imessage.*` metrics projection is
  gone.
- Without the extension host the `type: imessage` entry is inert, and the kernel refuses to boot
  with a channel type no host claims — the binary and the host ship together, the same contract
  as every other extension-contributed channel (ADR-100).
- A future transport (a hosted Mac, a different bridge) needs only the `ChannelAdapter` seam and
  the section format; the kernel changes not at all.

## Verification

- Kernel: `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`,
  `cargo test --workspace -- --test-threads=1`, `cargo test -p kian-cli --test docs_map`.
- kian-ext: `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`,
  `cargo test --workspace`.
- The five L2/e2e cases from the kernel suite are ported to `kian-ext-host/tests/imessage_cli.rs`
  and run against the real `kian-ext-host serve` binary (admission exactly once across replay and
  restart, incarnation-scoped dedupe, multi-attachment settling, missing-token refusal, the
  preflight). The kernel keeps channel semantics coverage through the mock channel.

## Unverified

- No new live Mac L3 run: the transport's protocol behavior is unchanged (only placement and
  config parsing moved), so the recorded 2026-11-20 L3 evidence still describes the adapter's
  contract. A rebuild-and-rerun on the owner's Mac is the acceptance for the moved crate.
- No soak run of the host binary under restart; the loopback bridge and the store are unchanged,
  and the ported L2 restart case exercises the durable dedupe guard.
