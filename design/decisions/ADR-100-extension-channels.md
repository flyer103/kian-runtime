# ADR-100 — Extension hosts contribute channel adapters

- Status: accepted (2026-12-02)
- Related: [ADR-098](ADR-098-extension-host-composition-root.md) (the extension host as a
  composition root), [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md) (the extension
  contract in the narrow waist), [ADR-042](ADR-042-imessage-channel.md) (the iMessage channel),
  [DESIGN §6](../DESIGN.md) (the composition root), [DESIGN §4](../DESIGN.md) (the super-agent
  bundle and its channels), [SPEC §5](../../docs/SPEC.md) (scope)

## Context

ADR-098 gave an out-of-tree binary a composition root: it links the assembly crate, contributes
tool providers before the tool slot is built, and serves. The next capability class to leave the
kernel is a channel *transport* — the per-platform code that subscribes to a platform's events and
delivers replies. Four transports are compiled into the `kian-superagent` bundle today (Lark,
GitHub, WeChat, iMessage), and the only part the kernel owns is the seam:

```rust
pub trait ChannelAdapter: Send + Sync {
    fn subscribe(&self) -> BoxStream<'static, ChannelEvent>;
    fn send(&self, out: ChannelDelivery) -> BoxFuture<'static, Result<SendReceipt, ChannelError>>;
    fn supports_delivery_idempotency(&self) -> bool { false }
    fn supports_media(&self, _media_type: &str) -> bool { false }
}
```

Three carriers were considered:

1. **New wire methods** (a delivery intent, a receipt append, a job-run admission) so a separate
   process could act as a transport. Rejected: it turns the frozen wire into a distributed
   execution protocol, and the honest-receipt path (`channel/delivered`) is append-only truth the
   kernel owns — an external process cannot append it without becoming an execution surface.
2. **A plugin.** A plugin contributes typed `Ctx` services; it cannot add a channel adapter to the
   registry, and the bundle's adapter construction happens inside the bundle assembly.
3. **Host contribution.** The out-of-tree binary links the assembly crate and hands adapters over
   at assembly time. Out of tree is not out of process: the adapter trait is a library seam with
   streams and futures, and the host runs in the kernel's process with the kernel's store handle,
   so admission, dedupe, receipts, outbox and routing are byte-identical to an in-tree adapter.

## Decision

1. **The host contributes adapters before the super-agent runtime is assembled.**
   `crates/kian-cli/src/host.rs` grows:

   ```rust
   pub struct ChannelContribution {
       pub adapters: BTreeMap<String, Arc<dyn ChannelAdapter>>,
       pub trusted: BTreeSet<String>,
       pub voice: BTreeSet<String>,
   }
   ```

   and a defaulted `fn channels(&self, config: &ServeConfig) -> Result<ChannelContribution,
   ServeError>` returning an empty contribution. The kernel host contributes none.

2. **An unknown `type:` is a host-claimed extension channel, and its section is opaque.**
   `ChannelConfig` loses `deny_unknown_fields` and gains a flattened `extension:
   BTreeMap<String, serde_yaml::Value>` carrying the block named after the unknown type. A known
   type still accepts only its documented section (an unknown key is a load error) and keeps its
   presence-lock and capability validation. The kernel does not interpret an extension block.

3. **Assembly is fail-closed in every direction.** `claim_host_channels` runs once the super-agent
   section is in hand: a declared extension type with no contributed adapter refuses startup (the
   kernel binary therefore still refuses any extension channel type); a host that contributes
   adapters without a `superagent:` section refuses startup; a host may not shadow an in-tree type;
   and a contributed adapter must be declared in `superagent.channels`, so routing, consumers and
   the untrusted set always have a configured name to hang on.

4. **A contributed adapter rides the existing kernel path unchanged.** It is registered into the
   same `BTreeMap<String, Arc<dyn ChannelAdapter>>`, consumed by the same subscription consumer
   spawn, acknowledged through the same `channel/delivered` + `tool/result` appends, and redriven by
   the same outbox projection. The adapter keeps owning its own cursor and dedupe identity
   (`event_id`), exactly as the in-tree transports do.

5. **Untrusted by default; voice by opt-in.** A contributed channel is added to the untrusted set
   unless the host asserts it in `trusted` (prompt-injection hygiene: a transport that leaves the
   repository does not silently gain trusted provenance). A name in `voice` is wrapped behind the
   kernel's voice edge exactly like an in-tree adapter when a media edge is assembled; without one,
   the kernel warns and the channel keeps its text path.

6. **No wire, event or session change.** `ChannelContribution` is a library seam. The wire stays
   additive-only and untouched, no event kind is added, and no session's bytes change.

## Consequences

- A config with an unknown channel type now loads and fails at *assembly* instead of at load. The
  kernel binary still refuses it at startup, with an error naming the type and the missing host.
- The host is compiled into the same process and shares the kernel's compile of `kian-core`;
  `ChannelAdapter` is a library trait, so a transport cannot be moved to a separate *process*
  without a new wire method (not in this decision).
- The transport crate depends on `kian-abi` only (the seam trait is re-exported there); the host
  binary remains the one composition root allowed to depend on the assembly crate.
- Removal of the in-tree transports becomes additive-only: each one can leave in its own change,
  and the kernel's channel semantics do not move with it.
- `ChannelConfig` no longer uses `deny_unknown_fields`; the known-type unknown-key guard replaces
  it at the field level, so a typo inside a known section is still a load error.

## Rejected alternatives

- **New wire methods for delivery intents and receipts.** Rejected: the receipt is an append to
  session truth, so an external sender would need an execution surface — the same objection
  ADR-098 recorded — and every extension-only method becomes a permanent wire contract.
- **A plugin that carries adapters.** Rejected: the plugin registry contributes `Ctx` services,
  not registrations into the bundle's channel registry, and the adapter construction is inside the
  bundle assembly.
- **Keep `deny_unknown_fields` and a separate `extension_channels:` map.** Rejected: it duplicates
  the channel declaration surface and leaves routing names and adapter names able to drift apart.
- **Treat contributed channels as trusted.** Rejected: trust is a property of the deployment, not
  of the binary's location; the safe default is untrusted and the host opts in explicitly.

## Verification

- `crates/kian-cli/tests/extension_host.rs` (L2): a host that contributes a `probe-channel` adapter
  boots a config declaring `type: probe-transport` (unknown to the kernel), and the kernel host
  refuses the same config; an undeclared contributed adapter is refused; the probe's `subscribe`
  counter proves the kernel's consumer spawn subscribed to the host adapter.
- `crates/kian-cli/src/config.rs` unit tests: an unknown type plus its block parses and survives
  validation; a known type with an unknown key is still refused.
- `cargo check --workspace --all-targets`, `cargo fmt --all -- --check`,
  `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace --
  --test-threads=1`, `cargo test -p kian-cli --test docs_map`.

## Limits and unverified items

- No transport has moved yet in this change: the seam landed with a probe only. The first real
  consumer (the Lark adapter, then GitHub, WeChat and iMessage) lands as its own change in the
  `kian-ext` workspace.
- `kian wechat login`, `kian imessage check` and the GitHub webhook receiver stay in the kernel
  until their transports move; a host-contributed transport that needs a CLI verb or an HTTP route
  needs the corresponding contribution point (a later phase).
- Voice wrapping is asserted at assembly only; a live voice turn through a contributed adapter is
  unverified.
- Attachment delivery for a contributed adapter is the in-process `ChannelAttachment` bytes; the
  wire has no upload/download endpoint, so an out-of-process transport stays out of scope.