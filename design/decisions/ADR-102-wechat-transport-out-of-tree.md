# ADR-102 — The WeChat transport moves out of the kernel

- Status: accepted (2026-12-02)
- Related: [ADR-100](ADR-100-extension-channels.md) (extension hosts contribute channel adapters),
  [ADR-101](ADR-101-lark-transport-out-of-tree.md) (the first transport moved, and the pattern
  this one follows), [ADR-018](ADR-018-wechat-ilink-channel.md) (the channel this moves),
  [ADR-026](ADR-026-wechat-context-token-state.md) (the reply-token state file that moves with it),
  [CHANNEL-WECHAT.md](../CHANNEL-WECHAT.md) (the normative contract, unchanged),
  [DESIGN §4](../DESIGN.md) (the bundle and its channels), [DESIGN §6](../DESIGN.md) (the
  composition root), [SPEC §5](../../docs/SPEC.md) (scope)

## Context

ADR-100 put channel contributions in the extension host, and ADR-101 proved a real platform
transport can leave the kernel without moving a byte of channel semantics. The WeChat iLink
transport is the next and larger candidate: it is a full vertical slice — an adapter, a protocol
module, a credential file format, a reply-token state file, a QR login flow with its own CLI verb
— and almost none of that is kernel semantics. What the kernel must keep is what every channel
shares: admission, the dedupe key, the honest `channel/delivered` receipt, the outbox, routing,
speak-rules and the untrusted set.

Unlike Lark, WeChat also owns a *login command* in the kernel binary (`kian wechat login`). That
is the part that makes this move more than a copy: the QR flow is transport behavior, so it leaves
with the transport, and the kernel binary stops carrying a channel-specific subcommand.

## Decision

1. **The transport crate leaves the kernel.** `crates/kian-superagent/src/wechat.rs` and its
   `wechat/` submodules (`protocol`, `context_state`, `credentials`, `login`) become
   `crates/kian-ext-wechat` in the `kian-ext` workspace, along with the adapter's integration
   tests (`kian-ext-wechat/tests/wechat_channel.rs`). The crate depends on `kian-abi` only and
   stamps `User-Agent: kian-ext/<version>` on every request; the kernel's in-tree clients keep
   `kian/<version>`.

2. **The kernel keeps the semantics.** Admission, the channel dedupe key
   (`chan:<channel>:<event_id>`), the `channel/delivered` receipt, the outbox projection,
   routing, speak-rules and the forced-untrusted provenance marker do not move. The transport
   still reports through the same seam (`ChannelAdapter::subscribe`/`send`), and its failures
   remain honest seam errors: an admission is still an ordinary admitted input.

3. **The QR login flow moves to the extension host.** `kian wechat login` becomes
   `kian-ext-host wechat login`. Flags (`--config`, `--channel`, `--json`), the state machine,
   the exit codes, the "no token on stdout" rule and the `0600` credential file shape are
   unchanged; only the binary that carries the command changes. The kernel binary loses
   `crates/kian-cli/src/wechat_login.rs` and its `wechat` subcommand.

4. **`type: wechat` is no longer a kernel-known type.** It is host-claimed: the kernel stops
   compiling `WechatChannelSection`, stops presence-locking the `wechat:` block and stops
   validating it. The block is carried as the flattened extension value ADR-100 introduced, and
   `kian-ext-wechat` parses it into the same runtime config the kernel used to build
   (`WechatSection::to_runtime`). Credentials stay where ADR-018 put them — a QR-issued token in
   the explicit `0600` credential file, the one deliberate deviation from env-only secrets — and
   the reply-token state file (`context_state_file`, ADR-026) moves with the crate.

5. **The kernel binary refuses a `type: wechat` channel without a host.** The kernel's
   `KNOWN_CHANNEL_TYPES` shrinks to its in-tree adapters (`mock-im`, `timer`, `github`,
   `imessage`); an unknown type is claimed by a contributed adapter or assembly fails closed. So
   a config that declares a WeChat channel no longer starts under the kernel binary: assembly
   refuses it as an unclaimed type, and the legitimate serve path is the host. Fail-closed, never a
   silent fallback to some other channel.

6. **Job delivery-target validation weakens for extension channels.** The kernel's WeChat-specific
   target arm (`{"user_id": ...}`) is deleted; an extension channel target is validated as a
   non-empty object or string, exactly as ADR-101 decision 6 already defines for Lark. The
   concrete target shape is the transport's contract: the adapter still enforces its `topics`
   allowlist on send, so an invalid target fails as an honest `DeliveryFailed`, never a send to an
   unapproved user. This is a documentation-visible weakening of *pre-flight* validation, not of
   the runtime guarantee.

7. **The kernel's host-level e2e suite moves with the transport.** `crates/kian-cli/tests/wechat_cli.rs`
   becomes `kian-ext-host/tests/wechat_cli.rs`, booting the host binary (`kian-ext-host serve` /
   `kian-ext-host wechat login`) against the same scripted iLink mock and the same sqlite store.
   The L2 legs therefore prove the *host assembly*, which is the new production shape: boot
   refusal without a credential file, mounting the channel and polling, the QR login flow and its
   `0600` file, the machine-readable JSON mode, one inbound → exactly one admission across replay
   and restart, the exact `sendmessage` payload, and a channel failure leaving session state
   untouched.

## Consequences

- The kernel loses roughly 3,000 lines of transport plus ~1,600 lines of its WeChat e2e suite, one
  config section, one CLI verb and one set of assembly fields; the extension host gains the
  transport crate. No wire method, event kind, session byte or metric key changes.
- `kian serve` (the kernel binary) can no longer serve a `type: wechat` channel; installing the
  capability now means running the host binary. That is the intended trade: policy and edge leave,
  kernel semantics stay.
- `CHANNEL-WECHAT.md` remains normative and is unchanged in substance; its ownership line and
  command examples move to the out-of-tree crate and the host binary. The `wechat:` block's
  grammar remains documented there, because the contract is a platform contract, not a kernel
  crate detail.
- A future transport follows the same path; nothing about this decision is WeChat-specific except
  the login command, which is the general shape for any channel with an interactive credential
  flow.

## Rejected alternatives

- **New wire methods for channel transport.** Rejected for the same reason as ADR-100/101: the
  wire is the control plane, and asking an external process to append receipts would turn a frozen
  API into a distributed execution protocol.
- **Keep the adapter in the kernel and move only the login CLI.** The login flow is small, but it
  is only meaningful next to the transport, and keeping both would leave the kernel carrying the
  channel it is trying to shed.
- **Move it as a standalone process over loopback HTTP (the iMessage bridge shape).** Rejected:
  that shape exists because iMessage has no API and needs a macOS-side daemon. The WeChat
  transport is ordinary outbound HTTP and fits the adapter seam without a new ABI.
- **Pure deletion.** The transport is best-effort but live-proven (ADR-018's L3 run); deleting it
  would remove a working capability to win a line count, which is not the goal.
- **Env-var credentials.** The QR-issued token rotates by re-login; a deployment-time env var is
  stale by construction. The ADR-018 deviation stands.

## Verification

- Kernel: `cargo check --workspace --all-targets`, `cargo fmt --all -- --check`,
  `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace
  -- --test-threads=1`, and `cargo test -p kian-cli --test docs_map` (ADR series, crate map,
  links, SPEC capability table).
- Extension workspace: `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets --
  -D warnings`, `cargo test --workspace`.
- The moved suites: `kian-ext-wechat` unit + adapter integration tests, `kian-ext-host`
  `tests/wechat_cli.rs` (9 L2/e2e cases, real host binary + scripted iLink mock + sqlite).

## Unverified

- The L3 live leg (a real QR scan and a real round trip) was not re-run after the move; the
  recorded 2026-11-08 live run stays the evidence, and the `#[ignore]`-gated live smoke now lives
  in `kian-ext-wechat`.
- The host binary had not served a real WeChat deployment before this change; the boot/refusal/
  reply path is covered at L2 against the mock, not against Tencent's live API.
