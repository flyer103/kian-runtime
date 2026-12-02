# ADR-104: Move the client-side media tools out of the kernel

Status: Accepted (P1, out-of-tree extension host)
Date: 2026-12-02
Extends: [ADR-061](ADR-061-client-side-media-tools.md) (the media tools),
[ADR-098](ADR-098-extension-host-composition-root.md) (the extension host),
[ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md) (the ``kian-abi`` facade).
Supersedes: nothing.

## Context

ADR-061 added three client-side media tools — ``image_ocr``, ``audio_transcribe`` and
``speech_synthesize`` — as an ordinary ``ToolProvider`` in a bundle crate, ``kian-media``, with every
input and output byte riding the artifact store. ADR-098 then made the composition root an
out-of-tree *host*: ``Server::from_config_with(config, Arc<dyn ExtensionHost>)`` accepts contributed
tool providers before the single tool slot is built. The web tools were the first capability to
take that path; the channel transports followed through ``ExtensionHost::channels``.

The media provider could not ride ``tools()``, which answers that question by construction: the
provider needs the content-addressed artifact store, and the assembly builds that store *after*
the tool slot is assembled (the slot feeds tools; the artifact store needs the store handle and
the retention config). A media provider returned from ``tools()`` would have to hold a store it
cannot yet be given.

Keeping the provider in the kernel was the status quo, and it meant the kernel binary carried an
HTTP client for one vendor's media API, a config schema with boot validation, and the provider
tests — exactly the surface the extension host exists to peel off the kernel
([ADR-098](ADR-098-extension-host-composition-root.md), narrow waist).

## Decision

1. **The three tools move to ``kian-ext-media``.** The crate depends on ``kian-abi`` for the seam
   types and on ``kian-store`` for ``ArtifactStore``; it owns the HTTP client, the request/response
   shapes, the failure mapping and the wiremock contract tests. It exposes
   ``MediaTools`` / ``MediaToolsConfig`` exactly as the kernel crate did, so its tests and
   behavior are the same tests and behavior.

2. **``media:`` becomes opaque host configuration.** The kernel keeps
   ``pub media: Option<serde_yaml::Value>`` — presence only. Two kernel behaviors still read
   presence and nothing else: the shaping check that refuses a vision target without a media
   section, and the channel-edge assembly that builds the media edge only when the block is
   present. The kernel no longer parses a field, validates a URL, reads a key or names a
   supported synthesis container.

3. **A dedicated contribution point: ``ExtensionHost::media``.** The host receives the assembled
   ``Arc<kian_store::ArtifactStore>`` and returns ``Option<Arc<dyn ToolProvider>>``; the default
   contributes nothing. The assembly calls it after the artifact store exists, folds the returned
   provider into the bundle tool list, and writes each schema name into that process's
   runtime-only mounted list, so a contributed media tool is callable exactly when a host
   supplied it. The provider is then handed to the same ``MediaEdge`` / voice-edge constructors a
   kernel provider was.

4. **The edges depend on the seam, not the provider.** ``MediaEdge`` and the voice decorator hold
   ``Arc<dyn ToolProvider>`` and call ``invoke(ToolCall)``; they never touch a media-specific API.
   The two helpers they do need in-process — base64 encode/decode and the default image/audio
   media types — move to a kernel-local ``media_wire`` module. That is what makes the extraction
   mechanical: the edges keep their semantics, and their tests drive a scripted provider stub
   instead of an HTTP mock, because the HTTP contract now lives with ``kian-ext-media``.

5. **Fail-closed stays, on the host side.** ``kian-ext-media::MediaSection`` denies unknown keys,
   requires ``artifacts:`` (the store must exist), and reads the key named by
   ``api_key_env`` once; a missing key, a malformed block or a missing artifact store refuses
   host startup. An absent block contributes nothing and the mounted tool list stays
   byte-identical. The kernel assembly applies the same rule to itself: a ``media:`` block with no
   contributed provider — or with no ``artifacts:`` store for that provider to write to — refuses
   assembly rather than silently serving without the channel edge the block promised. The kernel
   binary therefore never accepts a ``media:`` block it cannot honor.

6. **The ``kian-media`` crate and its workspace membership are deleted.** ``kian artifacts put``
   stays in the kernel: it is the operator ingest path into the store, not a provider
   capability.

7. **No event, wire, store or metrics change.** No event kind is added, no wire method changes,
   no schema or migration changes, and no ``/metrics`` key moves: the media provider never
   published metrics, and the media edge's inputs are the same event payloads as before.

## Rejected

- **Keep the provider in the kernel.** It is the status quo, and it keeps a vendor HTTP client,
  its config validation and its boot refusals inside the binary that is supposed to be the
  durable-execution kernel. The extension host exists to move exactly that.
- **Return media from ``tools()``.** The store does not exist at that point; making the tool slot
  build before the store would invert the assembly order for every capability, and a provider
  that cannot read its blobs is not a provider. A dedicated point that receives the store is the
  honest shape.
- **Give the host a generic ``resources()`` hook instead of a media-specific point.** The only
  kernel-built resource a capability needs today is the artifact store; a generic resource bag
  would be speculative surface with no second consumer.
- **Delete the media edge together with the provider.** ADR-061/062 semantics — the envelope
  rewrite, the transcript markers, the honest per-item errors, the outbox replay — are kernel
  behavior over channel payloads. Only the HTTP provider left.

## Consequences

- ``kian.yaml`` keeps the same ``media:`` syntax; only a host that supplies the provider mounts
  the tools. The ``kian`` binary refuses a ``media:`` block at assembly (it ships no provider and
  ships no silent degradation), so a deployment that relied on the kernel binary for media tools
  must run ``kian-ext-host serve``.
- The block's grammar (including its defaults and refusals) now lives in ``kian-ext-media`` and
  changes with it, not with the kernel's config version.
- The kernel keeps the media edge, the voice path, ``artifacts put``, the artifact store and the
  shaping presence check; none of them gained a media-specific dependency.
- A contributed provider's schema names are runtime-only: they are not part of a session's
  persisted state, and a host that stops mounting them changes the tool list of new requests
  without rewriting history.

## Verification

- Kernel gates: ``cargo fmt --all -- --check``, ``cargo clippy --workspace --all-targets -- -D
  warnings``, ``cargo test --workspace -- --test-threads=1`` and
  ``cargo test -p kian-cli --test docs_map``.
- Extension gates: ``cargo fmt --all -- --check``, ``cargo clippy --workspace --all-targets -- -D
  warnings`` and ``cargo test --workspace`` in the ``kian-ext`` checkout.
- L2: ``kian-ext-media`` keeps the wiremock contract tests (argument validation, missing or
  oversize artifact refused before any request, 403/429/transport honesty, the synthesized blob
  stored and returned by reference) and gains section-parsing tests. The ``kian-ext-host``
  tests assert that an absent block contributes nothing, a valid block contributes exactly the
  three schema names and puts its key in the redactor, a missing key refuses startup and a
  malformed block refuses startup. The kernel's ``media_edge`` / ``voice_edge`` tests drive a
  scripted ``ToolProvider`` so the edge semantics stay covered without an HTTP client in the
  kernel.

## Unverified

- No live L3 call against the DeepSeek media HTTP API is made by either repository's gates; the
  provider contract is covered at L2 against a wiremock server.
- No host restart or soak with ``media:`` configured; the assembly path is covered by unit tests,
  not by a long-running serve process.
- No migration test for a config written for the kernel binary being read by the host beyond the
  opaque-presence behavior: the block is byte-identical, but its validation moved, so a block
  that the kernel accepted as opaque is only rejected at host assembly.
