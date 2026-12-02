# ADR-098 — The extension host is a composition root, and the first capability leaves the kernel

- Status: accepted (2026-12-02, operator gate approved)
- Related: [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md) (the extension contract in
  the narrow waist), [ADR-057](ADR-057-client-side-web-tools.md) (the web tools),
  [ADR-004](ADR-004-cordis-inspired-plugin.md) (plugin runtime),
  [DESIGN §6](../DESIGN.md) (dependency shape), [DESIGN §7](../DESIGN.md) (crate map),
  [SPEC §5](../../docs/SPEC.md) (scope)

## Context

ADR-097 gave out-of-tree code a place to depend on — `kian-abi`, the narrow waist plus the frozen
wire — and moved the hook port contract into `kian-core`. It did not answer how an out-of-tree
*capability* is installed in a running kernel: a tool provider today, a channel, a scheduler or a
loop driver later. Three carriers were examined.

1. **Wire-only.** New RPC methods so an external process could submit tool results or deliveries.
   Rejected: it turns the frozen wire into a distributed execution protocol and duplicates
   semantics the drain already owns (tool ownership, `expectedSeq`, persist-what-you-send). The wire
   is additive-only, so every method added for one extension is a permanent contract for all.
2. **A plugin.** `Plugin::apply` can contribute typed `Ctx` services and nothing else: it cannot add
   a second `ToolProvider` (the slot is single and folded at construction), cannot add an HTTP route
   (routes mount after activation), cannot spawn a background service with a shutdown token, and
   there is no `impl Plugin for Box<dyn Plugin>` for a host-supplied list. A plugin is a registry
   contribution, not a composition root.
3. **An extension host.** The out-of-tree binary links the assembly crate as a library, contributes
   before the tool slot is built, and owns `main`/`serve`.

Putting the host trait in `kian-abi` was also examined and rejected: `crates/kian-abi/tests/extension_surface.rs`
pins that facade's dependency set to exactly `kian-core` + `kian-sdk`, and a host trait that names
the assembly's `ServeConfig`/`ServeError` would drag the whole workspace stack in.

The first capability to leave is the one that is already `ToolProvider`-only, `kian-abi`-clean and
single-consumer: the client-side web tools of ADR-057 (`kian-web`, 648 lines, mounted by one
assembly block). It is the smallest end-to-end proof of the seam, and its config block already has
the retired shape the host will own.

## Decision

1. **`ExtensionHost` is the composition-root seam**, in `crates/kian-cli/src/host.rs`:

   ```rust
   pub trait ExtensionHost: Send + Sync + 'static {
       fn name(&self) -> &str { "kernel" }
       fn tools(&self, config: &ServeConfig)
           -> Result<Vec<Arc<dyn ToolProvider>>, ServeError> { Ok(Vec::new()) }
   }
   ```

   `Server::from_config(config)` becomes `from_config_with(config, Arc::new(KernelHost))`;
   `from_config_with` calls the host before the provider/plugin assembly, derives the runtime-only
   mounted list (`extension_tools`) from the contributed schemas, and folds the same providers into
   the single `ToolProvider` slot. The assembly order across providers stays fixed (artifact tools,
   host tools, media tools), so a config without an extension produces byte-identical requests.

2. **The kernel config grows exactly one opaque field.** `ServeConfig.extensions:
   BTreeMap<String, serde_yaml::Value>` — a non-blank name mapped to a host-owned body. The kernel
   keeps `deny_unknown_fields` and no per-extension config schema lives in it; the retired
   top-level `web:` key is therefore refused at load. `extension_tools` is `#[serde(skip)]` runtime
   state, never read from YAML.

3. **The web tools leave the kernel.** `kian-web` leaves the workspace. The sibling `kian-ext`
   workspace ships `kian-ext-web` (the same `ToolProvider` code, now over `kian_abi::seams`) and
   `kian-ext-host` (the composition-root binary): the former parses `extensions.web:` with the
   retired block's fields and validates it fail-closed, the latter passes itself to
   `from_config_with`. The kernel's `kian` binary mounts neither `web_search` nor `web_fetch`.

4. **One-way dependency rule, with one named exception.** A capability crate depends on `kian-abi`
   and on no other kian crate. The host binary is the composition root: it may depend on the
   assembly crate (`kian-cli`) and on capability crates. That asymmetry is the price of a kernel
   that builds without any capability, and it is contained to one binary per extension workspace.

5. **No wire change.** `from_config_with` is a library API: no JSON-RPC method, SSE frame, event
   kind or `kian-sdk` surface changes, and no session's bytes are affected.

## Consequences

- A deployment that configured `web:` must move the block to `extensions: web:` and run the host
  binary. The kernel binary refuses the old key — breaking config, with no migration shim, because
  the kernel has one config truth and the host owns the retired section.
- Tool reachability stays closed in both directions: a host tool is mounted only if the host
  contributes its schema, and a mounted name with no schema still fails activation.
- `Ctx` slots are `TypeId`-keyed, so host and kernel must share one compile of
  `kian-core`/`kian-abi` (a shared path dependency today).
- `kian-cli` becomes a library dependency of an out-of-tree binary: `ServeError` and the
  `ServeConfig` surface are now a de-facto host contract. `ServeError` is not
  `#[non_exhaustive]`, so adding a host-facing variant touches this edge.
- The kernel loses 648 lines of provider-specific code and one workspace crate, and its gate no
  longer compiles the web tools' dependency edge.

## Rejected alternatives

- **New wire methods for delivery/tool results.** Rejected: it expands the frozen wire into a
  distributed execution protocol, duplicates drain semantics, and any extension-only method becomes
  a permanent contract.
- **Let a plugin carry capabilities.** Rejected: a plugin cannot add a tool provider slot, an HTTP
  route or a lifecycle-bound service, and a host-supplied plugin list cannot be boxed today.
- **Put `ExtensionHost` in `kian-abi`.** Rejected: it would pull the assembly crate's config and
  error types into the facade that is pinned to exactly `kian-core` + `kian-sdk`. If the host edge
  proves too coupled, the contract moves to `kian-core::extension` — the same migration path
  ADR-097 used for the hook contract.
- **Delete the web tools outright.** Rejected: the capability is audited and useful; the point of
  the seam is that it can leave the kernel without disappearing.
- **Keep `web:` as a deprecated alias in the kernel.** Rejected: a compatibility key would keep the
  provider's config schema in the kernel forever, which is the coupling the host removes.

## Verification

- `cargo check --workspace --all-targets`, `cargo fmt --all -- --check`,
  `cargo clippy --workspace --all-targets -- -D warnings`.
- `crates/kian-cli/tests/extension_host.rs` (L2): with a probe host, the first provider request's
  tool list contains the contributed tool; with the kernel host it does not. The assertion reads
  the request body the mock provider received, not an internal projection.
- `crates/kian-cli/tests/common/mod.rs` records every request body so the tool-list assertion is
  observable.
- `kian-ext`: the host binary compiles against the kernel library; `kian-ext-web` keeps the
  retired tests (wiremock) over `kian-abi`; `kian-ext-host` covers an absent entry (contributes
  nothing) and a misconfigured entry (refuses boot).
- `cargo test -p kian-cli --test docs_map` (crate map and authored links still resolve).

## Limits and unverified items

- The host edge is compiled-in: `kian-ext` and `kian` share a path dependency today. Two copies of
  `kian-core` would make the `TypeId`-keyed `Ctx` slots opaque (`None`/`DuplicateService`) instead
  of a type error — untested for a published split.
- Host service lifecycle (`services`, `routes`, `wrap_ops`) is deliberately not in this decision:
  it is a later phase, and today's tickers have no `JoinSet`/abort discipline to hang one on.
- The kernel no longer ships web tools, so the kernel's own README/advanced docs describe them
  through the host (the `kian-ext` README carries the runnable host instructions).
- The host binary is not published; extension workspaces are built from source against a path
  dependency.
