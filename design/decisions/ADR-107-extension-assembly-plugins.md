# ADR-107: Extension hosts contribute assembly plugins, not just values

Status: Accepted (P2)
Date: 2026-12-02
Extends: [ADR-098](ADR-098-extension-host-composition-root.md) (the extension host),
[ADR-100](ADR-100-extension-channels.md) (the contributed-value seams).
Related: [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md),
[ADR-106](ADR-106-kernel-owned-seams.md).
Supersedes: nothing.

## Context

The extension host seam (ADR-098) contributes *values* before assembly: tool providers, channel
adapters, a media provider, a loop driver. P2 moves the multi-agent bundle out of the kernel, and the
bundle is not a value: its assembly registers a plugin (`SuperAgentPlugin`) whose `apply` reads the
event store, the artifact store and the execution store and provides typed `Ctx` services
(`SuperAgentServices`, `SuperAgentRuntime`) that the kernel's later assembly steps resolve.

Three facts make a new seam necessary:

- A plugin cannot be handed over as a value. `Plugin::apply(self, &mut Ctx)` takes `self` by value
  and is not object-safe, so there is no `Arc<dyn Plugin>` to pass through a contribution.
- `PluginSet::register<P: Plugin>` and `PluginSet::activate` are generic and public, so the set can
  be lent without changing `kian-plugin`; the missing piece is only the *place* for a host to
  register.
- The plugin needs assembly handles the kernel builds mid-way (the opened `EventStore`), which do not
  exist at `from_config_with` entry and are not `Ctx` services yet.

Alternatives rejected:

- **Add more `Ctx` services so a host can wire the bundle through `tools`/`channels`.** These
  contribution points run before the store opens and before the plugin set exists, so they cannot
  return a plugin; adding a second value slot would only move the same coupling.
- **Make `Plugin` object-safe and contribute `Arc<dyn Plugin>`.** A trait change in `kian-plugin`
  for one caller, and the host would still need the store and the pre-activation hook.
- **Let the host assemble the bundle itself after `from_config_with` returns.** The kernel's driver
  resolution, inbox install and service startup happen inside assembly; a post-hoc contribution
  cannot reach them without exposing assembly internals.

## Decision

1. **`AssemblyContext` is a loan, not a registry.** `kian_cli::host::AssemblyContext<'a>` carries
   the validated `ServeConfig`, the `PluginSet`, the typed `Ctx` and the opened `EventStore`.
   `ExtensionHost::contribute` is called exactly once, after the kernel's own plugin registrations
   and before `plugins.activate`.
2. **No `kian-plugin` change and no object-safety loss.** The host calls the already-public generic
   `register`, so plugin identity, dependency ordering and activation stay exactly as they are.
3. **The kernel host contributes nothing.** `KernelHost` keeps the default empty contribution, so the
   kernel binary's plugin set, driver selection and served surface stay byte-identical; the same
   binaries assemble identically with and without a bundle.
4. **A failed contribution refuses assembly.** A host that cannot build its bundle returns
   `ServeError::Assembly` and the process does not serve; a missing bundle is never silent
   (the fail-closed rule the P2 extraction depends on).
5. **No wire, event, store or config change.** This is a library-level composition-root seam.

## Consequences

- The bundle's assembly plugin can leave `kian-cli` and be registered by the out-of-tree host; the
  kernel keeps the plugin registry, the activation order and the typed `Ctx`.
- Later contributions (bundle runtime read surfaces such as the webhook route and metrics fragment)
  follow the same shape: a handle lent at assembly, not a new wire surface.
- A host that registers a plugin named like a kernel plugin still goes through the existing
  duplicate-name check, so a host cannot silently replace an in-tree plugin.

## Verification

- L2 (`crates/kian-cli/tests/extension_host.rs`): a contributing host's plugin is registered and
  applied exactly once, and a host whose contribution errors refuses `from_config_with`.
- The workspace gates (fmt, clippy `-D warnings`, serialized tests, `docs_map`) stay green; the
  kernel host path is covered by every existing L2/e2e test that assembles through `from_config`.
- Unverified: which assembly reads move behind the host next; that is P2 scope, not this seam.

## References

- [ADR-098](ADR-098-extension-host-composition-root.md) — the composition root.
- [ADR-105](ADR-105-out-of-tree-loop-drivers.md) — the drain-scoped port (the loop-driver precedent).
- [DESIGN](../DESIGN.md) §6.4 — the extension host seam.
- [SPEC](../../docs/SPEC.md) §5 — out-of-tree extension host.
