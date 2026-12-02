# ADR-117: the job policy is the bundle's

- Status: Accepted (P3.2)
- Date: 2026-12-02

## Context

JOB-MODEL §5.3, §9.2 and §13 make the conductor a policy object: a run is an ordinary session, its
ports are adapters over kernel seams, and the trigger coordinator turns declared triggers into
inbox rows or job runs. The types live in `kian-superagent`; the adapters that bind them to the
drain, the mounted inbox and the resolved catalogue live in `kian-cli::job_runtime`.

The kernel assembly nevertheless *constructed* the policy. Both `SuperAgentPlugin::apply` paths
(the job-only mount and the Router mount) built the alert port, the trigger assembly, the child
cancel port, the publish port and the whole `JobDeps` set inline, then mounted the conductor. It
also published that construction to the bundle as `ctx.provide::<JobTriggerAssembly>` and carried
the alert port on the service structs, so the bundle could install the boot catalog and drive
`initialize`. After ADR-114 removed the kernel's own bundle assembly, those lines were the last
place where a bundle's job policy was both built and driven by kernel code.

## Decision

1. **A kernel-owned policy seam names no bundle type.** `kian_cli::bundle` declares
   `JobBundlePolicy` with four operations: `wire` (build the conductor over the handles the kernel
   lends), `install_catalog` (install the boot-resolved catalogue on the alert and trigger ports),
   `channel_observer` (the observer a declared job trigger needs) and `initialize` (reconcile the
   cursors after the startup inbox rebuild and arm the polling that reconciliation gates).
   `JobWiringInput` lends the one spawner, the mounted channel registry and the process worker
   directory for the call only; `JobWiring` carries the optional conductor the kernel mounts.
2. **The kernel mounts a conductor, it does not build one.** `SuperAgentPlugin` carries
   `Option<Arc<dyn JobBundlePolicy>>`. Both apply paths call `wire`, mount the returned conductor
   on the driver and pass the policy's observer to the subscription service. An absent policy is
   not an error: a job-marked stream settles through the existing honest unmounted path.
3. **The trigger coordinator and the alert port live inside the policy.** The boot catalogue is
   installed through `install_catalog` in `server_fields` (replacing `ctx.provide` of the trigger
   assembly and the `job_alerts` field on the service structs), and `BundleAssembly::initialize`
   delegates to `JobBundlePolicy::initialize`, which owns the post-rebuild coordinator pass and
   its 1s ticker (ADR-116's cadence, now armed by the policy).
4. **Kernel read planes and shapes are untouched.** `job_status`, `job_metrics`, `cost`,
   `job_config` and `pricing` stay in `kian-cli`; the job-status HTTP/RPC/SSE surface and the
   `/metrics` `jobs` key keep serving with no bundle assembled. No event kind, wire method, store
   schema, metric key or config shape changes.

## Rejected

- **A job-status facet on `BundleRuntime`.** The frozen status wire must serve with no bundle at
  all (API-CONTRACT §5.5, the `jobs` metric row); a bundle-owned source would need a duplicate
  kernel default or would degrade an always-available contract. The status surface is a kernel
  read plane over the event stream, which is what DESIGN already says it is.
- **A new `BundleAssembly` method returning the policy.** It would grow the assembly contract and
  every host implementation (including the out-of-tree one) for a value the plugin literal can
  carry directly; the plugin already owns the assembly inputs the policy needs.
- **Publishing the policy as a `Ctx` service.** `Ctx` services are how the kernel hands a bundle
  what *it* resolved; this policy flows the other way (bundle to kernel), so a `Ctx` entry would
  only re-create the handle without removing the field that carries it.
- **Moving `job_runtime` adapters in the same change.** The adapters still depend on kernel inbox
  internals and `kian_cli::artifacts`; they move in a later slice, and this decision only moves
  the *construction* and the *driving* of the policy, keeping the diff reviewable and every
  behavior identical.

## Consequences

- `kian-cli` loses the inline conductor construction in both apply paths (alert port, trigger
  assembly, publish port, child-cancel port, `JobDeps` assembly, artifact blobs), the two
  `ctx.provide::<JobTriggerAssembly>` calls and the `job_alerts` field on `SuperAgentServices` and
  `JobOnlyServices`; `selfdev_publish::GitPublishPort` becomes `pub` so the policy can build the
  configured publish port.
- `kian-bundle` gains `job_policy::BundleJobPolicy` (construction, wiring, catalogue install,
  observer, initialize + ticker) and holds one clone on `SuperAgentAssembly`; the assembly builds
  it before registering the plugin.
- A host whose plugin literal carries no policy mounts no conductor; job-marked runs then settle
  with the unmounted verdict instead of executing, exactly as a deployment with no catalogue does
  today. The reference bundle always contributes one.
- No event, wire, store, metric or config change: firing keys, admission order, inbox rows,
  verdict payloads and the status/cost render are byte-identical.

## Verification

- `cargo check -p kian-cli -p kian-bundle -p kian-bin --all-targets`, `cargo fmt --all -- --check`,
  `cargo clippy --workspace --all-targets -- -D warnings`.
- `cargo test -p kian-cli --test docs_map` (ADR continuity, crate mapping, links).
- `cargo test -p kian-cli --test job_trigger_e2e --test job_driver_e2e --test job_status_cli
  --test api_job_status --test job_run_e2e --test job_inline_admission --test job_event_registry`.
- Full `NO_PROXY=127.0.0.1,localhost cargo test --workspace --no-fail-fast -- --test-threads=1`.
- Unverified: a live `kian serve` job firing observed end to end through the bundle after the
  construction moved, and the same through `kian-ext-host serve`.
