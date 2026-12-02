# ADR-116: the job trigger coordinator's ticker is the bundle's

- Status: Accepted (P3.2)
- Date: 2026-12-02

## Context

JOB-MODEL §7.4 defines the job trigger coordinator: the declarative event triggers
(`superagent.jobs.triggers`) are polled by one coordinator that admits in the fixed admission
order and turns a firing into either an inbox row or a job run. The coordinator type itself is
bundle code (`kian-superagent::job::trigger`), but the kernel assembly still did three things it
never owned semantically: it resolved the `JobTriggerAssembly` service, installed the lowered
catalog on it inside `BundleServerFields`, called its `initialize` at startup, and ran the 1s
`pass()` ticker from `kian-cli`'s `serve` loop. After ADR-114 the kernel holds no bundle
assembly, so those call sites were the last place where bundle policy was driven by kernel code.

The data the coordinator consumes is kernel- or bundle-owned on purpose: the durable inbox rows
and schedule tables live in `kian-store`, the plan/digest/verdict projections are kernel read
planes, and the catalog is the bundle's lowering of the `jobs:` declaration.

## Decision

1. **The coordinator is installed, initialized and ticked by the bundle.** `SuperAgentAssembly`
   installs the catalog on the resolved `JobTriggerAssembly` in `server_fields`, implements the
   new `BundleAssembly::initialize` to run `coordinator().initialize()` once, after the startup
   inbox rebuild and before `serve` accepts work, and arms the 1s `pass()` ticker there - not from
   `start`, which runs before that rebuild. The kernel's `Server` loses `job_triggers` and the
   ticker entirely.
2. **`BundleServerFields` no longer carries the job catalog.** The bundle keeps it in its own
   assembly object; the kernel copies only the fields it itself consumes (the GitHub webhook
   secret/limits and the child-inactivity plan). The bundle reads the catalog back for the cron
   resident arm through its own `start`.
3. **A new optional assembly hook, not a kernel ticker.** `BundleAssembly::initialize` has a
   default no-op body, so every existing host and test host compiles unchanged and a host that
   contributes no bundle never gains a ticker.
4. **Kernel read planes are untouched.** The `/jobs` status surface, the job-status RPC, the
   `/metrics` job section and the cost rendering keep reading the same projections; only the
   process that drives the coordinator moved.

## Rejected

- **Keep the ticker in the kernel and only move `initialize`.** It leaves kernel code holding a
  bundle service handle and a cadence constant, the exact coupling ADR-113/ADR-114 removed.
- **Move the coordinator itself into `kian-bundle`.** Its types are already bundle code; moving
  them would drag `SuperAgentServices` and the plugin registration into a second crate for no
  semantic gain, while the catalog lowering already lives in the assembly.
- **A wire method or HTTP route for initialization.** Initialization is assembly-time state, not
  an operator action; a method would widen the frozen wire surface for nothing.

## Consequences

- `kian-cli` loses `Server::job_triggers`, the `job_catalog` field on `BundleServerFields`, the
  `from_config_with` derivation of the trigger assembly, and the `JOB_TRIGGER_TICK_MS` ticker in
  `serve` (about 60 lines of assembly glue).
- `kian-bundle` gains `SuperAgentAssembly::initialize` and `spawn_job_trigger_ticker`, and keeps
  the catalog it lowered.
- No event, wire, store, config or metric shape changes: the coordinator's firing keys, admission
  order and inbox rows are byte-identical.
- A `superagent.jobs.triggers` declaration served through a host whose assembly does not
  implement `initialize` silently never polls; like ADR-115's cron loop, that is the bundle's
  contract to keep, and the reference bundle does.

## Verification

- `cargo check -p kian-cli -p kian-bundle -p kian-bin --all-targets`,
  `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`.
- `cargo test -p kian-cli --test docs_map` (ADR continuity, crate mapping, links).
- Full `NO_PROXY=127.0.0.1,localhost cargo test --workspace --no-fail-fast -- --test-threads=1`.
- Unverified: a live `kian serve` event-trigger firing observed end to end after the ticker moved,
  and the same through `kian-ext-host serve`.
