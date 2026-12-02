# ADR-115: the cron policy loop lives in the reference bundle

- Status: Accepted (P3.1)
- Date: 2026-12-02

## Context

`design/CRON-MODEL.md` owns the semantics: expressions, zones, DST, the durable
schedule cursor, misfire/coalesce plans, the resident and worktree dispatch arms, and the
`kian cron` operator verbs. The durable state of record is already kernel-owned:
`kian-store` holds `cron_schedules`/`cron_firings` (migrations v7-v8) and is the sole writer of
the cursor. Everything else - the 1s tick loop, the resident and worktree dispatchers, the
worktree executor, the `kian cron` CLI - is policy, and after ADR-113 the kernel holds no bundle
assembly at all, so a bundle-scoped ticker assembled by the kernel would reintroduce exactly the
dependency direction P2 removed.

`superagent.cron` is part of the `superagent:` bundle section: without a bundle there is no
schedule to run, so the loop only ever arms when a bundle is assembled. That makes it movable
without a fallback: a `superagent:` config whose host supplies no bundle assembly is already
refused at startup (ADR-114).

## Decision

1. **The loop is the bundle's.** `crates/kian-bundle/src/cron/{engine,tick,worktree,cli}.rs` owns
   the ticker, the dispatchers, the worktree executor and the `kian cron` verbs. It is armed by
   `BundleAssembly::start` after the bundle's services start, on one dedicated OS thread inside
   `kian serve` - still not a plugin and not a second process (CRON-MODEL §7.3).
2. **Durable state stays kernel-owned.** `kian-store` keeps `cron_schedules`/`cron_firings`, the
   claim-first idempotency lock, the cursor and `settle_from_target`; `kian-cli` keeps the
   `superagent.cron` config surface (`CronRuntimeSchedule`, `cron_worktree_plans`). No table,
   event, wire, config or metric shape changes.
3. **The git spawn helper and the worktree policy stay in the kernel.** `kian-cli::git_command`
   (the `GIT_*` scrub, AGENTS.md gotcha) and `WorktreePolicy` plus its `DEFAULT_*` constants move
   from `cron_worktree` into `kian-cli::git_command` and `kian_cli::config` so the self-evidence,
   self-dev publish/verify paths and the config lowering keep them without an execution edge.
   The bundle's worktree executor imports both from the assembly library.
4. **`kian cron` stays a verb.** `kian-bin` delegates to `kian_bundle::cron::cli::run`; parse,
   exit codes and JSON shapes are unchanged.

## Rejected

- **Keep the loop in the kernel.** It couples the kernel to bundle policy, keeps ~8.5k lines of
  bundle code in the assembly library, and leaves the kernel with a ticker it can only run when a
  bundle exists - the opposite of the P2 dependency direction.
- **Run the scheduler as a separate process or plugin.** CRON-MODEL §7.3 forbids it: the ticker
  must share the store and the engine with the server, and a second binary would fork the
  claim/cursor discipline.
- **Move only `cron_engine`/`cron_tick`/`cron_cli` and leave `cron_worktree` behind.** The
  worktree executor implements the tick's `CronDispatcher` port; leaving it in the kernel leaves a
  kernel-to-bundle policy type edge and a dead `cron_tick` import.

## Consequences

- `kian-cli` loses `cron_engine`, `cron_tick`, `cron_cli` and `cron_worktree` (about 8.5k lines
  including tests); `kian-bundle` gains them plus a `kian-cron`/`sha2` dependency.
- `BundleServerFields` no longer carries `cron_schedules`/`cron_max_concurrent`: the bundle starts
  its own ticker from `start`, and the kernel's `serve` no longer knows cron exists.
- The kernel keeps: the config surface, the durable tables, the `defer` calendar (a kernel inbox
  semantic), and the job catalog (a read-plane dependency).
- `superagent.cron` in a config served without a bundle remains refused before any ticker exists.

## Verification

- `cargo check --workspace --all-targets`, `cargo fmt --all -- --check`,
  `cargo clippy --workspace --all-targets -- -D warnings`.
- `cargo test -p kian-bundle --lib`: 72 passed (moved engine/tick/worktree/cli unit tests, including
  the claim-first, DST, misfire, overlap, disk-guard and worktree-cleanup cases).
- Full `NO_PROXY=127.0.0.1,localhost cargo test --workspace --no-fail-fast -- --test-threads=1`.
- `cargo test -p kian-cli --test docs_map` (ADR series continuity, crate mapping, links).
- Unverified: a live `kian cron run-now` worktree firing end to end after the move (same code,
  now registered from the bundle), and a fresh `kian-ext-host serve` smoke with cron schedules.