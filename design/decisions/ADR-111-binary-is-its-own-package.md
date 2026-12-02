# ADR-111: The binary is its own package

Status: Accepted (P2, slice B prerequisite)
Date: 2026-12-02

## Context

The extraction plan for the super-agent bundle (ADR-097/ADR-098/ADR-109) ends at a crate that
depends on the assembly library: a bundle crate needs `ServeConfig`, `SuperAgentPlugin`,
`SuperAgentServices`, `start_services`, `RuntimeRotation`, `WebhookLimits`, `CaptureHub`,
`HarnessMounts`, `JobCatalog` and `CronRuntimeSchedule`, and every one of those is a `kian-cli`
item. Cargo dependency edges are package-level, so a `kian-bundle` that depends on `kian-cli`
cannot be a dependency of the same package that declares the `kian` binary.

The second constraint is test placement: `CARGO_BIN_EXE_kian` is only defined for integration
tests of the package that declares the `[[bin]]` target. Twenty-seven suites (20,419 lines) spawn
the real binary; they must live beside the binary target, and the fixture directory they read must
stay `CARGO_MANIFEST_DIR`-relative to that package.

## Decision

`kian-cli` becomes a library-only assembly crate and a new `kian-bin` package declares
`[[bin]] name = "kian"` plus the process-spawning suites and their `tests/fixtures/dsh` peer
scripts. The shared test fixtures already moved to the dev-only `kian-testkit` package
(`2529173`), so both packages' tests can keep using them.

The split moves no behavior: no wire method, event kind, store schema or config key changes, no
module boundary inside the library changes, and `kian --version` still prints the workspace
version. It is a packaging change with an install-surface consequence: the fastest path is
`cargo install kian-bin kiand`, and in-tree commands become `cargo run -p kian-bin --bin kian`.

## Rejected alternatives

- **Keep the bin in `kian-cli` and make the bundle config-independent.** This needs a settings
  struct that carries none of `ServeConfig`; satisfying it would relocate roughly half of
  `kian-cli` (config parsing, plugin registration, services) into kernel crates and would force
  `kian-superagent` to depend on `kian-store`, which DESIGN §7 forbids.
- **Rename the library to `kian-assembly` and keep the bin in the same package as the bin.** This
  preserves `cargo install kian-cli` but rewrites every `kian_cli::` import in the library's test
  suite and the extension host, breaks the `crates/kian-cli/src/*` paths the docs map hardcodes,
  and still leaves no package for a bundle crate that depends on the assembly library.
- **A feature-gated or private-module dependency on the bundle.** Impossible: a bin target cannot
  use a crate the package does not depend on.

## Consequences

- The assembly library keeps its name, module paths and documentation anchors; the binary moves to
  `crates/kian-bin`, and so do its 27 suites.
- A composition root is now a package, not an implicit property of `kian-cli`: the in-tree binary
  and an out-of-tree extension host both link the library, and each brings its own bundle.
- Docker, README, the site, the runbooks and the docs map reference `kian-bin` for building and
  installing the binary; `kiand` is unchanged.
- The workspace gains one member; the crate map in DESIGN §7 and `docs/overview.md` §4 carries it.

## Verification

- `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`,
  `cargo test -p kian-cli --test docs_map`, and the full serialized workspace test suite are
  green on the change that lands this decision.
- `cargo run -p kian-bin --bin kian -- --version` prints `kian 0.5.0`; the moved suites still
  locate the binary through `CARGO_BIN_EXE_kian`, and `dsh_bridge` passes now that its fixtures live
  beside the bin.

Unverified at decision time: crates.io availability of the package name `kian-bin` (release-time;
not pushed), and literal byte-identity of the produced ELF (impossible across a package split — the
acceptance is observable behavior: argv handling, startup order, plugin set, persisted event bytes
and provider request bytes).
