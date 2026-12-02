# ADR-124: Super-agent policy stays in the kernel repository

Status: accepted (2026-12-02).

Related: [ADR-097](ADR-097-extension-contract-in-the-narrow-waist.md) (extension contract in the
narrow waist), [ADR-111](ADR-111-binary-is-its-own-package.md) (the binary is its own package),
[ADR-112](ADR-112-host-owned-bundle-assembly.md) (host-owned bundle assembly),
[ADR-113](ADR-113-bundle-assembly-crate.md) (bundle assembly crate),
[ADR-114](ADR-114-kernel-holds-no-bundle-assembly.md) (the kernel holds no bundle assembly),
[ADR-118](ADR-118-read-model-cost-and-off-peak-stay-in-the-kernel.md) (the read model, cost and
off-peak stay in the kernel), [ADR-123](ADR-123-reference-bundle-leaves-the-kernel-repo.md) (the
reference bundle leaves the kernel repository).

## Context

ADR-123 moved the reference assembly (`kian-bundle`) and its bootstrap fixtures out of this
workspace, so the in-tree `kian` binary links no bundle and refuses a `superagent:` config
(ADR-114). The kernel workspace nonetheless still contains `kian-superagent`, the policy library
behind the super-agent bundle: the Router/Worker loop, thread delegation, event subscriptions,
the channel registry and admission rules, the job conductor and its read planes, self-evolution
policy, the memory driver and the board. At the time of this record it is 50,126 lines of source
plus 33,621 lines of tests, and `kian-cli` names it in 19 files (416 references).

The narrow-waist rule (constraint 10) says Router/Worker/channel policy belongs in the bundle,
which makes extraction the apparent next move. Four facts make it the wrong move now:

1. **The kernel implements seams that this crate declares.** Eight port traits
   (`SpawnSessionWriter`, `InboxWriter`, `StreamPort`, `AnswerPort`, `RecallPort`,
   `WorkerStreamsPort`, `WorkerDirectoryPort`, `BindingAdmissionPort`) are implemented by the
   kernel and called by the policy layer. Their trait identity has to move to
   `kian-core::seams` before the implementation can live elsewhere; until then the dependency
   cannot be removed, only relocated.
2. **The frozen read planes live in the kernel and call into it.** The job status projection,
   the cost accounting and the metrics objects are part of the external contract
   (API-CONTRACT §5.5) and must render with no host and no bundle running (ADR-118). They are
   projections over the append-only stream, but their code paths reach the policy layer's plan
   and verification types; extracting the policy library therefore leaves a substantial
   remainder behind.
3. **The `superagent:` grammar is parsed by the kernel.** `ServeConfig::load` owns the block's
   validation, the roster and harness selection, and the fail-closed rule that a config is
   either fully assembled by a host or refused. Making the block opaque is a breaking config
   change and a prerequisite, not a side effect.
4. **The assembly glue is in `kian-cli`.** The plugin set, the registry, the subscription
   consumer, the outbox driver and the rotation walk are kernel-owned assembly adapters
   (`superagent.rs`, `plugins.rs`, `rotation.rs`). Moving the policy crate would either strand
   that glue or force it out with a larger seam surface.

The result is a taxonomy question, not a behavior question. The *served* product is already
kernel-only; the *repository* carries the reference policy library that the frozen surfaces and
seam implementations compile against. Merging the two claims would trade a frozen external
contract for a line-count narrative.

## Decision

Keep `kian-superagent` in the kernel workspace as a policy library, and keep the 
`kian-bin` binary free of it.

- The kernel binary links no bundle; a `superagent:` config whose host supplies none is refused
  at startup (ADR-114). Nothing about the served kernel changes.
- `kian-cli` may depend on `kian-superagent` for exactly three things: the frozen operator read
  planes, the seam implementations listed above, and the `superagent:` grammar.
- The reference bundle (`kian-bundle`, `kian-ext-host`) consumes the library; a host that
  assembles the bundle links both repositories, and the kernel workspace alone still serves a
  kernel-only product.
- This decision records why the repository keeps the policy layer; it does not freeze it.
  Extraction requires a new decision record and all three preconditions below.

## Exit preconditions (all three, before any extraction proposal)

1. The `superagent:` block becomes an opaque, host-owned config block (the `extensions:`
   pattern), and the kernel keeps only the refusal rule.
2. The eight port traits move to `kian-core::seams` with the kernel implementing them, so the
   policy dependency edge can be deleted rather than reversed.
3. The frozen read planes either move behind a kernel-owned seam that the bundle feeds — with no
   wire or semantics change — or the wire contract changes under a new ADR.

A concrete pull (an embedding footprint requirement, a third-party Router fork that must not
link the kernel repository, or a distribution constraint) is the trigger to pay for these;
line-count optics are not.

## Rejected alternatives

- **Extract the policy crate now.** Net removal is roughly 60k lines (the read planes and
  grammar stay), at an estimated 1.5–2× the cost of moving the assembly crate (ADR-123), while
  touching the frozen wire surface. The only product-visible outcome would be repository
  taxonomy.
- **Split the Router from the workers and move one half.** Both halves share the same port
  traits, the same ticket/thread vocabulary and the same read planes; the split needs the seam
  precondition first and would then create two policy crates to keep aligned.
- **Move only the job/worker code.** Job status, cost and metrics are the most entangled of the
  frozen read planes, so this is the worst-first slice.
- **Mark the crate deprecated.** It is not dead code: it is the reference policy library that
  the operator planes compile against and the reference bundle consumes.

## Consequences

- The kernel repository's line count stays policy-heavy (roughly one third of its Rust lines),
  and its gate time stays dominated by the policy tests. That cost is accepted as the price of
  keeping the frozen read planes and seam implementations in one buildable unit.
- Documentation states the claim behaviorally: the kernel *binary* serves no bundle; it does not
  claim the repository holds no policy code.
- If extraction ever lands, it is an ADR-gated project with the three preconditions above, not an
  incremental refactor.
- No event, wire, store, config or metric shape changes here.

## Verification

Docs-only record. The behavioral claim is covered by the kernel tests:

- `crates/kian-cli/tests/extension_host.rs::a_superagent_config_without_a_bundle_host_is_refused`
  boots the kernel assembly over a `superagent:` config and asserts the fail-closed refusal.
- `crates/kian-cli/tests/extension_host.rs::the_kernel_host_mounts_no_extension_tool` and the
  channel tests pin the kernel host's empty contribution.
- `cargo test -p kian-cli --test docs_map` keeps the ADR series contiguous and every link
  resolvable.

Unverified: no extraction was attempted, so the effort estimate and the "net ~60k lines"
figure are planning numbers, not measurements.
