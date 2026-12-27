# ADR-137 — Project instructions (AGENTS.md and skills) are injected natively at session creation

- **Status:** accepted.
- **Date:** 2026-12-27.
- **Related:** [ADR-038](ADR-038-memory-injection-for-internal-sessions.md) (the session
  bootstrap seam and the ordering rule it carries), [ADR-106](ADR-106-kernel-owned-seams.md)
  (`SessionBootstrap` lives in `kian-core::seams`), [ADR-110](ADR-110-memory-plane-stays-in-the-kernel.md)
  (injection is a kernel composition step), [MEMORY-MODEL §6](../MEMORY-MODEL.md) (the
  creation-time injection this decision sits beside),
  [EVENT-MODEL §4.2/§4.5](../EVENT-MODEL.md) (the additive `instructions` key and the reserved
  row envelope), [API-CONTRACT](../API-CONTRACT.md) (the public wire refuses the shape),
  [SPEC §5](../../docs/SPEC.md#project-instructions-agentsmd-and-skills) (the capability row).

## Context

Interactive harnesses (Pi, Claude Code, Codex, DSH) open every session with the instructions
that live beside the code: the nearest `AGENTS.md`, its ancestors', the user's own, and an
inventory of the skills directories under `.agents/skills` (the Agent Skills location) and
`.pi/skills`. A kian session does not. The project conventions reach a kian agent only when
an operator copies them into the agent definition's prompt, and the unattended session
families — the resident Router, delegated workers, cron firings, job runs — never see them
at all. Every one of those harnesses solves this by *discovery*, and kian's equivalent of
their "working directory" is already configured: `tools.root`, the filesystem root the built-in
fs tools are confined to.

The memory plane already has the mechanism this needs. Creation-time injection (ADR-038,
ADR-110) runs through the kernel-owned `SessionBootstrap` seam before any creator admits its
triggering input: a **quiet** durable row (`Engine::admit_quiet`, no wake) carrying the
reserved exact-two-key `{content, memory}` envelope, consumed by the drain into one
`input/admitted` system message (`synthetic:true`, additive non-context `memory` marker), so
the injected text is the session's first context-bearing event and nothing before it is ever
rewritten (constraint 3). The same row-level envelope family, the same public-wire refusal and
the same fork inverter already exist; adding one sibling key is cheaper and safer than
inventing a second path.

Three properties make the obvious designs wrong:

1. **Prefix stability decides the order.** Instructions change only when files on the host
   change; the memory index changes whenever dreaming appends a note. Across sessions the
   longest byte-stable prefix is therefore `[system prompt][instructions]`, then `[memory]` —
   so the instructions must be admitted **before** the memory index, never after it.
2. **The serve host is not the model's filesystem.** The fs tools are confined to `tools.root`,
   so a user-level skill under `$HOME` may be unreadable by the model: Pi's "advertise the
   skill, load it on demand" contract cannot be the only form. A skill is injected as a bounded
   excerpt of its `SKILL.md`, with its path, so the model can both use it and find it.
3. **Injected text is a prompt-injection surface with a budget.** A repository's `AGENTS.md`
   is third-party content once the repository is cloned; it must be attributed by path, capped,
   redacted and never dropped silently — a cut the model cannot see is a lie about the project.

## Decision

**D1 — Discovery is rooted at `tools.root` and walks up to the repository boundary.** Discovery
starts at `instructions.root` (default: `tools.root`), resolved to a canonical absolute path at
assembly; an unresolvable root discovers nothing. The discovery directories, in order, are: the
root; each ancestor, nearest first, **stopping after a directory that holds a `.git` entry**
(a file or a directory — the repository boundary, the same rule the Agent Skills specification
applies to project skills), and **stopping before the filesystem root** — `/` is never a discovery
directory, because containment in `/` is vacuous and would pick up `/AGENTS.md`; then exactly one
user-level directory, `instructions.user_dir` (default `$HOME/.agents`; with no `HOME` there is
none). A root that resolves to `/` discovers nothing at all (not even the user directory), and a
`user_dir` that resolves to `/` is dropped.

Per directory `d` the collector reads:

| Entry | Project directories | The user directory |
|---|---|---|
| instruction file | `d/AGENTS.md` | `u/AGENTS.md` |
| skills | `d/.agents/skills/<name>/SKILL.md`, then `d/.pi/skills/<name>/SKILL.md` | `u/skills/<name>/SKILL.md` |

Regular files only, and strictly contained: a symlink to a file is followed when — and only when
— its canonical target lies inside **the discovery directory it was found under**, judged by
where that target lands and never by the link's text: `app/AGENTS.md -> ../app/docs/AGENTS.md`
climbs with `..` but lands back inside `app`, so it is followed, while `app/AGENTS.md ->
../AGENTS.md` lands in the parent — a different discovery directory — so it is `escapes_root`
(the parent's own file is still injected when the walk reaches that directory). A skills
directory is enumerated only when its own canonical target does. The bytes are read from the
handle opened once on that validated canonical target, never from a path reopened after the
validation. The proof is made on that handle, never on the path: an `fstat` of the open descriptor must
report the kind of node the open set out to produce, the mask compared in `mode_t` — the
mask's own type on every unix target, `st_mode` being `c_uint` on 32-bit Android — and
anything else is refused as `io`. The descriptor's own path as the kernel gives it — the
`/proc/self/fd` link on Linux, `F_GETPATH` on Apple platforms, and no way at all on any
other unix target, Android included, whose proof therefore fails closed — must lie inside
the discovery directory as the walk received it, canonicalized once at assembly and never
re-resolved at the open, since a re-resolution follows whatever symlink a swap has put in
the path. A swap of the candidate, of its parent or
of the discovery directory itself between the check and the open therefore lands the handle
outside the directory and is `escapes_root`: never read, never listed, whatever the path says
now. A skills directory is opened and proved as a directory handle by the same rule and is
listed only through that handle, so a directory swapped between the check and the open
contributes no child. The open is non-blocking — a FIFO or a device swapped into the target's
place cannot hold creation hostage — and the flag is cleared only once the handle is proved; a
platform that can resolve an open handle neither way fails closed, every candidate `io` and
nothing read or listed. A skills directory's children are visited in byte order
of their names so two runs over the same tree agree. A skill's name is its
directory name, so a child directory whose name is not UTF-8 is no candidate: it is one
`not_utf8` skip naming the directory and spends no candidate budget. The supported names are
exactly these: `AGENTS.md` is the one context-file name
Pi, Codex, DSH and this repository's own convention share; `.agents/skills` is the Agent Skills
specification's project location and the user-level `~/.agents/skills` is its user location;
`.pi/skills` is Pi's project skills directory. `CLAUDE.md`, `AGENTS.override.md`,
`.claude/skills` and a recursive `SKILL.md` search are deliberately **not** read (see
Alternatives). The first skill discovered under a name wins; a later one is recorded as
shadowed, never merged. A file already reached by an earlier directory (the same canonical
path, e.g. a user directory that is also an ancestor) is injected once.

**D2 — One frozen render, three budgets, no silent drop.** The injected text is a pure function
of the discovered entries and the limits: a header naming the discovery root, one block per
entry in discovery order (`<instructions path="…">` for an instruction file, `<skill name="…"
path="…">` for a skill), then trailer lines. Every file is read whole (a file over
`MAX_READ_BYTES` is skipped as `too_large`), passes the assembly's `SecretRedactor` (the memory
redactor: the configured secret names plus token-shape and secret-shaped-line scanning), and is
then cut to its cap on a UTF-8 character boundary. Three caps bound it:

| Cap | Default | Applies to |
|---|---|---|
| `max_file_bytes` | 16384 | each `AGENTS.md` |
| `max_skill_bytes` | 2048 | each `SKILL.md` |
| `max_total_bytes` | 32768 | the sum of all injected content bytes |

A cut is always marked **inline, at the cut**, naming the file, the cap and how many bytes of the
redacted text the cap withheld. When the total cap is reached the entry at the boundary is cut to the remaining
budget and every later entry is listed by path in the trailer as omitted. Unreadable and empty
files are listed in the trailer as skipped with a reason (`permission_denied`, `not_utf8`,
`not_found`, `too_large`, `empty`, `io`, `escapes_root`, `entry_ceiling`). The caps bound the
content; six hard constants (not configuration) bound everything around it:

- `MAX_ENTRIES` (64): one render injects at most this many entries. A candidate reached past the
  ceiling is still stat-ed but never canonicalized, opened or read: a real regular file is skipped
  as `entry_ceiling`, an absent or non-file candidate is not recorded — the trailer never names a
  path that is not there. The ceiling counts the candidates reached, not the entries injected: a
  candidate confirmed a regular file is one of the 64 whatever becomes of it — injected, or
  skipped as unreadable, non-UTF-8, too large, empty, a duplicate, shadowed or refused at the
  open — so no tree has more than 64 files opened or read, however many of its candidates fail.
- `MAX_SKILL_CANDIDATES` (1024): the most skill candidates one discovery retains, summed over
  every skills directory of the walk — the smallest names in byte order, so the same tree yields
  the same bytes whatever the listing order and however many ancestors carry a skills directory.
  A fully scanned directory with more children than the remaining budget is cut: one
  `entry_ceiling` skip naming the directory, every dropped name counted.
- `MAX_SKILL_SCAN` (4096): the most children one discovery reads in total across every skills
  directory, so a deep ancestor chain cannot multiply the listing work. Once it is spent no
  further skills directory is listed at all — one that exists is one `entry_ceiling` skip naming
  it. A directory the budget cuts before its end contributes **no** candidate (a partial name set
  would depend on the listing order): its every child read is a dropped name, named by one
  `entry_ceiling` skip. Once the budget's last allowed child is read the directory's end is
  probed once more (in no count): a directory of exactly the remaining budget is complete, not
  cut. A directory whose listing fails to read contributes nothing either — the directory and
  every child already read from it are one skip under the error's reason, never a clean end.
  `skipped` and `skipped_by_reason` carry the same exact totals.
- `MAX_FRAMING_BYTES` (64 KiB): the bytes the framing adds to one render — header, tag pairs,
  inline cut markers, trailer and end line. Entry framing is charged against the budget minus
  a trailer reserve, and an entry whose block does not fit is omitted exactly like a budget cut.
- `MAX_PATH_BYTES` (512): the bytes one attributed path may carry in the render and in the
  marker, the suffix included; a longer path is cut on a character boundary and suffixed `…`
  within the constant, the same cut in both.
- `MARKER_LIST_MAX` (16): each trailer list and each named-path array of the marker names at
  most this many paths, then says how many more; the marker's `counts` carries the exact totals.

A render that still exceeds `max_total_bytes + MAX_FRAMING_BYTES` is refused outright (`None`:
nothing is admitted). Nothing a budget removes is ever invisible to the model.

**D3 — Configuration is a section with defaults that keep every stream byte-identical until
something is discovered.** `instructions:` parses fail-closed (unknown keys refuse) with every
key optional:

```yaml
instructions:
  enabled: true          # default; false admits nothing — byte-identical to a server without the section
  root: /srv/app         # default: tools.root
  user_dir: ~/.agents    # default: $HOME/.agents; "" disables user-level discovery
  max_file_bytes: 16384  # per AGENTS.md; 0 or above the 1 MiB hard ceiling refuses boot
  max_skill_bytes: 2048  # per SKILL.md; same rule
  max_total_bytes: 32768 # sum of injected content; same rule
```

A limit is validated whenever it is present, enabled or not. `0`, and any value above the hard
ceiling of 1 MiB, refuse to start: a zero must never mean "unbounded" and an absurd value must
never quietly disable the cap (the `memory.inject` rule). The redaction opt-out does not apply:
instructions are always redacted (`tools.exec_redact.enabled: false` is about byte-exact exec
*output*; this text is a prompt).

**D4 — Admission is the memory path with a sibling provenance key.** The server admits one
quiet row per fresh session: the exact-two-key `{content, instructions}` envelope under the
idempotency key `instructions-inject:<session>` through `Engine::admit_quiet`. The drain's
consumption plan turns it into ONE `input/admitted` carrying `{"role":"system","content":X,
"synthetic":true,"instructions":M}` — additive, non-context, strippable, the `memory` arm's
sibling. The public wire refuses the shape with `-32602`, and the fork inverter carries it
into a forked session. The marker `M` is
`{root, entries:[{path,kind,name?}], bytes, truncated, digest, counts, omitted?, skipped?,
shadowed?, redactions}` — `digest` is `sha256:<hex>` of the injected content, so two sessions
that received the same prefix are comparable from the stream alone; the three lists are present
only when non-empty and, like `entries`, name at most `MARKER_LIST_MAX` paths each (through the
same `MAX_PATH_BYTES` cut the render uses), while the always-present
`counts: {entries, omitted, skipped, shadowed}` is exact; `truncated` is set by any cut and by
any entry the entry or framing ceiling withheld; `redactions` is the value-free report.

**D5 — Instructions first, memory second, fresh sessions only.** The kernel's `SessionBootstrap`
implementation admits the instructions row and then the memory index, so inbox order — the
order the drain consumes — is instructions, memory, triggering input; the control plane's
`create_session` runs the same two steps in the same order. Freshness is "the stream carries no
`input/admitted` yet and the inbox holds no unconsumed row" (one indexed `scan_kind` and one
`has_unconsumed_inputs` read). The first test is deliberately wider than memory's
`version == 0`: the in-tree assembly eagerly creates worker sessions (`session/created`
precedes the bootstrap), and a session whose only event is its creation is still fresh. The
second closes the restart, retry and concurrent-creator window: a row that is durable but not
yet consumed has no `input/admitted` to show for it, and an instructions row admitted behind
it would be consumed after the user prompt — so a session with a pending row receives nothing
at all. An existing session is never touched, the idempotency key dedupes a retry or a race, and
nothing is injected on resume, takeover or migration. The configured `memory.session` never
receives instructions (identity exclusion, the memory rule): it is a note stream, not a working
session.

**D6 — Failure is degradation, never a failed creation.** An unresolvable root, an unreadable
skills directory, an unreadable file or a failed admit injects nothing for that entry (or for
the session), is logged with its reason, and creation proceeds — the bootstrap contract
(`Err` is recorded and ignored by the creator) is unchanged. Discovery and rendering are a
synchronous, bounded filesystem walk (regular files only, each under `MAX_READ_BYTES`) and run
on tokio's blocking pool (`spawn_blocking`), never on a runtime worker; the bootstrap runs
before the creator admits, off the drain path.

**D7 — Placement: configuration rung, one kernel envelope arm.** Discovery, rendering, the
config section and the admit live in `kian-cli::instructions` (the assembly library both
composition roots link). The only kernel edits are the engine's `{content, instructions}`
consumption arm, the public wire guard and the fork inverter — the same three places the
`memory` envelope lives. No new seam, no new event kind, no new crate (DESIGN §6.3 rung 1).

## Adversarial review

| Worst point | Consequence | Answer |
|---|---|---|
| crash after the quiet admit, before the first submit | a durable, unconsumed row on an idle session | the startup inbox scan finds it; the next submit drains it first — the row is the first context event exactly as if nothing happened |
| crash during discovery (before the admit) | no row | creation proceeds without instructions; nothing partial exists on the stream |
| a pending inbox row in the restart window (durable, not yet consumed, so no `input/admitted` to show) | the instructions row lands behind the user prompt and the drain consumes the prompt first | freshness also requires no unconsumed row (`has_unconsumed_inputs`): the session receives no injection at all |
| a repository `AGENTS.md` is a symlink out of the tree (`/etc/passwd`, `~/.ssh/id_rsa`) | the target's bytes are read, injected and persisted | rejected as `escapes_root` before any read: the canonical target must lie inside the discovery directory the candidate was found under, and so must a skills directory before it is enumerated |
| the candidate, its parent or the discovery directory itself is swapped to an out-of-tree symlink between the containment check and the read | the validated path is trusted, the swapped target is read | the read comes from the handle opened once on the validated canonical target and proved on that handle before a byte is read: `fstat` reports the kind of node the open set out to produce, and the kernel's own path for the descriptor (`/proc/self/fd` on Linux, `F_GETPATH` on Apple platforms; any other unix target, Android included, resolves it neither way and fails closed) lies inside the discovery directory as the walk received it, resolved at assembly and never re-resolved; a skills directory is opened, proved and listed the same way, so a swap contributes no child; a platform that can resolve an open handle neither way fails closed (`io`, nothing read or listed) |
| the walk reaches `/` (no `.git` above the root) and `/AGENTS.md` is a symlink to `/etc/passwd` | containment in `/` is vacuous, so the host's root file is read | `/` is never a discovery directory: the ancestor walk stops before it and a root that resolves to `/` discovers nothing |
| a tree of thousands of one-byte skills with long paths, across a deep ancestor chain | an unbounded enumeration, render, event and marker | `MAX_SKILL_SCAN` bounds the children one discovery reads to 4096 in total across every skills directory (an over-budget directory contributes no candidate), `MAX_SKILL_CANDIDATES` bounds the candidates retained to the byte-order-smallest 1024, and `MAX_ENTRIES` stops the walk at 64 candidates reached, so at most 64 files are ever opened or read (a later real file is `entry_ceiling`, never canonicalized or read); the framing budget omits what does not fit, every path is cut to `MAX_PATH_BYTES`, the lists name 16 each and `counts` is exact |
| two creators bootstrap the same derived id concurrently | two rows? | one idempotency key (`instructions-inject:<session>`): the second admit dedupes at the store |
| a file vanishes between listing and reading | a half-discovered entry | `not_found` skip, listed in the trailer; creation proceeds |
| a file is unreadable, not UTF-8, or huge | a leak of raw bytes or an unbounded read | skipped with a reason (`permission_denied`, `not_utf8`, `too_large`); only whole files under `MAX_READ_BYTES` are ever read |
| `AGENTS.md` is edited between two sessions | new sessions' prefix differs from old ones' | expected: live sessions are never touched; new sessions carry a new `digest`; cross-session cache misses on the change are the cost of the edit, within a session nothing moves |
| the memory index changes between two sessions | the prefix after the instructions moves | the reason for the order: `[system prompt][instructions]` stays stable across both changes; `[memory]` after it is the first unstable block |
| the same file is reachable twice (user directory that is also an ancestor) | the text is injected twice | deduped by canonical path; the second occurrence is listed as `skipped: duplicate` |
| the root is the repository's own directory and the operator's `~/.agents` holds thirty skills | a multi-KiB prefix on every session | bounded by `max_total_bytes` (32 KiB default) with the omitted paths in the trailer; the operator tunes the caps or disables the section |
| a client forges `{content, instructions}` over the public wire | a client-minted system message | the wire refuses the exact shape (`-32602`); a superset consumes as ordinary content (the kian-96 rule) |
| a forged marker is submitted as a superset | ordinary content that *looks* like an injection | it is a `user` message with no `synthetic`/`instructions` keys at the top level: never minted |
| a rolled-back binary finds an unconsumed `{content, instructions}` row | the old engine consumes it as an ordinary user message whose content is the envelope object | a one-window cosmetic artifact (the marker carries paths and counts only, no authority); the row drains once and the session proceeds |
| instructions are injected into a dreamer or the memory anchor | project conventions bias note-taking | the configured `memory.session` is excluded by identity; chain successors are created by `memory_rotate` without injection |
| prompt injection through a cloned repository's `AGENTS.md` | the model follows attacker text | the text is attributed by path and delimited, bounded by the caps, and the operator owns the root; `enabled: false` is the kill switch — no trust prompt is attempted (non-goal) |

## Alternatives considered

- **Put instructions in the agent definition's prompt.** Zero code, but it is per-deployment
  hand-copying, drifts from the files, and never reaches the unattended session families.
  Rejected as the status quo this decision replaces.
- **A new `SessionBootstrap` implementation beside the memory one.** Two bootstraps cannot be
  installed on the spawner (`OnceLock`, first install wins) and the ordering between them
  would be implicit. One kernel bootstrap that runs instructions then memory makes the order a
  property of the code, not of the assembly order. Chosen.
- **Inject after the memory index.** Simplest diff (append to the existing bootstrap). Rejected:
  it places the volatile block before the stable one and gives away the cross-session prefix
  (D1's reasoning in the Context).
- **Reuse the `{content, memory}` envelope with a different marker shape.** No engine change,
  but the audit key would lie about what was injected and the memory metrics would count
  instructions. Rejected; the sibling key costs three small kernel edits.
- **Admit as a steer-shaped `{synthetic:true, content}` row.** No new envelope, but a `user`
  role for operator instructions and no provenance at all. Rejected.
- **Index-only skills (Pi's progressive disclosure).** Cache-cheaper, but a user-level skill
  lives outside `tools.root` and the model's fs tools cannot load it; a bounded excerpt with
  the path serves both cases. An index-only mode is a possible later cap (`max_skill_bytes`
  small) rather than a second code path.
- **Walk to the filesystem root like Pi's context files.** Picks up `/AGENTS.md` and every
  home-directory file in a container; the repository boundary bounds the blast radius and the
  user directory is explicit. Rejected.
- **`CLAUDE.md` / `AGENTS.override.md` / `.claude/skills` / recursive `SKILL.md` search.** Each
  is a harness's private convention; the three supported names are the shared ones. Adding a
  name is a one-line, test-backed change when a deployment needs it; a longer default list
  cannot be un-read. Deferred.
- **A `kian instructions` verb, `/metrics` counters, a trust prompt.** Observability already
  exists on the stream (the marker, its `digest`); a trust decision has no interactive surface
  on a serve host. Deferred; the kill switch is the section.

## Consequences

- A deployment whose `tools.root` sits under an `AGENTS.md`, or whose serve account has
  `~/.agents/AGENTS.md` or `~/.agents/skills/`, gains a first system message on every **new**
  session — the client-created ones and the ADR-038 families (Router, watchdog, workers, cron
  firings, job runs). Existing streams are untouched; `enabled: false` is byte-identical to a
  server without the section.
- The memory index moves one message later in every session that receives both; within a
  session nothing is rewritten (constraint 3 holds by construction: both blocks enter before
  the first user message and are never re-admitted).
- One indexed kind read and one bounded filesystem walk per session creation (cheap; the walk
  is the same tree the fs tools already serve).
- The event catalog gains an additive key and a ninth reserved row envelope; the wire contract
  gains one refused shape. Both are documented in EVENT-MODEL / API-CONTRACT.
- The redactor runs over every injected file; its token pass is linear in the text (the prefix
  check reads a fixed window), so a 32 KiB render is milliseconds.

## Rollback

Set `instructions.enabled: false` — creation is byte-identical again, no migration is involved
because injection writes ordinary rows under their own key. A session that already received
the block keeps it. Rolling the binary back leaves a created-but-undrained session with one
unconsumed `{content, instructions}` row that the old engine consumes as an ordinary user
message: a one-window cosmetic artifact with no authority in it (the marker carries paths and
counts), recorded here rather than papered over.
