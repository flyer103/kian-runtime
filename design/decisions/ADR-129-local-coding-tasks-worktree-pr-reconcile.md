# ADR-129 — Local coding tasks: worktree, coding agent, pull request, reconcile

- **Status**: accepted (owner gate, 2026-12-05)
- **Date**: 2026-12-05
- **Context**: [ADR-125](ADR-125-worker-delegated-local-agents.md), [ADR-128](ADR-128-worker-agent-bounds-progress-resume.md), [SELF-EVOLUTION-MODEL](../SELF-EVOLUTION-MODEL.md) §8/§9, [JOB-MODEL](../JOB-MODEL.md) §9/V33, [HARNESS-BRIDGE](../HARNESS-BRIDGE.md) §0
- **Scope**: the bundle-owned coding tool on the `kian serve` host and its reconcile verb; no worker protocol change, no job action, no selfdev semantics change.

## Context

The runtime already carries three ways to make a model do work:

1. the native loop with the kernel's thin tools;
2. a harness bridge, where an external agent owns the loop;
3. a worker-delegated `agent_run`, where a one-shot CLI runs on a worker machine
   (ADR-125/128).

None of them owns a repository and a pull request. `selfdev publish` (SELF-EVOLUTION-MODEL §9)
is the closest: a job plan proposes a patch, and the publish step applies it in a derived
worktree, commits, gates, pushes and opens a pull request. That path is deliberately frozen to
the job model: the plan is admitted before the patch exists, the patch is a step input, and the
publish step is the conductor's one repository write. It cannot express "give a coding CLI a
checkout and a task, let it edit files directly, then open a PR" without turning a job run into a
place that waits for a human merge.

The owner's direction is to move coding work onto kian. That needs a first-class local coding
task whose unit of work is a git worktree and whose output is a reviewed pull request, not a
model-authored patch. A GitHub merge is a wall-clock event produced by a human or CI, while a job
run never waits (SELF-EVOLUTION-MODEL §8.2). The design therefore splits into two halves:

- a synchronous `code_task` tool that creates a worktree, runs a local coding agent, gates,
  commits, pushes and opens a PR (or returns a diff);
- an idempotent `code reconcile` operator verb that observes PR state later, and only after a
  merge removes the worktree, deletes the branch and fast-forwards the base.

The repository, the `gh` credential and the coding CLI all live on the `kian serve` host. The
tool is therefore bundle-owned, not worker-owned and not a bridge. The worker path keeps its
one-shot text boundary; the server keeps no `LoopDriver` for the coding CLI.

## Decision

### D1 — Placement and authority

`code_task` is a tool contributed by the reference bundle (`kian-bundle`) and mounted through
the existing `JobBundlePolicy::tool_scope` hook for worker sessions when the `code:` section is
configured. It runs on the `kian serve` host, in the same process family as the repository, the
`gh` binary and the local coding CLIs.

- It is **not** a worker command. Nothing is sent over KiandProto; a worker cannot run a code
  task and no task row is written.
- It is **not** a job action. No plan declaration, no conductor step, no V33 change.
- It is **not** a harness bridge. The coding CLI is a one-shot child process with a prompt and a
  final answer, not a `LoopDriver`; no event mapping, no steer/interrupt, no approval round trip.
- It is **not** `selfdev publish`. The two write paths share the repository, the gate and the
  token plumbing, not the authority model: selfdev is job-bound and patch-based, `code_task` is
  tool-bound and worktree-based.

The tool is mounted for **every** worker session whenever `code:` exists, and the schema is the
same bytes whether the operator configured an agent or not. The agent is resolved at invocation
time, so adding or removing an adapter never changes the prompt prefix.

### D2 — The tool contract

```json
{
  "task": "Fix the retry loop in src/client.rs and add a regression test",
  "agent": "claude",
  "base": "main",
  "mode": "pr",
  "paths": ["src/client.rs", "tests/retry.rs"]
}
```

| Field | Required | Rule |
|---|---|---|
| `task` | yes | 1 … 65 536 bytes; the prompt handed to the coding CLI. |
| `agent` | no | One of `codex`, `claude`, `dsh`, `hermes`, `kimi`; absent uses `code.agent`. |
| `base` | no | A local branch without whitespace or a leading `-`; absent uses `code.base`. Never fetched. |
| `mode` | no | `pr` (default) or `diff`. |
| `paths` | no | At most 64 repo-relative file paths or directory prefixes; no absolute path, no `..`, no `.git`, no `.agents`. When present it is the **write scope**, not only the stage list. |

The tool derives everything that names a repository object; the model cannot choose a repo, a
remote, a branch name, a worktree path or a token:

- `task_id = uuid_v5(NAMESPACE_URL, "kian:code:{session_id}:{call_id}")`;
- branch `kian/code/<task_id>`;
- worktree `<repo>/.agents/worktrees/code-<task_id>`;
- receipt `<repo>/.agents/code/<task_id>.json`.

A retry of the same tool call derives the same task id. If its receipt already exists, the tool
returns that receipt instead of running a second agent. A new call always creates a new task.

### D3 — The worktree and the staging rule

The task starts from the current local tip of `base`, never from a fetched remote:

```
git worktree add -b kian/code/<id> <repo>/.agents/worktrees/code-<id> <base>
```

The agent runs with the worktree as its cwd and full access (the same per-adapter full-access
flags as ADR-125). It may edit, create and delete files directly.

When the agent exits, the tool accepts **one** of two end states:

- **The agent committed exactly once** and left a clean worktree. That commit is the task commit.
  More than one commit, or a commit plus uncommitted changes, is refused as
  `agent_left_history`: the tool never rewrites or squashes an agent's history.
- **The agent committed nothing.** The tool stages the work itself.

Staging never uses `git add -A`:

- every tracked modification or deletion is staged with `git add -u`;
- a new untracked file is staged only when it is inside `paths` (or, with no `paths`, when it is
  not ignored and not a known build or tool artifact: `.agents/`, `__pycache__/`,
  `.pytest_cache/`, `.mypy_cache/`, `.ruff_cache/`, `node_modules/`, `target/`, `.venv/`,
  `venv/`, `dist/`, `build/`, `.DS_Store`, `*.log`, `*.pyc`, `*.pyo`, `*.o`, `*.tmp`);
- with `paths` present, any changed file outside the scope is refused as `scope_violation` and
  the worktree is kept;
- an artifact that would otherwise be staged is refused as `artifact_present`, with the list.

A task with staged changes but no commit message is committed as
`kian: <first line of task>` (control characters stripped, at most 72 bytes). The commit author is
`code.author` when configured, otherwise the operator's git identity. Repository hooks run as
they would for any commit; a hook failure is a task failure.

Ignored files are never staged. Pre-existing untracked files are never staged: the worktree is
fresh, so every untracked file after the run was created by the agent (or by a hook).

### D4 — Gate, push and pull request

After the commit, the configured gate runs inside the worktree under `code.gate_timeout_ms`
(default 30 minutes), with its stdout/stderr tail kept to 4 KiB. A non-zero exit, a spawn failure
or a timeout is `gate_failed`: the commit and the worktree stay as evidence, nothing is pushed.

On a passing gate:

- `mode = "diff"`: the tool produces `git diff --binary <base>..<commit>`, refuses a patch above
  `code.diff_max_bytes` (default 2 MiB) with a hint to use `mode = "pr"`, writes the patch to
  `<repo>/.agents/code/<task_id>.patch`, then removes the worktree and the branch. The patch is
  returned in the result and remains on disk for audit.
- `mode = "pr"`: the tool pushes the branch **once, never forced** and opens one pull request
  against `code.base` with:
  - a title derived from the task's first line;
  - a body containing the task, the agent, the commit, the staged file list, the gate tail and the
    trailer `Kian-Code: <task_id>`;
  - the PR number and URL in the receipt.

  Before creating, it looks for an existing open PR whose head is the branch and adopts it; this
  makes a retried push/PR sequence idempotent. It never merges, never enables auto-merge, never
  uses `--admin` and never force-pushes. A protected branch, a required check or a review
  requirement is left for the owner/CI to satisfy.

The push and the `gh` call are the only children that see `code.token_env`; the coding agent and
the gate get the variable removed. The token is never written to a receipt, a tool result, a log
or an event. The agent still inherits the rest of the serve process environment, so the operator
must run `kian serve` with only the credentials coding CLIs need.

### D5 — Reconcile

`kian code reconcile` is an operator verb on the extension host. It is idempotent and observes;
it never creates a task, never pushes and never merges.

It scans `<repo>/.agents/code/*.json` and, for each receipt:

1. `diff_ready`: the worktree/branch are removed if clean; the receipt becomes `cleaned`.
2. `pr_open`: `gh pr view <number> --json state,mergedAt,headRefName,baseRefName,isCrossRepository,mergeStateStatus`.
   - `OPEN`: leave it. `mergeStateStatus` is reported but never acted on. A PR that is
     `BLOCKED`, `BEHIND`, `DIRTY` or `UNSTABLE` stays open for the owner.
   - `MERGED`: require the PR's head to equal the receipt branch, its base to equal
     `code.base`, `isCrossRepository == false`, the worktree clean and the local branch tip equal
     to the receipt commit. Then, in order: `git worktree remove <path>`,
     `git branch -D <branch>` (safe only because the prior checks proved the merge; `-d` is not
     trusted after a squash), `git push <remote> --delete <branch>` (a missing remote ref is
     already done), and finally `git pull --ff-only` **only when the repository's current
     checkout is the base branch, in the main worktree, and clean**. Otherwise the pull is
     skipped and reported. The receipt becomes `merged`.
   - `CLOSED` with no merge: the receipt becomes `needs_operator`; the branch and worktree are
     kept.
   - any other state, a missing PR, or a failed check: `needs_operator`; nothing is deleted.
3. `needs_operator`, `gate_failed`: never cleaned automatically. An operator decides.
4. A missing worktree or local branch is treated as already cleaned, but only when the receipt
   says `merged` and the PR checks passed; otherwise it is `needs_operator`.

A malformed or unreadable receipt is reported and left untouched. The command takes an advisory
lock at `<repo>/.agents/code/reconcile.lock`; a second concurrent run exits with `locked` rather
than racing the cleanup. A stale lock (older than one hour, or a dead pid) is reclaimed with one
audit line.

The verb runs once by default (`--once`); a cron entry may call it every five minutes. There is no
long-running watch: a process that waits for a human merge is exactly what the runtime's "a run
never waits" rule excludes.

### D6 — Configuration

```yaml
code:
  repo: /srv/kian/code/kian-runtime
  base: main
  remote: origin
  gate: cargo test --workspace
  target_dir: /srv/kian/code/target
  author:
    name: kian
    email: kian@example.invalid
  token_env: GH_TOKEN
  diff_max_bytes: 2097152
  timeout_ms: 1800000
  gate_timeout_ms: 1800000
  max_concurrent: 1
  agent: claude
```

- `repo` must be a git work tree; `base` must be a branch name; `remote` must be non-empty;
  `gate` must be non-empty. The section is validated at startup and refuses to start on a bad
  value.
- `token_env` is optional at config time; `mode = "pr"` fails honestly at invocation time when it
  is absent.
- `target_dir` is exported as `CARGO_TARGET_DIR` to the gate only.
- `max_concurrent` bounds simultaneous code tasks in this process (default 1). A second task
  waits for a slot; the wait counts against `timeout_ms`.
- `agent` is the fallback adapter; `agent` in the call overrides it.
- There is no model field. Model choice stays with the CLI/operator in this version (ADR-128 T1
  adds worker-side model overrides separately; code_task does not depend on it).

The section is parsed by `kian-cli` (the assembly crate already owns the `selfdev:` section) and
passed to the bundle. The kernel stores no behavior for it.

### D7 — Failure and degradation

| Condition | Observable behavior |
|---|---|
| `base` missing, worktree path exists, branch exists | Typed refusal before any agent spawn; no history is overwritten. |
| Agent exits non-zero | `needs_operator`; the worktree is kept; `text`, `stderr_tail`, `exit_code`, `timed_out` are returned. |
| Agent timed out | The process group is killed at `timeout_ms`; the worktree is kept; `timed_out: true`. |
| Agent commits more than once, or commits and leaves changes | `agent_left_history`; no squash, no reset. |
| Changed file outside `paths` | `scope_violation` with the list; nothing is committed. |
| Artifact file would be staged | `artifact_present` with the list; nothing is committed. |
| No changes | `no_changes`; the clean worktree is removed. |
| Gate non-zero, timeout or spawn failure | `gate_failed`; commit and worktree kept; no push. |
| Patch above `diff_max_bytes` | Typed refusal with the byte count and a hint to use `pr`; worktree kept. |
| Push refused (protected branch, non-fast-forward, missing token) | `push_failed`; commit and worktree kept; no PR. |
| Push lands but PR creation fails | `needs_operator` with the branch and commit named; a later call or the operator can open the PR; no second push. |
| Reconcile sees `CLOSED` unmerged | `needs_operator`; nothing deleted. |
| Reconcile sees a dirty worktree or a branch tip mismatch | `needs_operator`; nothing deleted. |
| Reconcile races a running task | The task holds the task lock; reconcile skips a receipt whose task is running. |
| Serve restarts mid-task | The worktree and receipt are on disk; the task is not resumed; reconcile reports it as `needs_operator` until an operator or a retry settles it. |

Every tool error is a normal `ToolResult` with `is_error: true` and a machine-readable
`status`; no failure is mapped onto a successful empty result.

### D8 — Relationship to existing paths

- **Worker `agent_run`**: unchanged. It remains the right tool when the work belongs on the
  worker machine and a text answer is the whole output. It cannot own a worktree or a PR.
- **Harness bridges**: unchanged. A bridge still drives a session loop on the serve host; it is
  not used here because `code_task` must not map the coding CLI's turns into kian events.
- **Selfdev**: unchanged. `selfdev publish` keeps its frozen patch path and V33. A future ADR may
  let a selfdev plan call `code_task`, but this ADR does not.
- **Cron**: unchanged except that an operator may schedule `kian code reconcile`. The cron
  worktree executor is not involved.

## Adversarial review

| Point of failure | Question | Answer |
|---|---|---|
| Crash after worktree add, before agent | Leak? | Worktree and receipt exist; reconcile sees a task with no live lock and marks `needs_operator`; it does not guess. |
| Crash after agent, before commit | Lost work? | The worktree holds the files; the receipt says `running`; an operator can inspect or retry. |
| Crash after commit, before push | Lost commit? | Commit is on the local branch; reconcile sees no PR and marks `needs_operator`; the branch is not deleted. |
| Crash after push, before PR | Orphan branch? | Receipt records the pushed commit; the next retry adopts an existing PR or opens one; reconcile never deletes a branch without a merged PR. |
| Same tool call retried | Duplicate agent run? | Derivation is deterministic; a receipt is returned as-is. A second run is refused while the first holds the lock. |
| Two tasks on one repo | Concurrent worktree/branch races? | Distinct task ids and paths; `git worktree add` is serialized by the repo lock; the agent runs in its own worktree. |
| Two reconcile runs | Double cleanup? | Advisory lock; the second exits `locked`. |
| PR merged as squash | Is the branch an ancestor? | No; cleanup uses the PR state plus head/base/commit checks, then `branch -D`. |
| PR merged as rebase | Merge commit absent? | `mergedAt` and `state == MERGED` are the truth; the commit check is against the receipt tip, not an ancestor test. |
| Base moved during the task | Stale branch? | The worktree is on the base tip captured at creation; the PR shows `BEHIND`; reconcile reports it and never force-pushes. |
| Required checks / protected branch | Merge blocked? | The PR stays open; reconcile reports `mergeStateStatus`; it never uses `--admin` and never merges. |
| Fork PR | Deleting someone else's branch? | `isCrossRepository == true` is `needs_operator`; no remote delete. |
| Agent writes outside the worktree via an absolute path | Escape? | The agent has full access by contract; `paths` is the write scope inside the worktree, but it is not an OS sandbox. The worktree is a review boundary, not a security boundary. Documented, not hidden. |
| Agent writes a symlink | Stage escape? | Staging uses git pathspecs inside the worktree; a symlink outside is not followed by `git add` for content, but the commit can contain the link. The gate and review see it. |
| Token in the PR body or receipt | Leak? | The body carries the task and metadata only; the token env is removed from the agent and gate; receipts never carry it. A task text containing a secret is the operator's input and is reproduced; the tool cannot invent a redaction policy for arbitrary prose. |
| Prompt injection in repository files | Agent does something else? | The agent already has full access; this is the declared ADR-125 non-goal. `paths` and the gate bound the diff, not the intent. |
| Gate is slow or hangs | Blocks a session? | Bounded by `gate_timeout_ms`; killed as a process group; the worktree is kept. |
| Diff mode removes the worktree | Caller loses the patch? | The patch is returned and written to `.agents/code/<id>.patch` before removal. |
| Reconcile pull conflicts | Corrupts the checkout? | Pull is `--ff-only`, only on a clean base checkout; otherwise skipped and reported. |
| Receipt tampered with | Deletes the wrong branch? | Reconcile validates branch/worktree names against the derived task id and the receipt schema; a malformed receipt is `needs_operator`. |

## Alternatives considered

| Alternative | Why rejected |
|---|---|
| Run `code_task` on the worker through `agent_run` | The repo, `gh` and token are on the serve host; the diff would have to cross the text boundary and a second worktree would exist on the worker. ADR-049's axis still holds: a coding CLI is not a worker harness. |
| Add a new job action for coding | A job plan is frozen before the patch exists and a run never waits for a merge; this would either break V33 or turn the conductor into a PR watcher. |
| Reuse `selfdev publish` | It requires a model-authored patch as a step input and a frozen plan; it cannot hand a live worktree to a CLI. |
| Merge automatically after green checks | Merge authority is the owner's; required reviews and protected branches are exactly the cases where automation must stop. |
| Long-running reconcile watch | A process that waits for a human is the failure mode the runtime excludes; cron + `--once` is durable and restart-safe. |
| `git add -A` | The spike showed an agent log and `__pycache__` entering the commit; explicit scope plus an artifact deny-list is the fix. |
| Diff-only tool with no PR | The owner's workflow ends at a merged PR; a patch without a branch/PR leaves the cleanup and the review entirely manual. |
| Server-side harness for the coding CLI | ADR-049 stands; the one-shot full-access child is the declared boundary. |

## Consequences

- One new bundle tool, one operator verb, one config section; no wire, queue, event or core seam
  change.
- Coding work gets a reviewable PR and an auditable local worktree, at the cost of a serve-host
  checkout and a `gh` credential.
- The merge remains a human/CI action; cleanup is eventually consistent (cron) and never deletes
  anything it cannot prove merged.
- A failed task leaves evidence on disk by design; disk usage is bounded by
  `max_concurrent` plus operator cleanup of `needs_operator` receipts.

## Invariants preserved

- The event stream remains the sole truth; no code-task state is stored in it.
- No new KiandProto frame; worker semantics are untouched.
- No new job action and no V33 change.
- The narrow waist holds: the tool and the reconcile verb live in the bundle; the kernel only
  carries the config section.
- Merge authority stays outside the runtime; `code_task` and reconcile never merge.

## Non-goals

- Auto-merge, auto-rebase, conflict resolution, review-comment handling.
- Multi-repository tasks, remote worker checkouts, or tasks that span more than one worktree.
- Interactive steering, transcript streaming or resuming a coding CLI turn.
- A general-purpose sandbox for the coding agent; full access is the declared contract.
- Replacing `selfdev publish` or the worker `agent_run` path.

## Implementation slices

| Slice | Content | Verification |
|---|---|---|
| S1 | `code:` config section and validation; task id derivation; receipt schema; repo/worktree/git port with the advisory lock. | L1 config/derivation/lock tests; L2 git worktree in a scratch repo. |
| S2 | Adapter invocation through the shared runner; staging/scope/artifact rules; commit. | L1 staging matrix; L2 fake adapter + scratch repo. |
| S3 | Gate, diff mode, push, PR creation, adoption and receipts. | L2 scratch repo + local bare remote; L3 real `gh` against a scratch GitHub repo (manual, env-gated). |
| S4 | `kian code reconcile`, PR-state matrix, cleanup ordering, `--json`. | L1 state matrix with a fake `gh`; L2 scratch repo/bare remote; L3 one real merged PR (manual). |
| S5 | Docs: this ADR, SPEC/DESIGN/advanced/runbook, kian-ext ADR, docs map. | `docs_map` and link checks. |
