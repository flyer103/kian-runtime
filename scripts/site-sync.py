#!/usr/bin/env python3
"""Check the landing page against docs merged since the last site change.

The workflow opens a pull request when this script edits site/index.html. The
live site is not deployed here: release.yml still deploys only a v* tag, so a
merged site-sync pull request goes live with the next release.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PROMPT_FILE = ROOT / "scripts" / "site-sync-prompt.md"
PAGE = ROOT / "site" / "index.html"
ALLOWED_DECISIONS = ("no_change", "update", "needs_human")
MAX_DIFF_CHARS = int(os.environ.get("SITE_SYNC_MAX_DIFF_CHARS", "60000"))
MAX_EDITS = 20
EVIDENCE_RE = re.compile(
    r"^(README\.md|(?:(?:docs|design)/[A-Za-z0-9._/-]+\.md)):(\d+)(?:-(\d+))?$"
)
VERSION_RE = re.compile(r'"softwareVersion"\s*:\s*"([^"]+)"')
VERSION_VALUE_RE = re.compile(r'("softwareVersion"\s*:\s*)"[^"]+"')


def run_git(*args: str) -> str:
    completed = subprocess.run(
        ["git", "-C", str(ROOT), *args], capture_output=True, text=True
    )
    if completed.returncode != 0:
        raise RuntimeError(
            f"git {' '.join(args)} failed: {completed.stderr.strip()}"
        )
    return completed.stdout


def set_output(name: str, value: str) -> None:
    path = os.environ.get("GITHUB_OUTPUT")
    if path:
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(f"{name}={value}\n")


def write_summary(markdown: str) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if path:
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(markdown)


def page_version(html: str) -> str:
    match = VERSION_RE.search(html)
    if not match:
        raise RuntimeError("site/index.html has no softwareVersion")
    return match.group(1)


def normalized_page(html: str) -> str:
    return VERSION_VALUE_RE.sub(r'\1"<version>"', html)


def last_page_content_commit() -> str:
    commits = [
        line.strip()
        for line in run_git(
            "log", "--format=%H", "--", "site/index.html"
        ).splitlines()
        if line.strip()
    ]
    for commit in commits:
        current = run_git("show", f"{commit}:site/index.html")
        try:
            parent = run_git("show", f"{commit}^:site/index.html")
        except RuntimeError:
            parent = ""
        if normalized_page(current) != normalized_page(parent):
            return commit
    raise RuntimeError("no commit changes site/index.html")


def release_check_requested(argv: list[str]) -> bool:
    unknown = [arg for arg in argv if arg != "--release-check"]
    if unknown:
        raise RuntimeError(f"unknown arguments: {' '.join(unknown)}")
    return "--release-check" in argv


def parse_plan(content: str) -> dict:
    text = content.strip()
    if text.startswith("```"):
        text = re.sub(r"^```[A-Za-z]*\s*", "", text)
        text = re.sub(r"\s*```$", "", text)
    try:
        plan = json.loads(text)
    except json.JSONDecodeError as error:
        raise RuntimeError(
            f"model did not return JSON ({error}): {content[:500]!r}"
        ) from error
    if not isinstance(plan, dict):
        raise RuntimeError("model reply is not a JSON object")
    return plan


def call_model(system: str, user: str) -> dict:
    api_key = os.environ.get("SITE_SYNC_API_KEY", "").strip()
    if not api_key:
        raise RuntimeError(
            "SITE_SYNC_API_KEY is not set; add it as a repository secret "
            "(see site/README.md, Automated sync)"
        )
    base_url = (
        os.environ.get("SITE_SYNC_BASE_URL") or "https://api.deepseek.com"
    ).strip().rstrip("/")
    url = (
        base_url
        if base_url.endswith("/chat/completions")
        else base_url + "/chat/completions"
    )
    model = (os.environ.get("SITE_SYNC_MODEL") or "deepseek-flash").strip()
    payload = json.dumps(
        {
            "model": model or "deepseek-flash",
            "temperature": 0,
            "stream": False,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
        }
    ).encode("utf-8")
    last_error = ""
    for attempt in range(3):
        request = urllib.request.Request(
            url,
            data=payload,
            method="POST",
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=300) as response:
                body = json.loads(response.read().decode("utf-8"))
            content = body["choices"][0]["message"]["content"]
            return parse_plan(content)
        except urllib.error.HTTPError as error:
            detail = error.read().decode("utf-8", "replace")[:1000]
            last_error = f"HTTP {error.code}: {detail}"
            if error.code not in (408, 429) and error.code < 500:
                break
        except (urllib.error.URLError, TimeoutError) as error:
            last_error = str(error)
        if attempt < 2:
            time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"model request failed: {last_error}")


def check_evidence(evidence: object, evidence_files: set[str]) -> str:
    if not isinstance(evidence, str):
        raise RuntimeError("edit without evidence")
    value = evidence.strip()
    match = EVIDENCE_RE.match(value)
    if not match:
        raise RuntimeError(
            f"edit evidence {evidence!r} is not a path:line in "
            "README.md, docs/**.md or design/**.md"
        )
    path = match.group(1)
    start = int(match.group(2))
    end = int(match.group(3) or match.group(2))
    if end < start:
        raise RuntimeError(f"edit evidence {value!r} has a reversed line range")
    if path not in evidence_files:
        raise RuntimeError(
            f"edit evidence {path} is not one of the changed docs: "
            f"{sorted(evidence_files)}"
        )
    lines = (ROOT / path).read_text(encoding="utf-8").splitlines()
    if start < 1 or end > len(lines):
        raise RuntimeError(
            f"edit evidence {value} is outside {path} ({len(lines)} lines)"
        )
    return value


def apply_plan(
    plan: dict, html: str, evidence_files: set[str]
) -> tuple[str, str, str, list[dict]]:
    decision = plan.get("decision")
    if decision not in ALLOWED_DECISIONS:
        raise RuntimeError(f"unknown decision: {decision!r}")
    summary = plan.get("summary")
    if not isinstance(summary, str) or not summary.strip():
        raise RuntimeError("model reply has no summary")
    edits = plan.get("edits")
    if not isinstance(edits, list):
        raise RuntimeError("model reply has no edits list")
    if decision != "update":
        if edits:
            raise RuntimeError(f"edits must be empty for decision={decision}")
        return decision, summary.strip(), html, []
    if not edits:
        raise RuntimeError("decision=update requires at least one edit")
    if len(edits) > MAX_EDITS:
        raise RuntimeError(f"too many edits ({len(edits)} > {MAX_EDITS})")

    current = html
    applied = []
    for index, edit in enumerate(edits, start=1):
        if not isinstance(edit, dict):
            raise RuntimeError(f"edit {index} is not an object")
        old = edit.get("old")
        new = edit.get("new")
        why = edit.get("why")
        if not isinstance(old, str) or not old:
            raise RuntimeError(f"edit {index} has no old text")
        if not isinstance(new, str):
            raise RuntimeError(f"edit {index} has no new text")
        if old == new:
            raise RuntimeError(f"edit {index} is a no-op")
        if not isinstance(why, str) or not why.strip():
            raise RuntimeError(f"edit {index} has no why")
        evidence = check_evidence(edit.get("evidence"), evidence_files)
        occurrences = current.count(old)
        if occurrences != 1:
            raise RuntimeError(
                f"edit {index}: old text must occur exactly once in the page "
                f"(found {occurrences})"
            )
        current = current.replace(old, new)
        applied.append(
            {"old": old, "new": new, "evidence": evidence, "why": why.strip()}
        )

    if current == html:
        raise RuntimeError("update produced no change")
    if page_version(html) != page_version(current):
        raise RuntimeError("softwareVersion must not change in a site-sync edit")
    if html.split("<body", 1)[0] != current.split("<body", 1)[0]:
        raise RuntimeError("<head> metadata must not change in a site-sync edit")
    if re.findall(r'\bid="[^"]+"', html) != re.findall(r'\bid="[^"]+"', current):
        raise RuntimeError("section ids/attributes must not change in a site-sync edit")
    if html.count("<script") != current.count("<script"):
        raise RuntimeError("scripts must not change in a site-sync edit")
    if not current.rstrip().endswith("</html>"):
        raise RuntimeError("edited page no longer ends with </html>")
    return decision, summary.strip(), current, applied


def build_user_prompt(
    html: str, readme: str, site_readme: str, base: str, head: str,
    changed: list[str], triggered: list[str],
) -> str:
    diff = run_git(
        "diff", "--no-color", "--unified=3", f"{base}..{head}", "--", *triggered
    )
    if len(diff) > MAX_DIFF_CHARS:
        diff = (
            diff[:MAX_DIFF_CHARS]
            + f"\n\n[diff truncated to {MAX_DIFF_CHARS} characters; "
            "the changed-paths list above is complete]\n"
        )
    commits = run_git("log", "--format=- %h %s", f"{base}..{head}").strip()
    return "\n".join(
        [
            "## Inputs",
            f"Base (last commit touching site/): {base}",
            f"Head: {head}",
            "",
            "Changed paths since base:",
            *(f"- {path}" for path in changed),
            "",
            "Merged commits:",
            commits or "- (none listed)",
            "",
            "=== CURRENT site/index.html ===",
            html,
            "=== CURRENT README.md ===",
            readme,
            "=== CURRENT site/README.md (site conventions) ===",
            site_readme,
            "=== DOC DIFF (changed files: " + ", ".join(triggered) + ") ===",
            diff,
        ]
    )


def build_pr_body(
    summary: str, applied: list[dict], base: str, head: str, changed: list[str]
) -> str:
    commits = run_git("log", "--format=- %h %s", f"{base}..{head}").strip()
    lines = [
        "This pull request was opened automatically by the `site-sync` workflow.",
        "",
        f"**Summary:** {summary}",
        "",
        f"The page was compared with `README.md`, `docs/` and `design/` changes "
        f"merged since `{base[:7]}` (the last commit that changed `site/`).",
        "",
        "## Claim edits",
        "",
    ]
    for index, edit in enumerate(applied, start=1):
        lines.extend(
            [
                f"{index}. **Evidence:** `{edit['evidence']}` — {edit['why']}",
                "",
                "   Before:",
                "",
                "   ```html",
                "   " + edit["old"].replace("\n", "\n   "),
                "   ```",
                "",
                "   After:",
                "",
                "   ```html",
                "   " + edit["new"].replace("\n", "\n   "),
                "   ```",
                "",
            ]
        )
    lines.extend(
        [
            "## Merged commits",
            "",
            commits or "- (none listed)",
            "",
            "Changed paths:",
            *(f"- {path}" for path in changed),
            "",
            "## Review notes",
            "",
            "- Check each edit against the cited line before merging.",
            "- The live site is unchanged by this pull request: `release.yml` "
            "deploys `site/` only from a `v*` tag, so this goes live with the "
            "next release.",
            "- `softwareVersion`, the `<head>` metadata, section ids and "
            "scripts were checked to be unchanged by the workflow.",
        ]
    )
    return "\n".join(lines) + "\n"


def main() -> int:
    try:
        release_check = release_check_requested(sys.argv[1:])
        base = last_page_content_commit()
        head = run_git("rev-parse", "HEAD").strip()
        if base == head:
            if release_check:
                print(
                    "site-sync: page content unchanged since "
                    f"{base[:7]}; release check passes"
                )
                write_summary(
                    "### site-sync: release check passed\n\n"
                    f"The page content has not changed since `{base[:7]}`.\n"
                )
            else:
                print(
                    "site-sync: no changes since the last page content change"
                )
                set_output("decision", "skip")
            return 0
        changed = [
            path
            for path in run_git(
                "diff", "--name-only", f"{base}..{head}"
            ).splitlines()
            if path
        ]
        triggered = [
            path
            for path in changed
            if path == "README.md"
            or (
                path.startswith(("docs/", "design/"))
                and path.endswith(".md")
            )
        ]
        if not triggered:
            if release_check:
                print(
                    "site-sync: no README/docs/design changes since the last "
                    "page content change; release check passes"
                )
                write_summary(
                    "### site-sync: release check passed\n\n"
                    "No `README.md`, `docs/` or `design/` change since the "
                    f"last page content change (`{base[:7]}`).\n"
                )
                return 0
            print("site-sync: no README/docs/design changes; page untouched")
            write_summary(
                "### site-sync\n\nNo `README.md`, `docs/` or `design/` change "
                "since the last site change; page untouched.\n"
            )
            set_output("decision", "skip")
            return 0

        evidence_files = {path for path in triggered if (ROOT / path).is_file()}
        html = PAGE.read_text(encoding="utf-8")
        user = build_user_prompt(
            html=html,
            readme=(ROOT / "README.md").read_text(encoding="utf-8"),
            site_readme=(ROOT / "site" / "README.md").read_text(encoding="utf-8"),
            base=base,
            head=head,
            changed=changed,
            triggered=triggered,
        )
        plan = call_model(
            PROMPT_FILE.read_text(encoding="utf-8"), user
        )
        decision, summary, new_html, applied = apply_plan(
            plan, html, evidence_files
        )
        print(f"site-sync: decision={decision}: {summary}")
        if release_check:
            if decision == "no_change":
                write_summary(
                    f"### site-sync: release check passed\n\n{summary}\n"
                )
                return 0
            for edit in applied:
                print(f"  proposed edit {edit['evidence']}: {edit['why']}")
            reason = (
                "the landing page is stale"
                if decision == "update"
                else "the landing page needs a person"
            )
            write_summary(
                f"### site-sync: release blocked\n\n{reason}: {summary}\n"
            )
            print(
                "::error::Release blocked: "
                + reason
                + ": "
                + summary.rstrip(". ")
                + ". Merge the site-sync pull request (or run "
                "'gh workflow run site-sync.yml --ref main' to create one), "
                "then move the release tag to the synced commit and re-run "
                "this workflow."
            )
            return 1
        if decision == "update":
            PAGE.write_text(new_html, encoding="utf-8")
            body_path = os.environ.get(
                "SITE_SYNC_PR_BODY", "/tmp/site-sync-pr-body.md"
            )
            Path(body_path).write_text(
                build_pr_body(summary, applied, base, head, changed),
                encoding="utf-8",
            )
            write_summary(
                f"### site-sync: update\n\n{summary}\n\n"
                f"{len(applied)} edit(s) written to `site/index.html`.\n"
            )
        elif decision == "needs_human":
            print("::warning::" + summary)
            write_summary(
                f"### site-sync: needs_human\n\n{summary}\n\n"
                "No pull request was opened; a person needs to update the page.\n"
            )
        else:
            write_summary(f"### site-sync: no_change\n\n{summary}\n")
        set_output("decision", decision)
        return 0
    except Exception as error:  # noqa: BLE001 - the workflow must report any failure
        print(f"::error::{error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
