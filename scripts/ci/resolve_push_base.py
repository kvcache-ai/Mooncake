#!/usr/bin/env python3
"""Resolve git diff base and path-filter mode for CI workflows.

For branch pushes with ``concurrency: cancel-in-progress: false``, rapid merges
coalesce into a single pending run and supersede intermediate push runs. When
preceding push run(s) were cancelled, skipped, or still unfinished, this script
widens the comparison base back to the last completed non-skipped push run on
the same workflow and branch so superseded commits remain covered.
"""

from __future__ import annotations

from collections.abc import Callable
import functools
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request


ZERO_SHA = "0" * 40
SHA_RE = re.compile(r"^[0-9a-f]{40}$")
ANCHOR_CONCLUSIONS = frozenset({"success", "failure", "timed_out", "neutral"})
PER_PAGE = 30
MAX_RETRIES = 3
RETRY_BACKOFF_SECONDS = (2, 4)


def fetch_push_runs(
    api_url: str, repository: str, workflow_file: str, ref_name: str, token: str
) -> list[dict]:
    encoded_workflow = urllib.parse.quote(workflow_file, safe="")
    query = urllib.parse.urlencode(
        {"branch": ref_name, "event": "push", "per_page": PER_PAGE}
    )
    url = (
        f"{api_url.rstrip('/')}/repos/{repository}/actions/workflows/"
        f"{encoded_workflow}/runs?{query}"
    )
    headers = {
        "Accept": "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    for attempt in range(1, MAX_RETRIES + 1):
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=30) as response:
                runs = json.load(response).get("workflow_runs")
            break
        except urllib.error.HTTPError as exc:
            if exc.code >= 500 and attempt < MAX_RETRIES:
                time.sleep(RETRY_BACKOFF_SECONDS[attempt - 1])
                continue
            raise
        except OSError:
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_BACKOFF_SECONDS[attempt - 1])
                continue
            raise
    if not isinstance(runs, list):
        raise ValueError("Unexpected workflow_runs payload from GitHub API")
    return runs


def is_git_ancestor(base_sha: str, head: str = "HEAD") -> bool:
    return (
        subprocess.run(
            ["git", "merge-base", "--is-ancestor", base_sha, head],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        ).returncode
        == 0
    )


def first_parent_distance(base_sha: str, head: str = "HEAD") -> int | None:
    res = subprocess.run(
        ["git", "rev-list", "--first-parent", "--count", f"{base_sha}..{head}"],
        capture_output=True,
        text=True,
        check=False,
    )
    text = res.stdout.strip()
    return int(text) if res.returncode == 0 and text.isdecimal() else None


def resolve_parent(sha: str) -> str | None:
    res = subprocess.run(
        ["git", "rev-parse", "--verify", "--quiet", f"{sha}^"],
        capture_output=True,
        text=True,
        check=False,
    )
    parent = res.stdout.strip()
    return parent if res.returncode == 0 and SHA_RE.fullmatch(parent) else None


def is_anchor_run(run: dict) -> bool:
    return (
        run.get("status") == "completed" and run.get("conclusion") in ANCHOR_CONCLUSIONS
    )


def _fallback_skipped_base(
    skipped_runs: list[dict],
    is_ancestor: Callable[[str], bool],
    distance: Callable[[str], int | None],
    parent_of: Callable[[str], str | None],
) -> str | None:
    """Use the parent of the earliest reachable skipped push run within the window."""
    for run in reversed(skipped_runs):
        sha = str(run.get("head_sha") or "")
        if not SHA_RE.fullmatch(sha):
            continue
        parent = parent_of(sha)
        if not parent or not SHA_RE.fullmatch(parent) or not is_ancestor(parent):
            continue
        commits = distance(parent)
        if commits is not None and commits > PER_PAGE:
            continue
        return parent
    return None


def find_coalesced_push_base(
    *,
    current_run_number: int,
    head_sha: str,
    fetch_runs: Callable[[], list[dict]],
    is_ancestor: Callable[[str], bool],
    distance: Callable[[str], int | None] = first_parent_distance,
    parent_of: Callable[[str], str | None] = resolve_parent,
) -> tuple[str | None, bool, str]:
    try:
        batch = fetch_runs()
    except (OSError, urllib.error.URLError, ValueError, json.JSONDecodeError) as exc:
        print(
            f"Warning: failed to query prior push runs: {exc}; "
            "falling back to full path selection.",
            file=sys.stderr,
        )
        return None, True, "api-error"

    prior = sorted(
        (
            r
            for r in batch
            if isinstance(r.get("run_number"), int)
            and r["run_number"] < current_run_number
        ),
        key=lambda r: r["run_number"],
        reverse=True,
    )
    if not prior:
        if len(batch) >= PER_PAGE:
            return None, True, "prior-runs-beyond-window"
        return None, False, "no-prior-runs"
    if is_anchor_run(prior[0]):
        return None, False, "no-skipped-runs"

    skipped_runs = [prior[0]]
    for run in prior[1:]:
        if not is_anchor_run(run):
            skipped_runs.append(run)
            continue
        candidate = str(run.get("head_sha") or "")
        if not SHA_RE.fullmatch(candidate):
            return (
                _fallback_skipped_base(skipped_runs, is_ancestor, distance, parent_of),
                True,
                "invalid-anchor-sha",
            )
        if head_sha and candidate == head_sha:
            continue
        if not is_ancestor(candidate):
            return (
                _fallback_skipped_base(skipped_runs, is_ancestor, distance, parent_of),
                True,
                "non-ancestor-anchor",
            )
        commits = distance(candidate)
        if commits is not None and commits > PER_PAGE:
            return (
                _fallback_skipped_base(skipped_runs, is_ancestor, distance, parent_of),
                True,
                f"anchor-too-far-{commits}",
            )
        return candidate, False, f"widened-to-run-{run['run_number']}"

    return (
        _fallback_skipped_base(skipped_runs, is_ancestor, distance, parent_of),
        True,
        "skipped-without-anchor",
    )


def _safe_push_base(
    event_before: str,
    default_branch: str,
    head_sha: str,
    is_ancestor: Callable[[str], bool],
) -> tuple[str, bool]:
    if not event_before:
        return "HEAD^", False
    if not head_sha or (SHA_RE.fullmatch(event_before) and is_ancestor(event_before)):
        return event_before, False
    for fallback in ("HEAD^", f"origin/{default_branch}", "HEAD"):
        if is_ancestor(fallback):
            return fallback, True
    return "HEAD", True


def resolve_base(
    *,
    event_name: str,
    pr_base_ref: str = "",
    event_before: str = "",
    default_branch: str = "main",
    head_sha: str = "",
    ref_name: str = "",
    workflow_file: str = "",
    run_number: int | None = None,
    fetch_runs: Callable[[], list[dict]] | None = None,
    is_ancestor: Callable[[str], bool] = is_git_ancestor,
    distance: Callable[[str], int | None] = first_parent_distance,
    parent_of: Callable[[str], str | None] = resolve_parent,
) -> tuple[str, bool]:
    """Return ``(base_ref, select_all)``."""
    if event_name == "pull_request":
        return f"origin/{pr_base_ref}", False
    if event_name == "workflow_dispatch" or event_before == ZERO_SHA:
        return f"origin/{default_branch}", True

    safe_base, select_all = _safe_push_base(
        event_before, default_branch, head_sha, is_ancestor
    )
    anchor_sha: str | None = None
    if (
        event_name == "push"
        and fetch_runs is not None
        and run_number is not None
        and ref_name
        and workflow_file
    ):
        anchor_sha, widened_select_all, reason = find_coalesced_push_base(
            current_run_number=run_number,
            head_sha=head_sha,
            fetch_runs=fetch_runs,
            is_ancestor=is_ancestor,
            distance=distance,
            parent_of=parent_of,
        )
        print(f"Push base resolution: {reason}")
        if widened_select_all:
            select_all = True
        elif anchor_sha is not None:
            # A validated ancestor anchor overrides an unreachable event_before.
            select_all = False

    return anchor_sha or safe_base, select_all


def _write_kv(path: str, items: dict[str, str]) -> None:
    with open(path, "a", encoding="utf-8") as handle:
        for key, value in items.items():
            if "\n" in value or "\r" in value:
                raise ValueError(f"Refusing to write multiline value for {key}")
            handle.write(f"{key}={value}\n")


def main() -> int:
    repository = os.environ.get("GITHUB_REPOSITORY", "")
    workflow_file = os.environ.get("WORKFLOW_FILE", "")
    ref_name = os.environ.get("REF_NAME", "")
    run_number_raw = os.environ.get("RUN_NUMBER", "")
    run_number = int(run_number_raw) if run_number_raw.isdecimal() else None

    fetch_runs: Callable[[], list[dict]] | None = None
    if repository and workflow_file and ref_name and run_number is not None:
        fetch_runs = functools.partial(
            fetch_push_runs,
            os.environ.get("GITHUB_API_URL", "https://api.github.com"),
            repository,
            workflow_file,
            ref_name,
            os.environ.get("GH_TOKEN", ""),
        )

    base_ref, select_all = resolve_base(
        event_name=os.environ.get("EVENT_NAME", ""),
        pr_base_ref=os.environ.get("PR_BASE_REF", ""),
        event_before=os.environ.get("EVENT_BEFORE", ""),
        default_branch=os.environ.get("DEFAULT_BRANCH", "main"),
        head_sha=os.environ.get("HEAD_SHA", ""),
        ref_name=ref_name,
        workflow_file=workflow_file,
        run_number=run_number,
        fetch_runs=fetch_runs,
    )

    print(f"Comparing against: {base_ref}")
    if github_env := os.environ.get("GITHUB_ENV"):
        _write_kv(github_env, {"BASE_REF": base_ref})
    if github_output := os.environ.get("GITHUB_OUTPUT"):
        _write_kv(
            github_output,
            {"base_ref": base_ref, "select_all": "true" if select_all else "false"},
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
