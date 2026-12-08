#!/usr/bin/env python3
"""Resolve git diff base and path-filter inputs for CI workflows.

For branch pushes with ``concurrency: cancel-in-progress: false``, rapid merges
coalesce into a single pending run and supersede intermediate push runs. When
the immediately preceding push run(s) were skipped or cancelled, this script
widens the comparison base back to the last non-skipped push run on the same
workflow and branch so superseded commits remain covered.
"""

from __future__ import annotations

from collections.abc import Callable
import dataclasses
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request


ZERO_SHA = "0" * 40
SHA_RE = re.compile(r"^[0-9a-f]{40}$")
SKIPPED_CONCLUSIONS = frozenset({"cancelled", "skipped", "startup_failure"})
PER_PAGE = 100
MAX_PAGES = 3


@dataclasses.dataclass(frozen=True)
class BaseResolution:
    base_ref: str
    filter_base: str
    filter_ref: str
    select_all: bool


def fetch_push_runs(
    *,
    api_url: str,
    repository: str,
    workflow_file: str,
    ref_name: str,
    token: str,
    page: int,
) -> list[dict]:
    encoded_workflow = urllib.parse.quote(workflow_file, safe="")
    query = urllib.parse.urlencode(
        {
            "branch": ref_name,
            "event": "push",
            "per_page": PER_PAGE,
            "page": page,
        }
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
    request = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(request, timeout=30) as response:
        payload = json.load(response)
    runs = payload.get("workflow_runs")
    if not isinstance(runs, list):
        raise ValueError("Unexpected workflow_runs payload from GitHub API")
    return runs


def is_git_ancestor(base_sha: str, head: str = "HEAD") -> bool:
    result = subprocess.run(
        ["git", "merge-base", "--is-ancestor", base_sha, head],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    return result.returncode == 0


def is_skipped_run(run: dict) -> bool:
    return (
        run.get("status") == "completed"
        and run.get("conclusion") in SKIPPED_CONCLUSIONS
    )


def find_coalesced_push_base(
    *,
    current_run_number: int,
    head_sha: str,
    fetch_page: Callable[[int], list[dict]],
    is_ancestor: Callable[[str], bool],
) -> tuple[str | None, bool, str]:
    saw_prior = False
    saw_skipped = False
    exhausted_history = False

    for page in range(1, MAX_PAGES + 1):
        try:
            batch = fetch_page(page)
        except (
            OSError,
            urllib.error.URLError,
            ValueError,
            json.JSONDecodeError,
        ) as exc:
            print(
                f"Warning: failed to query prior push runs (page {page}): {exc}; "
                "falling back to full path selection.",
                file=sys.stderr,
            )
            return None, True, "api-error"

        ordered = sorted(
            (run for run in batch if isinstance(run.get("run_number"), int)),
            key=lambda run: run["run_number"],
            reverse=True,
        )
        for run in ordered:
            if run["run_number"] >= current_run_number:
                continue
            saw_prior = True
            if is_skipped_run(run):
                saw_skipped = True
                continue
            if not saw_skipped:
                return None, False, "no-skipped-runs"

            candidate = str(run.get("head_sha") or "")
            if not SHA_RE.fullmatch(candidate):
                return None, True, "invalid-anchor-sha"
            if head_sha and candidate == head_sha:
                continue
            if not is_ancestor(candidate):
                return None, True, "non-ancestor-anchor"
            return candidate, False, f"widened-to-run-{run['run_number']}"

        if len(batch) < PER_PAGE:
            exhausted_history = True
            break

    if saw_skipped:
        return None, True, "skipped-without-anchor"
    if not saw_prior and not exhausted_history:
        return None, True, "prior-runs-beyond-window"
    return None, False, "no-prior-runs"


def resolve_base(
    *,
    event_name: str,
    pr_base_ref: str = "",
    event_before: str = "",
    default_branch: str = "main",
    head_sha: str = "",
    git_ref: str = "",
    ref_name: str = "",
    workflow_file: str = "",
    run_number: int | None = None,
    fetch_page: Callable[[int], list[dict]] | None = None,
    is_ancestor: Callable[[str], bool] = is_git_ancestor,
) -> BaseResolution:
    if event_name == "pull_request":
        return BaseResolution(
            base_ref=f"origin/{pr_base_ref}",
            filter_base="",
            filter_ref="",
            select_all=False,
        )
    if event_name == "workflow_dispatch":
        return BaseResolution(
            base_ref=f"origin/{default_branch}",
            filter_base="",
            filter_ref="",
            select_all=True,
        )
    if event_before == ZERO_SHA:
        return BaseResolution(
            base_ref=f"origin/{default_branch}",
            filter_base=git_ref,
            filter_ref="",
            select_all=False,
        )

    default_base = event_before or "HEAD^"
    if (
        event_name == "push"
        and fetch_page is not None
        and run_number is not None
        and ref_name
        and workflow_file
    ):
        anchor_sha, select_all, reason = find_coalesced_push_base(
            current_run_number=run_number,
            head_sha=head_sha,
            fetch_page=fetch_page,
            is_ancestor=is_ancestor,
        )
        print(f"Push base resolution: {reason}")
        if select_all:
            return BaseResolution(
                base_ref=default_base,
                filter_base="",
                filter_ref="",
                select_all=True,
            )
        if anchor_sha is not None:
            return BaseResolution(
                base_ref=anchor_sha,
                filter_base=anchor_sha,
                filter_ref=head_sha,
                select_all=False,
            )

    return BaseResolution(
        base_ref=default_base,
        filter_base=git_ref if event_name == "push" else "",
        filter_ref="",
        select_all=False,
    )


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
    token = os.environ.get("GH_TOKEN", "")
    api_url = os.environ.get("GITHUB_API_URL", "https://api.github.com")

    run_number = int(run_number_raw) if run_number_raw.isdecimal() else None
    fetch_page: Callable[[int], list[dict]] | None = None
    if repository and workflow_file and ref_name and run_number is not None:

        def fetch_page(page: int) -> list[dict]:
            return fetch_push_runs(
                api_url=api_url,
                repository=repository,
                workflow_file=workflow_file,
                ref_name=ref_name,
                token=token,
                page=page,
            )

    resolution = resolve_base(
        event_name=os.environ.get("EVENT_NAME", ""),
        pr_base_ref=os.environ.get("PR_BASE_REF", ""),
        event_before=os.environ.get("EVENT_BEFORE", ""),
        default_branch=os.environ.get("DEFAULT_BRANCH", "main"),
        head_sha=os.environ.get("HEAD_SHA", ""),
        git_ref=os.environ.get("GIT_REF", ""),
        ref_name=ref_name,
        workflow_file=workflow_file,
        run_number=run_number,
        fetch_page=fetch_page,
    )

    print(f"Comparing against: {resolution.base_ref}")
    if github_env := os.environ.get("GITHUB_ENV"):
        _write_kv(github_env, {"BASE_REF": resolution.base_ref})
    if github_output := os.environ.get("GITHUB_OUTPUT"):
        _write_kv(
            github_output,
            {
                "base_ref": resolution.base_ref,
                "filter_base": resolution.filter_base,
                "filter_ref": resolution.filter_ref,
                "select_all": "true" if resolution.select_all else "false",
            },
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
