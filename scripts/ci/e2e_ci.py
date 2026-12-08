#!/usr/bin/env python3
"""Trusted controller helpers for the scheduled E2E CI workflow.

Subcommands:
  check   Decide whether a scheduled E2E run should execute or skip because the
          current commit already passed its most recent completed E2E run.
  report  Update the single rolling ``e2e-status`` tracking issue and post a
          concise comment for each completed run.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request


TRACKER_LABEL = "e2e-status"
TRACKER_LABEL_COLOR = "1d76db"
TRACKER_LABEL_DESCRIPTION = "Rolling status tracker for E2E CI runs"
TRACKER_TITLE = "E2E CI Status"
HISTORY_START = "<!-- e2e-history-start -->"
HISTORY_END = "<!-- e2e-history-end -->"
MAX_HISTORY_ROWS = 20
MAX_RETRIES = 3
RETRY_BACKOFF_SECONDS = (2, 4)
CST = timezone(timedelta(hours=8))
SHA_RE = re.compile(r"^[0-9a-f]{40}$")
IGNORED_NEED_KEYS = frozenset({"e2e-gate", "prepare"})

JOB_LABELS = (
    ("build-wheel-cu13", "Build Wheel (CUDA 13)"),
    ("integration-test", "Integration Test (CUDA / Classic)"),
    ("integration-test-tent", "Integration Test (CUDA / TENT)"),
    ("build-wheel-rocm", "Build Wheel (ROCm)"),
    ("rocm-integration-test", "Integration Test (ROCm)"),
    ("build-wheel-xpu", "Build Wheel (XPU)"),
    ("xpu-integration-test", "Integration Test (XPU)"),
    ("ascend-test", "Integration Test (Ascend)"),
)
RESULT_BADGES = {
    "success": "✅ success",
    "failure": "❌ failure",
    "cancelled": "⚠️ cancelled",
    "skipped": "⏭️ skipped",
}


class GitHub:
    def __init__(self) -> None:
        self.api_url = os.environ["GITHUB_API_URL"].rstrip("/")
        self.token = os.environ["GH_TOKEN"]
        self.repo = os.environ["GITHUB_REPOSITORY"]

    def request(self, method: str, path: str, data: dict | None = None):
        url = f"{self.api_url}/repos/{self.repo}/{path}"
        body = json.dumps(data).encode() if data is not None else None
        headers = {
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        if body is not None:
            headers["Content-Type"] = "application/json"

        for attempt in range(1, MAX_RETRIES + 1):
            req = urllib.request.Request(url, data=body, method=method, headers=headers)
            try:
                with urllib.request.urlopen(req, timeout=30) as response:
                    raw = response.read()
                    return json.loads(raw) if raw else {}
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


def should_run_e2e(
    api: GitHub | None,
    *,
    event_name: str,
    head_sha: str,
    ref_name: str,
    workflow_file: str,
    run_number: int | None,
) -> tuple[bool, str]:
    if event_name != "schedule":
        return True, f"event '{event_name}' always runs E2E"
    if not SHA_RE.fullmatch(head_sha) or api is None or run_number is None:
        return True, "missing commit or workflow metadata; running E2E"

    encoded_workflow = urllib.parse.quote(workflow_file, safe="")
    query = urllib.parse.urlencode(
        {
            "branch": ref_name,
            "status": "completed",
            "per_page": 100,
        }
    )
    try:
        payload = api.request(
            "GET", f"actions/workflows/{encoded_workflow}/runs?{query}"
        )
        runs = payload.get("workflow_runs")
        if not isinstance(runs, list):
            raise ValueError("Unexpected workflow_runs payload from GitHub API")
    except (
        OSError,
        urllib.error.URLError,
        ValueError,
        json.JSONDecodeError,
    ) as exc:
        print(
            f"Warning: failed to query prior E2E runs: {exc}; running E2E.",
            file=sys.stderr,
        )
        return True, "failed to query prior E2E runs; running conservatively"

    prior_for_sha = sorted(
        (
            run
            for run in runs
            if isinstance(run.get("run_number"), int)
            and run["run_number"] < run_number
            and run.get("head_sha") == head_sha
            and run.get("conclusion") != "cancelled"
        ),
        key=lambda run: run["run_number"],
        reverse=True,
    )
    if not prior_for_sha:
        return True, f"no completed E2E run found for {head_sha[:7]}"

    latest = prior_for_sha[0]
    if latest.get("conclusion") == "success":
        prev_id = latest.get("id", "unknown")
        return (
            False,
            f"skipping scheduled E2E: commit {head_sha[:7]} already passed "
            f"in run #{prev_id} (workflow run #{latest['run_number']})",
        )
    return (
        True,
        f"re-running scheduled E2E: latest run #{latest['run_number']} for "
        f"{head_sha[:7]} ended with '{latest.get('conclusion')}'",
    )


def _format_badge(result: str) -> str:
    return RESULT_BADGES.get(result, f"❓ {result or 'unknown'}")


def _ordered_jobs(needs: dict[str, dict]) -> list[tuple[str, str, str]]:
    known = {key for key, _ in JOB_LABELS}
    rows: list[tuple[str, str, str]] = []
    for key, label in JOB_LABELS:
        if key in needs:
            rows.append((key, label, str(needs[key].get("result") or "unknown")))
    for key in sorted(needs):
        if key in IGNORED_NEED_KEYS or key in known:
            continue
        rows.append((key, key, str(needs[key].get("result") or "unknown")))
    return rows


def _parse_history_rows(body: str) -> list[str]:
    start = body.find(HISTORY_START)
    end = body.find(HISTORY_END)
    if start == -1 or end == -1 or end <= start:
        return []
    section = body[start + len(HISTORY_START) : end]
    rows = []
    for line in section.splitlines():
        stripped = line.strip()
        if not stripped.startswith("|"):
            continue
        if stripped.startswith("| Time ") or stripped.startswith("| ---"):
            continue
        rows.append(stripped)
    return rows


def _build_history_row(
    *,
    timestamp_cst: str,
    event_name: str,
    sha: str,
    repo_url: str,
    run_id: str,
    run_url: str,
    passed: bool,
    failed_jobs: list[str],
) -> str:
    short_sha = sha[:7] if sha else "unknown"
    sha_link = f"[`{short_sha}`]({repo_url}/commit/{sha})" if sha else f"`{short_sha}`"
    status = "✅ pass" if passed else f"❌ fail ({', '.join(failed_jobs)})"
    return (
        f"| {timestamp_cst} | `{event_name}` | {sha_link} | "
        f"{status} | [#{run_id}]({run_url}) |"
    )


def _merge_history_rows(
    existing_rows: list[str], new_row: str, run_id: str
) -> list[str]:
    run_marker = f"/actions/runs/{run_id}/"
    filtered = [row for row in existing_rows if run_marker not in row]
    return [new_row, *filtered][:MAX_HISTORY_ROWS]


def render_issue_body(
    *,
    needs: dict[str, dict],
    event_name: str,
    sha: str,
    ref_name: str,
    repo_url: str,
    run_id: str,
    run_url: str,
    now_utc: datetime,
    previous_body: str = "",
) -> tuple[str, str, str]:
    jobs = _ordered_jobs(needs)
    gate_result = str(needs.get("e2e-gate", {}).get("result") or "")
    failed_jobs = [key for key, _, result in jobs if result != "success"]
    passed = gate_result == "success" and not failed_jobs
    if not passed and not failed_jobs:
        failed_jobs = [f"e2e-gate ({gate_result or 'unknown'})"]

    timestamp_cst = now_utc.astimezone(CST).strftime("%Y-%m-%d %H:%M UTC+8")
    short_sha = sha[:7] if sha else "unknown"
    sha_link = f"[`{short_sha}`]({repo_url}/commit/{sha})" if sha else f"`{short_sha}`"
    overall = "✅ Passing" if passed else "❌ Failing"

    job_lines = [
        "| Job | Result |",
        "| --- | --- |",
        *(
            f"| {label} (`{key}`) | {_format_badge(result)} |"
            for key, label, result in jobs
        ),
    ]

    history_row = _build_history_row(
        timestamp_cst=timestamp_cst,
        event_name=event_name,
        sha=sha,
        repo_url=repo_url,
        run_id=run_id,
        run_url=run_url,
        passed=passed,
        failed_jobs=failed_jobs,
    )
    history_rows = _merge_history_rows(
        _parse_history_rows(previous_body), history_row, run_id
    )

    body = "\n".join(
        [
            "## E2E CI Status Tracker",
            "",
            "Scheduled runs execute at **10:00, 14:00, and 19:00 UTC+8** when "
            "`main` has new commits since the last passing E2E run (00:00 UTC+8 "
            "is covered by **Nightly Build & Test**). Manual runs via "
            "`workflow_dispatch` on `main` always run and report here.",
            "",
            "### Latest Run",
            "",
            f"- **Status**: {overall}",
            f"- **Time**: {timestamp_cst}",
            f"- **Trigger**: `{event_name}` on `{ref_name}`",
            f"- **Commit**: {sha_link}",
            f"- **Workflow Run**: [#{run_id}]({run_url})",
            *(
                [
                    f"- **Failed / Incomplete**: "
                    f"{', '.join(f'`{j}`' for j in failed_jobs)}"
                ]
                if failed_jobs
                else []
            ),
            "",
            *job_lines,
            "",
            "### Recent Runs",
            "",
            HISTORY_START,
            "| Time (UTC+8) | Trigger | Commit | Result | Run |",
            "| --- | --- | --- | --- | --- |",
            *history_rows,
            HISTORY_END,
            "",
        ]
    )

    comment_lines = [
        f"### {overall} — {timestamp_cst} (`{event_name}`)",
        "",
        f"Commit: {sha_link} | Run: [#{run_id}]({run_url})",
        "",
        *job_lines,
    ]
    if failed_jobs:
        comment_lines.extend(
            [
                "",
                f"**Failed / Incomplete**: {', '.join(f'`{j}`' for j in failed_jobs)}",
            ]
        )
    comment_body = "\n".join(comment_lines) + "\n"

    summary = "\n".join(
        [
            f"## E2E CI Status: {overall}",
            "",
            f"- **Time**: {timestamp_cst}",
            f"- **Commit**: {sha_link}",
            f"- **Trigger**: `{event_name}`",
            "",
            *job_lines,
            "",
        ]
    )
    return body, comment_body, summary


def ensure_label(api: GitHub) -> None:
    encoded = urllib.parse.quote(TRACKER_LABEL, safe="")
    try:
        api.request("GET", f"labels/{encoded}")
        return
    except urllib.error.HTTPError as exc:
        if exc.code != 404:
            raise
    try:
        api.request(
            "POST",
            "labels",
            {
                "name": TRACKER_LABEL,
                "color": TRACKER_LABEL_COLOR,
                "description": TRACKER_LABEL_DESCRIPTION,
            },
        )
    except urllib.error.HTTPError as exc:
        if exc.code != 422:
            raise


def find_tracker_issue(api: GitHub) -> dict | None:
    query = urllib.parse.urlencode(
        {
            "state": "open",
            "labels": TRACKER_LABEL,
            "sort": "created",
            "direction": "asc",
            "per_page": 10,
        }
    )
    items = api.request("GET", f"issues?{query}")
    for item in items:
        if "pull_request" not in item:
            return item
    return None


def publish_status(
    api: GitHub,
    *,
    needs: dict[str, dict],
    event_name: str,
    sha: str,
    ref_name: str,
    repo_url: str,
    run_id: str,
    run_url: str,
    now_utc: datetime,
) -> tuple[int, str]:
    ensure_label(api)
    tracker = find_tracker_issue(api)
    previous_body = (tracker or {}).get("body") or ""
    body, comment_body, summary = render_issue_body(
        needs=needs,
        event_name=event_name,
        sha=sha,
        ref_name=ref_name,
        repo_url=repo_url,
        run_id=run_id,
        run_url=run_url,
        now_utc=now_utc,
        previous_body=previous_body,
    )

    if tracker is None:
        created = api.request(
            "POST",
            "issues",
            {
                "title": TRACKER_TITLE,
                "body": body,
                "labels": [TRACKER_LABEL],
            },
        )
        number = int(created["number"])
    else:
        number = int(tracker["number"])
        api.request("PATCH", f"issues/{number}", {"body": body})

    api.request("POST", f"issues/{number}/comments", {"body": comment_body})
    return number, summary


def _append_file(path: str | None, content: str) -> None:
    if path:
        with open(path, "a", encoding="utf-8") as handle:
            handle.write(content)


def _cmd_check() -> int:
    run_number_raw = os.environ.get("RUN_NUMBER", "")
    run_number = int(run_number_raw) if run_number_raw.isdecimal() else None
    api = (
        GitHub()
        if os.environ.get("GITHUB_API_URL")
        and os.environ.get("GITHUB_REPOSITORY")
        and os.environ.get("GH_TOKEN")
        else None
    )
    should_run, reason = should_run_e2e(
        api,
        event_name=os.environ.get("EVENT_NAME", ""),
        head_sha=os.environ.get("HEAD_SHA", ""),
        ref_name=os.environ.get("REF_NAME", "main"),
        workflow_file=os.environ.get("WORKFLOW_FILE", "e2e-ci.yml"),
        run_number=run_number,
    )
    print(reason)
    _append_file(
        os.environ.get("GITHUB_OUTPUT"),
        f"should_run={'true' if should_run else 'false'}\n",
    )
    if not should_run:
        _append_file(os.environ.get("GITHUB_STEP_SUMMARY"), f"{reason}\n")
    return 0


def _cmd_report() -> int:
    needs = json.loads(os.environ["NEEDS_JSON"])
    server_url = os.environ["GITHUB_SERVER_URL"].rstrip("/")
    repo = os.environ["GITHUB_REPOSITORY"]
    run_id = os.environ["GITHUB_RUN_ID"]
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    repo_url = f"{server_url}/{repo}"
    run_url = f"{repo_url}/actions/runs/{run_id}/attempts/{attempt}"

    sha = os.environ.get("TESTED_SHA", "")
    if sha and not SHA_RE.fullmatch(sha):
        raise ValueError(f"Unexpected commit SHA: {sha!r}")

    number, summary = publish_status(
        GitHub(),
        needs=needs,
        event_name=os.environ.get("EVENT_NAME", "unknown"),
        sha=sha,
        ref_name=os.environ.get("GIT_REF_NAME", "main"),
        repo_url=repo_url,
        run_id=run_id,
        run_url=run_url,
        now_utc=datetime.now(timezone.utc),
    )

    _append_file(os.environ.get("GITHUB_STEP_SUMMARY"), summary)
    print(f"Updated E2E status tracker issue #{number}: {repo_url}/issues/{number}")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("check", "report"))
    args = parser.parse_args()
    if args.phase == "check":
        return _cmd_check()
    return _cmd_report()


if __name__ == "__main__":
    raise SystemExit(main())
