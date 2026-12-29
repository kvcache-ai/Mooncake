#!/usr/bin/env python3
"""Update the rolling ``e2e-status`` issue and post a comment for each E2E run."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
import os
import re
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

ALL_JOB_LABELS = (
    ("build-wheel-cu13", "Build Wheel (CUDA 13)"),
    ("integration-test", "Integration Test (CUDA / Classic)"),
    ("integration-test-tent", "Integration Test (CUDA / TENT)"),
    ("build-wheel-rocm", "Build Wheel (ROCm)"),
    ("rocm-integration-test", "Integration Test (ROCm)"),
    ("build-wheel-xpu", "Build Wheel (XPU)"),
    ("xpu-integration-test", "Integration Test (XPU)"),
    ("ascend-test", "Integration Test (Ascend)"),
    ("hygon-test", "Integration Test (Hygon HCU)"),
)
OPTIONAL_JOB_KEYS = frozenset(
    {"build-wheel-rocm", "rocm-integration-test", "hygon-test"}
)
FAILURE_STATES = frozenset(
    {"failure", "timed_out", "startup_failure", "action_required"}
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


def _format_badge(result: str) -> str:
    return RESULT_BADGES.get(result, f"❓ {result or 'unknown'}")


def _ordered_jobs(needs: dict[str, dict]) -> list[tuple[str, str, str]]:
    known = {key for key, _ in ALL_JOB_LABELS}
    rows = [
        (key, label, str(needs[key].get("result") or "unknown"))
        for key, label in ALL_JOB_LABELS
        if key in needs
    ]
    for key in sorted(needs):
        if key not in IGNORED_NEED_KEYS and key not in known:
            rows.append((key, key, str(needs[key].get("result") or "unknown")))
    return rows


def _merge_jobs_up_to_attempt(jobs: list[dict], attempt: int) -> list[dict]:
    latest_by_name: dict[str, dict] = {}
    for job in jobs:
        job_attempt = int(job.get("run_attempt") or 1)
        if job_attempt > attempt:
            continue
        name = str(job.get("name") or "")
        prev = latest_by_name.get(name)
        prev_attempt = int(prev.get("run_attempt") or 1) if prev else 0
        if (
            prev is None
            or job_attempt > prev_attempt
            or (
                job_attempt == prev_attempt
                and int(job.get("id") or 0) > int(prev.get("id") or 0)
            )
        ):
            latest_by_name[name] = job
    return list(latest_by_name.values())


def _aggregate_job_states(states: list[str]) -> str:
    if not states:
        return "skipped"
    if any(state in FAILURE_STATES for state in states):
        return "failure"
    if any(state == "cancelled" for state in states):
        return "cancelled"
    if all(state == "skipped" for state in states):
        return "skipped"
    non_skipped = [state for state in states if state != "skipped"]
    if all(state == "success" for state in non_skipped):
        return "success"
    return next((state for state in non_skipped if state != "success"), "unknown")


def build_needs_from_run_jobs(
    api: GitHub,
    *,
    run_id: str,
    attempt: int,
    gate_result: str,
    job_prefix: str = "e2e / ",
) -> dict[str, dict]:
    all_jobs: list[dict] = []
    page = 1
    while True:
        payload = api.request(
            "GET",
            f"actions/runs/{run_id}/jobs?filter=all&per_page=100&page={page}",
        )
        batch = payload.get("jobs") or []
        all_jobs.extend(batch)
        if len(batch) < 100:
            break
        page += 1

    merged = _merge_jobs_up_to_attempt(all_jobs, attempt)

    def states_for(key: str) -> list[str]:
        exact = f"{job_prefix}{key}"
        nested = f"{exact} / "
        return [
            str(job.get("conclusion") or job.get("status") or "unknown")
            for job in merged
            if (name := str(job.get("name") or "")) == exact or name.startswith(nested)
        ]

    needs: dict[str, dict] = {}
    for key, _ in ALL_JOB_LABELS:
        states = states_for(key)
        if key in OPTIONAL_JOB_KEYS and (
            not states or all(state == "skipped" for state in states)
        ):
            continue
        needs[key] = {"result": _aggregate_job_states(states)}
    needs["e2e-gate"] = {"result": gate_result}
    return needs


def _parse_history_rows(body: str) -> list[str]:
    start = body.find(HISTORY_START)
    end = body.find(HISTORY_END)
    if start == -1 or end == -1 or end <= start:
        return []
    return [
        stripped
        for line in body[start + len(HISTORY_START) : end].splitlines()
        if (stripped := line.strip()).startswith("|")
        and not stripped.startswith(("| Time ", "| ---"))
    ]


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
    failed_line = (
        f"**Failed / Incomplete**: {', '.join(f'`{j}`' for j in failed_jobs)}"
        if failed_jobs
        else ""
    )
    job_lines = [
        "| Job | Result |",
        "| --- | --- |",
        *(
            f"| {label} (`{key}`) | {_format_badge(result)} |"
            for key, label, result in jobs
        ),
    ]

    status_cell = "✅ pass" if passed else f"❌ fail ({', '.join(failed_jobs)})"
    history_row = (
        f"| {timestamp_cst} | `{event_name}` | {sha_link} | "
        f"{status_cell} | [#{run_id}]({run_url}) |"
    )
    history_rows = _merge_history_rows(
        _parse_history_rows(previous_body), history_row, run_id
    )

    body = "\n".join(
        [
            "## E2E CI Status Tracker",
            "",
            "Scheduled runs execute at **10:00, 14:00, and 19:00 UTC+8** when "
            "`main` has no passing **E2E Gate** check run on its current commit "
            "(00:00 UTC+8 is covered by **Nightly Build & Test**). Manual full "
            "runs via `workflow_dispatch` on `main` always run and report here.",
            "",
            "### Latest Run",
            "",
            f"- **Status**: {overall}",
            f"- **Time**: {timestamp_cst}",
            f"- **Trigger**: `{event_name}` on `{ref_name}`",
            f"- **Commit**: {sha_link}",
            f"- **Workflow Run**: [#{run_id}]({run_url})",
            *([f"- {failed_line}"] if failed_line else []),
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

    comment_body = (
        "\n".join(
            [
                f"### {overall} — {timestamp_cst} (`{event_name}`)",
                "",
                f"Commit: {sha_link} | Run: [#{run_id}]({run_url})",
                "",
                *job_lines,
                *(["", failed_line] if failed_line else []),
            ]
        )
        + "\n"
    )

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
    return next((item for item in items if "pull_request" not in item), None)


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
    body, comment_body, summary = render_issue_body(
        needs=needs,
        event_name=event_name,
        sha=sha,
        ref_name=ref_name,
        repo_url=repo_url,
        run_id=run_id,
        run_url=run_url,
        now_utc=now_utc,
        previous_body=(tracker or {}).get("body") or "",
    )

    if tracker is None:
        created = api.request(
            "POST",
            "issues",
            {"title": TRACKER_TITLE, "body": body, "labels": [TRACKER_LABEL]},
        )
        number = int(created["number"])
    else:
        number = int(tracker["number"])
        api.request("PATCH", f"issues/{number}", {"body": body})

    api.request("POST", f"issues/{number}/comments", {"body": comment_body})
    return number, summary


def main() -> int:
    server_url = os.environ["GITHUB_SERVER_URL"].rstrip("/")
    repo = os.environ["GITHUB_REPOSITORY"]
    run_id = os.environ["GITHUB_RUN_ID"]
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    repo_url = f"{server_url}/{repo}"
    run_url = f"{repo_url}/actions/runs/{run_id}/attempts/{attempt}"

    sha = os.environ.get("TESTED_SHA", "")
    if sha and not SHA_RE.fullmatch(sha):
        raise ValueError(f"Unexpected commit SHA: {sha!r}")

    api = GitHub()
    needs_raw = os.environ.get("NEEDS_JSON", "").strip()
    if needs_raw:
        needs = json.loads(needs_raw)
    else:
        needs = build_needs_from_run_jobs(
            api,
            run_id=run_id,
            attempt=int(attempt),
            gate_result=os.environ.get("GATE_RESULT", ""),
        )

    number, summary = publish_status(
        api,
        needs=needs,
        event_name=os.environ.get("EVENT_NAME", "unknown"),
        sha=sha,
        ref_name=os.environ.get("GIT_REF_NAME", "main"),
        repo_url=repo_url,
        run_id=run_id,
        run_url=run_url,
        now_utc=datetime.now(timezone.utc),
    )

    if summary_path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary_path, "a", encoding="utf-8") as handle:
            handle.write(summary)
    print(f"Updated E2E status tracker issue #{number}: {repo_url}/issues/{number}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
