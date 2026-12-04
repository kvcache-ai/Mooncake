"""Trusted PR-comment authorization and commit-status reporting.

Run only from the workflow revision on the default branch, in jobs that never
check out or execute PR code. The build jobs receive only immutable revisions
and booleans, and cannot use this job's write token.
"""

import argparse
import fnmatch
import json
import os
from pathlib import Path
import re
import subprocess
import urllib.error
import urllib.request


COMMANDS = {"/ci": False, "/ci heavy": True, "/ci all": True}
ORDINARY = "Ordinary CI"
HEAVY = "Heavy CI"
GROUPS = ("src", "tent", "store_rs", "macos", "docs")
SHA = re.compile(r"[0-9a-f]{40}")
ROOT = Path(__file__).resolve().parents[2]


class GitHub:
    def __init__(self):
        self.api_url = os.environ["GITHUB_API_URL"]
        self.token = os.environ["GH_TOKEN"]
        self.repo = os.environ["GITHUB_REPOSITORY"]

    def request(self, method, path, data=None):
        request = urllib.request.Request(
            f"{self.api_url}/repos/{self.repo}/{path}",
            data=json.dumps(data).encode() if data is not None else None,
            method=method,
            headers={
                "Authorization": f"Bearer {self.token}",
                "Accept": "application/vnd.github+json",
                "Content-Type": "application/json",
                "X-GitHub-Api-Version": "2022-11-28",
            },
        )
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.load(response)

    def pages(self, path):
        page = 1
        while True:
            batch = self.request("GET", f"{path}?per_page=100&page={page}")
            yield from batch
            if len(batch) < 100:
                return
            page += 1


def classify(files, changed_files, filters):
    # The pull-files API returns at most 3,000 files. Never silently miss a
    # build group on a large PR. Include both sides of renames as well.
    if len(files) >= 3000 or len(files) != changed_files:
        return dict.fromkeys(GROUPS, True)
    paths = [
        name
        for file in files
        for name in (file["filename"], file.get("previous_filename"))
        if name
    ]
    return {
        group: any(
            fnmatch.fnmatchcase(path, pattern)
            for path in paths
            for pattern in filters[group]
        )
        for group in GROUPS
    }


def can_run_heavy(api, username):
    try:
        permission = api.request("GET", f"collaborators/{username}/permission")
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return False
        raise
    # Query effective permissions, including team grants and custom roles.
    return permission.get("user", {}).get("permissions", {}).get("push") is True or (
        permission.get("permission") in {"write", "maintain", "admin"}
    )


def prepare_push(event, filters):
    """Preserve trusted main/release push builds and their hardware artifacts."""
    sha, before = event["after"], event["before"]
    if not SHA.fullmatch(sha) or sha == "0" * 40 or not SHA.fullmatch(before):
        raise ValueError("Expected immutable push revisions")
    if before == "0" * 40:
        base_sha = sha
        selected = dict.fromkeys(GROUPS, True)
    else:
        base_sha = before
        # Disabling rename detection includes both paths of a rename, just
        # like the PR file-list selector. No branch names enter the shell.
        changed = subprocess.check_output(
            ["git", "diff", "--name-only", "--no-renames", "-z", before, sha]
        ).decode()
        files = [{"filename": name} for name in changed.split("\0") if name]
        selected = classify(files, len(files), filters)
    return {"sha": sha, "base_sha": base_sha, **selected}


def run_url():
    return (
        f"{os.environ['GITHUB_SERVER_URL']}/{os.environ['GITHUB_REPOSITORY']}"
        f"/actions/runs/{os.environ['GITHUB_RUN_ID']}"
        f"/attempts/{os.environ['GITHUB_RUN_ATTEMPT']}"
    )


def comment(api, number, body):
    api.request("POST", f"issues/{number}/comments", {"body": body})


def status(api, sha, context, state, description):
    api.request(
        "POST",
        f"statuses/{sha}",
        {
            "context": context,
            "state": state,
            "description": description,
            "target_url": run_url(),
        },
    )


def owns_status(item):
    # "Re-run failed jobs" reuses the successful request job's outputs. Allow
    # reporting a later attempt of that same run, but never an older attempt
    # or a different request that has since claimed this status context.
    prefix, attempt = run_url().rsplit("/attempts/", 1)
    previous_prefix, _, previous_attempt = (item.get("target_url") or "").rpartition(
        "/attempts/"
    )
    return (
        previous_prefix == prefix
        and previous_attempt.isdecimal()
        and int(previous_attempt) <= int(attempt)
    )


def prepare(api, event, filters):
    issue = event.get("issue", {})
    command = event.get("comment", {}).get("body", "").strip()
    if not issue.get("pull_request") or command not in COMMANDS:
        return {}
    number = issue["number"]
    heavy = COMMANDS[command]
    if heavy and not can_run_heavy(api, event["comment"]["user"]["login"]):
        comment(
            api,
            number,
            "Heavy CI requires repository Write, Maintain, or Admin permission. "
            "Anyone who can comment may request ordinary CI with `/ci`.",
        )
        return {}
    pr = api.request("GET", f"pulls/{number}")
    base = pr["base"]["ref"]
    if pr["state"] != "open" or not (base == "main" or base.startswith("release/")):
        comment(
            api,
            number,
            "Comment CI only supports open PRs targeting main or release/**.",
        )
        return {}
    sha, base_sha = pr["head"]["sha"], pr["base"]["sha"]
    if not SHA.fullmatch(sha) or not SHA.fullmatch(base_sha):
        raise ValueError("Expected immutable head and base commit SHAs")
    files = list(api.pages(f"pulls/{number}/files"))
    selected = classify(files, pr["changed_files"], filters)
    if command == "/ci all":
        selected = dict.fromkeys(GROUPS, True)
    current = api.request("GET", f"pulls/{number}")
    if (
        current["state"] != "open"
        or current["head"]["sha"] != sha
        or current["base"]["sha"] != base_sha
        or current["base"]["ref"] != base
    ):
        comment(
            api,
            number,
            "The PR changed while preparing CI. Please send the command again.",
        )
        return {}
    status(api, sha, ORDINARY, "pending", "Ordinary CI requested")
    if heavy:
        status(api, sha, HEAVY, "pending", "Heavy CI requested by a repository writer")
    elif not any(selected[group] for group in GROUPS if group != "docs"):
        status(api, sha, HEAVY, "success", "No heavy CI paths changed")
    comment(
        api,
        number,
        f"Accepted `{command}` for `{sha}`. [CI run]({run_url()}). "
        "Ordinary checks also run automatically on PR updates. "
        "Heavy CI on a new commit requires a new writer command.",
    )
    return {
        "accepted": True,
        "number": number,
        "sha": sha,
        "base_sha": base_sha,
        "run_heavy": heavy,
        **selected,
    }


def report(api, *, sha, number, heavy, ordinary_result, heavy_result):
    if not SHA.fullmatch(sha):
        raise ValueError("Expected the authorized commit SHA")
    # Concurrent requests for the same SHA can finish out of order. An older
    # run must not replace a status claimed by a newer run (or run attempt).
    latest = {}
    for item in api.pages(f"commits/{sha}/statuses"):
        latest.setdefault(item["context"], item)
        if ORDINARY in latest and HEAVY in latest:
            break
    results = {ORDINARY: ordinary_result}
    if heavy:
        results[HEAVY] = heavy_result
    reported = []
    for context, result in results.items():
        if not owns_status(latest.get(context, {})):
            continue
        # Missing outputs, skipped jobs and cancellation are never a pass.
        state = "success" if result == "success" else "failure"
        status(api, sha, context, state, f"{context}: {result or 'incomplete'}")
        reported.append(f"{context}: **{state}**")
    if reported:
        comment(
            api,
            number,
            f"CI for `{sha}`: {', '.join(reported)}. [CI run]({run_url()}).",
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("request", "report", "push"))
    args = parser.parse_args()
    if args.phase in {"request", "push"}:
        event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
        filters = json.loads((ROOT / ".github/ci-paths.json").read_text())
        outputs = (
            prepare(GitHub(), event, filters)
            if args.phase == "request"
            else prepare_push(event, filters)
        )
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            for key, value in outputs.items():
                if isinstance(value, bool):
                    value = str(value).lower()
                output.write(f"{key}={value}\n")
    else:
        report(
            GitHub(),
            sha=os.environ["HEAD_SHA"],
            number=int(os.environ["PR_NUMBER"]),
            heavy=os.environ["RUN_HEAVY"] == "true",
            ordinary_result=os.environ.get("ORDINARY_RESULT", ""),
            heavy_result=os.environ.get("HEAVY_RESULT", ""),
        )


if __name__ == "__main__":
    main()
