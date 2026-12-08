"""Trusted PR-comment authorization and Heavy CI status reporting.

Run only from the workflow revision on the default branch, in jobs that never
check out or execute PR code. Heavy build jobs receive only an immutable head
SHA and boolean group selectors, and cannot use this job's write token.
"""

import argparse
import fnmatch
import json
import os
from pathlib import Path
import re
import urllib.error
import urllib.parse
import urllib.request


COMMANDS = {"/ci", "/ci all"}
HEAVY = "Heavy CI"
HEAVY_GROUPS = ("src", "tent", "store_rs")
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
        return dict.fromkeys(HEAVY_GROUPS, True)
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
        for group in HEAVY_GROUPS
    }


def can_run_heavy(api, username):
    try:
        encoded = urllib.parse.quote(username, safe="")
        permission = api.request("GET", f"collaborators/{encoded}/permission")
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return False
        raise
    # Query effective permissions, including team grants and custom roles.
    return permission.get("user", {}).get("permissions", {}).get("push") is True or (
        permission.get("permission") in {"write", "maintain", "admin"}
    )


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
    user = event.get("comment", {}).get("user", {})
    command = event.get("comment", {}).get("body", "").strip()
    if (
        not issue.get("pull_request")
        or user.get("type") != "User"
        or user.get("login", "").endswith("[bot]")
        or command not in COMMANDS
    ):
        return {}
    number = issue["number"]
    if not can_run_heavy(api, user["login"]):
        comment(
            api,
            number,
            "CI commands require repository Write, Maintain, or Admin permission. "
            "Ordinary checks run automatically on PR updates.",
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
    sha = pr["head"]["sha"]
    if not SHA.fullmatch(sha):
        raise ValueError("Expected an immutable head commit SHA")
    if command == "/ci all":
        selected = dict.fromkeys(HEAVY_GROUPS, True)
    else:
        files = list(api.pages(f"pulls/{number}/files"))
        selected = classify(files, pr["changed_files"], filters)
    current = api.request("GET", f"pulls/{number}")
    if (
        current["state"] != "open"
        or current["head"]["sha"] != sha
        or current["base"]["ref"] != base
    ):
        comment(
            api,
            number,
            "The PR changed while preparing CI. Please send the command again.",
        )
        return {}
    if not any(selected.values()):
        status(api, sha, HEAVY, "success", "No heavy paths changed")
        comment(
            api,
            number,
            f"Accepted `{command}` for `{sha}`: no heavy paths changed, "
            f"marked `{HEAVY}` as **success**. [CI run]({run_url()}).",
        )
        return {}
    comment(
        api,
        number,
        f"Accepted `{command}` for `{sha}`. [CI run]({run_url()}). "
        "Heavy CI on a new commit requires a new writer command.",
    )
    status(api, sha, HEAVY, "pending", "Heavy CI requested by a repository writer")
    return {
        "accepted": True,
        "number": number,
        "sha": sha,
        **selected,
    }


def report(api, *, sha, number, heavy_result):
    if not SHA.fullmatch(sha):
        raise ValueError("Expected the authorized commit SHA")
    # Concurrent requests for the same SHA can finish out of order. An older
    # run must not replace a status claimed by a newer run (or run attempt).
    latest = next(
        (
            item
            for item in api.pages(f"commits/{sha}/statuses")
            if item["context"] == HEAVY
        ),
        {},
    )
    if not owns_status(latest):
        return
    # Missing outputs, skipped jobs and cancellation are never a pass.
    if heavy_result == "success":
        status(api, sha, HEAVY, "success", f"{HEAVY}: success")
        comment(
            api,
            number,
            f"{HEAVY} for `{sha}`: **success**. [CI run]({run_url()}).",
        )
        return
    if heavy_result == "cancelled":
        pr = api.request("GET", f"pulls/{number}")
        superseded = pr["head"]["sha"] != sha
        description = f"{HEAVY}: superseded" if superseded else f"{HEAVY}: cancelled"
        status(api, sha, HEAVY, "failure", description)
        if not superseded and pr["state"] == "open":
            comment(
                api,
                number,
                f"{HEAVY} for `{sha}`: **cancelled**. [CI run]({run_url()}).",
            )
        return
    status(api, sha, HEAVY, "failure", f"{HEAVY}: {heavy_result or 'incomplete'}")
    comment(
        api,
        number,
        f"{HEAVY} for `{sha}`: **failure**. [CI run]({run_url()}).",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("request", "report"))
    args = parser.parse_args()
    if args.phase == "request":
        event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
        filters = json.loads((ROOT / ".github/ci-paths.json").read_text())
        outputs = prepare(GitHub(), event, filters)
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
            heavy_result=os.environ.get("HEAVY_RESULT", ""),
        )


if __name__ == "__main__":
    main()
