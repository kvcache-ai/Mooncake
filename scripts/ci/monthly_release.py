"""Prepare monthly release refs locally. Only the workflow can push them."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import tomllib

WHEEL = Path("mooncake-wheel/pyproject.toml")
STABLE = re.compile(r"v([0-9]+)\.([0-9]+)\.([0-9]+)")
RC = re.compile(r"(v[0-9]+\.[0-9]+\.[0-9]+)-rc[1-9][0-9]*")


def git(*args):
    return subprocess.check_output(["git", *args], text=True).rstrip("\n")


def api(endpoint):
    return json.loads(
        subprocess.check_output(
            ["gh", "api", f"repos/{os.environ['GITHUB_REPOSITORY']}/{endpoint}"],
            text=True,
        )
    )


def push_run(workflow, branch, sha=None):
    query = f"event=push&branch={branch}&per_page=1"
    query += f"&head_sha={sha}" if sha else "&status=success"
    runs = api(f"actions/workflows/{workflow}/runs?{query}")["workflow_runs"]
    if not runs:
        raise RuntimeError(
            f"No matching {workflow} push run for {branch} @ {sha or 'main'}"
        )
    run = runs[0]
    if (
        run["head_branch"] != branch
        or (sha and run["head_sha"] != sha)
        or run["status"] != "completed"
        or run["conclusion"] != "success"
    ):
        raise RuntimeError(
            f"Require successful {workflow} for {branch} @ {sha}: {run['html_url']}"
        )
    print(f"Verified {run['html_url']}")
    return run["head_sha"]


def release_versions(tags):
    versions = [
        tuple(map(int, match.groups()))
        for tag in tags
        if (match := STABLE.fullmatch(tag))
    ]
    if not versions:
        raise RuntimeError("Cannot determine a patch version without a stable tag")
    major, minor, patch = max(versions)
    return f"v{major}.{minor}.{patch}", f"v{major}.{minor}.{patch + 1}"


def cut(version, tags, month):
    branch = f"release/{version}"
    marker = f"Mooncake monthly release {month}"
    subjects = git("tag", "-l", "v*-rc1", "--format=%(contents:subject)")
    if marker in subjects.splitlines():
        print(f"Already cut a candidate for {month}")
        return
    if git("branch", "-r", "--list", f"origin/{branch}") or any(
        tag.startswith((f"{version}-", f"{version}.")) for tag in tags
    ):
        print(f"{version} is already in progress, leaving it untouched")
        return

    base = push_run("ci.yml", "main")
    # A rerun must not silently select a commit newer than the workflow itself.
    git("merge-base", "--is-ancestor", base, "HEAD")
    git("switch", "--detach", base)
    text = WHEEL.read_text()
    old = tomllib.loads(text)["project"]["version"]
    updated, count = re.subn(
        rf'^version = "{re.escape(old)}"$',
        f'version = "{version[1:]}"',
        text,
        flags=re.M,
    )
    if count != 1 or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:\.post[0-9]+)?", old):
        raise RuntimeError(f"Unexpected version in {WHEEL}: {old}")
    if old != version[1:]:
        if tuple(map(int, old.split(".")[:3])) >= tuple(
            map(int, version[1:].split("."))
        ):
            raise RuntimeError(f"Refusing to downgrade {WHEEL} from {old} to {version}")
        WHEEL.write_text(updated)
        git("commit", "-m", f"[Wheel] Set version to {version[1:]}", "--", str(WHEEL))
    tag = f"{version}-rc1"
    git("tag", "-a", tag, "-m", marker)
    print(f"Prepared {branch} and {tag} from {base} at {git('rev-parse', 'HEAD')}")
    return tag, branch


def promote(candidate, version, tags):
    match = RC.fullmatch(candidate)
    if not match or candidate not in tags:
        raise RuntimeError(f"Expected an existing vX.Y.Z-rcN tag, got {candidate!r}")
    stable = match[1]
    sha = git("rev-parse", f"refs/tags/{candidate}^{{commit}}")
    if stable in tags and git("rev-parse", f"refs/tags/{stable}^{{commit}}") == sha:
        print(f"{stable} already points to {sha}")
        return
    if stable != version:
        raise RuntimeError(f"Expected the next patch {version}, got {candidate}")
    branch = f"release/{stable}"
    if git("rev-parse", f"refs/remotes/origin/{branch}") != sha:
        raise RuntimeError(f"{candidate} does not match the tip of {branch}")
    metadata = tomllib.loads(git("show", f"{sha}:{WHEEL}"))
    if metadata["project"]["version"] != stable[1:]:
        raise RuntimeError(f"{WHEEL} at {candidate} must match {stable}")
    push_run("ci.yml", branch, sha)
    push_run("pre-release.yaml", candidate, sha)
    git("tag", stable, sha)
    print(f"Prepared {stable} from {candidate} at {sha}")
    return stable, ""


def main():
    tags = git("tag", "-l", "v*").splitlines()
    previous, version = release_versions(tags)
    candidate = os.getenv("CANDIDATE")
    if candidate:
        plan = promote(candidate, version, tags)
    else:
        month = datetime.now(timezone.utc).strftime("%Y-%m")
        run = api(f"actions/runs/{os.environ['GITHUB_RUN_ID']}")
        if not run["created_at"].startswith(month):
            raise RuntimeError("Start a fresh run for the current month")
        # Also respect a stable release made outside the monthly workflow.
        last = api(f"releases/tags/{previous}")
        if not last["published_at"] or last["prerelease"]:
            raise RuntimeError(f"{previous} is not a published stable release")
        if last["published_at"].startswith(month):
            print(f"Already published {previous} in {month}")
            return
        plan = cut(version, tags, month)
    if plan:
        tag, branch = plan
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            print(f"tag={tag}\nbranch={branch}", file=output)


if __name__ == "__main__":
    main()
