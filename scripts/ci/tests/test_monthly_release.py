"""Exercise release planning and the workflow's push against a local bare repo."""

from contextlib import chdir
from datetime import datetime, timezone
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import yaml

from scripts.ci import monthly_release as release

ROOT = Path(__file__).resolve().parents[3]
WORKFLOW = yaml.safe_load((ROOT / ".github/workflows/monthly-release.yml").read_text())
STEPS = WORKFLOW["jobs"]["release"]["steps"]
RC = "v0.3.11-rc1"
BRANCH = "release/v0.3.11"
MONTH = datetime.now(timezone.utc).strftime("%Y-%m")
git = release.git


class MonthlyReleaseTest(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(chdir(directory))
        self.enterContext(
            patch.dict(
                os.environ,
                GIT_ALLOW_PROTOCOL="file",
                GIT_CONFIG_GLOBAL=os.devnull,
                GITHUB_RUN_ID="42",
                GITHUB_OUTPUT="output",
                CANDIDATE="",
            )
        )
        git("init", "-q", "-b", "main")
        git("config", "user.name", "Test")
        git("config", "user.email", "test@example.org")
        release.WHEEL.parent.mkdir()
        release.WHEEL.write_text('[project]\nversion = "0.3.10.post1"\n')
        git("add", str(release.WHEEL))
        git("commit", "-qm", "initial")
        self.base = git("rev-parse", "HEAD")
        for tag in ("v0.3.9", "v0.3.10", "v0.3.10.post1", "npu-v0.3.99.post1"):
            git("tag", tag)
        git("init", "-q", "--bare", "remote.git")
        git("remote", "add", "origin", str(Path("remote.git").resolve()))
        git("push", "-q", "--tags", "origin", "main")
        self.results = {}
        self.published = "2020-01-01T00:00:00Z"
        self.started = f"{MONTH}-15T02:15:00Z"
        self.enterContext(patch.object(release, "api", self.api))

    def api(self, endpoint):
        if endpoint == "actions/runs/42":
            return {"created_at": self.started}
        if endpoint.startswith("releases/tags/"):
            return {"published_at": self.published, "prerelease": False}
        query = parse_qs(urlsplit(endpoint).query)
        self.assertEqual(query["event"], ["push"])
        branch = query["branch"][0]
        if branch == "main":
            self.assertEqual(query["status"], ["success"])
        else:
            self.assertEqual(query["head_sha"], [git("rev-parse", f"{RC}^{{commit}}")])
        workflow = "pre-release.yaml" if branch == RC else "ci.yml"
        self.assertIn(f"/{workflow}/runs?", endpoint)
        run = {
            "head_branch": branch,
            "head_sha": query.get("head_sha", [self.base])[0],
            "conclusion": "success",
            "status": "completed",
            "html_url": "https://example.org/run",
            **self.results.get(branch, {}),
        }
        return {"workflow_runs": [run]}

    def push(self, plan):
        tag, branch = plan
        subprocess.run(
            ["bash", "-ec", STEPS[-1]["run"]],
            env={**os.environ, "TAG": tag, "BRANCH": branch},
            check=True,
        )

    def cut(self):
        git("commit", "--allow-empty", "-qm", "still in CI")
        release.main()
        self.assertEqual(Path("output").read_text(), f"tag={RC}\nbranch={BRANCH}\n")
        self.push((RC, BRANCH))
        return git("rev-parse", f"{RC}^{{commit}}")

    def test_cut_promote_and_retry(self):
        sha = self.cut()
        self.assertEqual(git("rev-parse", f"{sha}^"), self.base)
        self.assertEqual(git("rev-parse", f"origin/{BRANCH}"), sha)
        self.assertEqual(git("diff", "--name-only", self.base, sha), str(release.WHEEL))
        self.assertEqual(
            git("show", f"{sha}:{release.WHEEL}"), '[project]\nversion = "0.3.11"'
        )
        git("switch", "--detach", "main")
        Path("output").unlink()
        release.main()
        self.assertFalse(Path("output").exists())
        os.environ["CANDIDATE"] = RC
        release.main()
        self.assertEqual(Path("output").read_text(), "tag=v0.3.11\nbranch=\n")
        self.push(("v0.3.11", ""))
        self.assertEqual(
            git("ls-remote", "origin", "refs/tags/v0.3.11").split()[0], sha
        )
        Path("output").unlink()
        release.main()
        os.environ["CANDIDATE"] = ""
        release.main()
        self.assertFalse(Path("output").exists())

    def test_existing_release_or_concurrent_branch_creation(self):
        self.assertIsNone(release.cut("v0.3.11", ["v0.3.11-pre-2"], MONTH))
        release.main()
        git("push", "-q", "origin", f"{self.base}:refs/heads/{BRANCH}")
        with self.assertRaises(subprocess.CalledProcessError):
            self.push((RC, BRANCH))
        self.assertFalse(git("ls-remote", "origin", f"refs/tags/{RC}"))
        git("tag", "-d", RC)
        self.assertIsNone(release.cut("v0.3.11", [], MONTH))

    def test_manual_release_and_stale_run_do_not_start_another_cycle(self):
        self.published = self.started
        release.main()
        self.assertFalse(Path("output").exists())
        self.started = "2020-01-15T02:15:00Z"
        with self.assertRaisesRegex(RuntimeError, "fresh run"):
            release.main()

    def test_promotion_requires_both_successes_on_exact_commit_and_branch(self):
        self.cut()
        os.environ["CANDIDATE"] = RC
        for branch in (RC, BRANCH):
            for result in (
                {"conclusion": "failure"},
                {"status": "in_progress"},
                {"head_sha": self.base},
            ):
                self.results = {branch: result}
                with self.subTest(branch=branch, result=result), self.assertRaises(
                    RuntimeError
                ):
                    release.main()
        self.results.clear()
        git("update-ref", f"refs/remotes/origin/{BRANCH}", self.base)
        with self.assertRaisesRegex(RuntimeError, "tip"):
            release.main()
        self.assertFalse(git("tag", "-l", "v0.3.11"))

    def test_reject_unversioned_or_invalid_candidate(self):
        git("tag", RC)
        git("update-ref", f"refs/remotes/origin/{BRANCH}", self.base)
        for candidate in (
            RC,
            "v0.3.11rc1",
            "v0.3.11-pre",
            "v0.3.11-rc1^",
            "v0.3.11-rc2",
        ):
            with self.subTest(candidate=candidate), self.assertRaises(RuntimeError):
                release.promote(candidate, "v0.3.11", [RC])

    def test_no_write_access_in_preview(self):
        self.assertEqual(WORKFLOW[True]["schedule"], [{"cron": "15 2 15 * *"}])
        self.assertTrue(
            WORKFLOW[True]["workflow_dispatch"]["inputs"]["dry_run"]["default"]
        )
        self.assertEqual(
            WORKFLOW["permissions"], {"actions": "read", "contents": "read"}
        )
        for step in STEPS[-2:]:
            self.assertEqual(step["if"], "steps.plan.outputs.tag && !inputs.dry_run")
