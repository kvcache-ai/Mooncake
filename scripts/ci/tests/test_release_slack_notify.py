"""Exercise the formal release Slack announcement without posting to Slack."""

import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile
import unittest

import yaml


REPOSITORY = Path(__file__).resolve().parents[3]
WEBHOOK = "https://hooks.slack.com/services/T000/B000/SECRETTOKEN"
UPSTREAM_REPO = "kvcache-ai/Mooncake"
UPSTREAM_JOBS = ["build", "publish-release"]


def evaluate_conjunctive_if(expr, *, repository, needs_results):
    """Evaluate a simple && expression of repo and needs.<id>.result == 'success'."""
    stripped = expr.strip()
    if stripped.startswith("${{") and stripped.endswith("}}"):
        stripped = stripped[3:-2].strip()
    terms = [part.strip() for part in stripped.split("&&")]
    for term in terms:
        if term == f"github.repository == '{UPSTREAM_REPO}'":
            if repository != UPSTREAM_REPO:
                return False
            continue
        match = re.fullmatch(r"needs\.([a-zA-Z0-9_-]+)\.result == 'success'", term)
        if not match:
            raise AssertionError(f"Unexpected condition term: {term!r}")
        if needs_results.get(match.group(1)) != "success":
            return False
    return True


class ReleaseSlackNotifyTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.workflow = yaml.safe_load(
            (REPOSITORY / ".github/workflows/release.yaml").read_text()
        )
        cls.job = cls.workflow["jobs"]["notify-slack"]

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)
        self.payload_path = self.directory / "payload.json"
        self.calls_path = self.directory / "curl-calls"
        bindir = self.directory / "bin"
        bindir.mkdir()
        curl = bindir / "curl"
        curl.write_text(
            "\n".join(
                [
                    "#!/usr/bin/env python3",
                    "import os",
                    "import pathlib",
                    "import sys",
                    f"payload_path = pathlib.Path({str(self.payload_path)!r})",
                    f"calls_path = pathlib.Path({str(self.calls_path)!r})",
                    "args = sys.argv[1:]",
                    "output = None",
                    "data = None",
                    "index = 0",
                    "while index < len(args):",
                    "    arg = args[index]",
                    "    if arg == '--output' and index + 1 < len(args):",
                    "        output = args[index + 1]",
                    "        index += 2",
                    "        continue",
                    "    if arg == '--data-binary' and index + 1 < len(args):",
                    "        data = args[index + 1]",
                    "        index += 2",
                    "        continue",
                    "    index += 1",
                    "body = ''",
                    "if isinstance(data, str) and data.startswith('@'):",
                    "    body = pathlib.Path(data[1:]).read_text()",
                    "payload_path.write_text(body)",
                    "previous = calls_path.read_text() if calls_path.exists() else '0'",
                    "calls_path.write_text(str(int(previous) + 1))",
                    "if output:",
                    "    pathlib.Path(output).write_text('ok')",
                    "sys.stdout.write(os.environ.get('FAKE_CURL_CODE', '200'))",
                    "",
                ]
            )
        )
        curl.chmod(curl.stat().st_mode | stat.S_IEXEC)
        self.bindir = bindir

    def run_step(
        self,
        *,
        release_tag="v0.3.14",
        webhook=WEBHOOK,
        repository=UPSTREAM_REPO,
    ):
        env = os.environ.copy()
        env.update(
            {
                "PATH": f"{self.bindir}{os.pathsep}{env.get('PATH', '')}",
                "GITHUB_REPOSITORY": repository,
                "RELEASE_TAG": release_tag,
                "COMMIT_SHA": "9238a93a084f830a0aa93221b126d31f0683228a",
                "ACTOR": "staryxchen",
                "SERVER_URL": "https://github.com",
                "RUN_URL": "https://github.com/kvcache-ai/Mooncake/actions/runs/42",
            }
        )
        if webhook is None:
            env.pop("SLACK_RELEASE_WEBHOOK_URL", None)
        else:
            env["SLACK_RELEASE_WEBHOOK_URL"] = webhook
        step = self.job["steps"][0]
        return subprocess.run(
            ["bash", "-c", step["run"]],
            env=env,
            cwd=self.directory,
            capture_output=True,
            text=True,
            timeout=15,
        )

    def payload(self):
        self.assertTrue(self.payload_path.exists(), "curl was not invoked")
        parsed = json.loads(self.payload_path.read_text())
        self.assertNotIn("SECRETTOKEN", json.dumps(parsed))
        attachment = parsed["attachments"][0]
        self.assertEqual(attachment["color"], "good")
        blocks = attachment["blocks"]
        self.assertEqual(
            [block["type"] for block in blocks],
            ["header", "section", "section"],
        )
        self.assertEqual(blocks[0]["text"]["type"], "plain_text")
        self.assertLessEqual(len(blocks[0]["text"]["text"]), 150)
        for block in blocks[1:]:
            self.assertEqual(block["text"]["type"], "mrkdwn")
            self.assertGreater(len(block["text"]["text"]), 0)
            self.assertLessEqual(len(block["text"]["text"]), 3000)
        self.assertIn("`9238a93`", blocks[1]["text"]["text"])
        self.assertIn("`staryxchen`", blocks[1]["text"]["text"])
        self.assertIn(
            "<https://github.com/kvcache-ai/Mooncake/actions/runs/42|view run>",
            blocks[2]["text"]["text"],
        )
        return parsed

    def assert_not_posted(self, result):
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertNotIn("SECRETTOKEN", result.stdout + result.stderr)
        self.assertFalse(self.calls_path.exists())

    def test_job_is_hardened_and_strict_success_only(self):
        other_jobs = [name for name in self.workflow["jobs"] if name != "notify-slack"]
        self.assertEqual(self.job["needs"], UPSTREAM_JOBS)
        self.assertEqual(set(self.job["needs"]), set(other_jobs))
        self.assertNotIn("environment", self.job)
        self.assertIs(self.job["continue-on-error"], True)
        self.assertEqual(self.job["permissions"], {})
        self.assertEqual(len(self.job["steps"]), 1)
        step = self.job["steps"][0]
        self.assertNotIn("uses", step)
        self.assertEqual(
            step["env"]["SLACK_RELEASE_WEBHOOK_URL"],
            "${{ secrets.SLACK_RELEASE_WEBHOOK_URL }}",
        )
        self.assertNotIn("set -x", step["run"])

        condition = self.job["if"]
        self.assertNotIn("always()", condition)
        all_success = {job: "success" for job in UPSTREAM_JOBS}
        self.assertTrue(
            evaluate_conjunctive_if(
                condition,
                repository=UPSTREAM_REPO,
                needs_results=all_success,
            )
        )
        self.assertFalse(
            evaluate_conjunctive_if(
                condition,
                repository="example/Mooncake",
                needs_results=all_success,
            )
        )
        for bad_result in ("skipped", "failure", "cancelled"):
            for job in UPSTREAM_JOBS:
                results = dict(all_success)
                results[job] = bad_result
                self.assertFalse(
                    evaluate_conjunctive_if(
                        condition,
                        repository=UPSTREAM_REPO,
                        needs_results=results,
                    ),
                    f"notify-slack must not run when {job} is {bad_result}",
                )

    def test_release_announcement_payload(self):
        result = self.run_step(release_tag="v0.3.14")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertNotIn("SECRETTOKEN", result.stdout + result.stderr)
        parsed = self.payload()
        blocks = parsed["attachments"][0]["blocks"]
        self.assertEqual(blocks[0]["text"]["text"], "Mooncake Release: v0.3.14")
        self.assertEqual(
            blocks[1]["text"]["text"],
            "*Version:* `0.3.14` (`v0.3.14`)\n"
            "*Commit:* `9238a93` · *Actor:* `staryxchen`",
        )
        links = blocks[2]["text"]["text"]
        self.assertIn(
            "<https://github.com/kvcache-ai/Mooncake/releases/tag/v0.3.14|v0.3.14>",
            links,
        )
        self.assertIn(
            "<https://pypi.org/project/mooncake-transfer-engine/0.3.14/"
            "|mooncake-transfer-engine==0.3.14>",
            links,
        )
        self.assertEqual(
            parsed["text"],
            "Mooncake v0.3.14 released — "
            "https://github.com/kvcache-ai/Mooncake/releases/tag/v0.3.14",
        )

    def test_post_release_tag_payload(self):
        result = self.run_step(release_tag="v0.3.14.post1")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        parsed = self.payload()
        blocks = parsed["attachments"][0]["blocks"]
        self.assertEqual(blocks[0]["text"]["text"], "Mooncake Release: v0.3.14.post1")
        self.assertIn(
            "*Version:* `0.3.14.post1` (`v0.3.14.post1`)",
            blocks[1]["text"]["text"],
        )
        links = blocks[2]["text"]["text"]
        self.assertIn(
            "<https://github.com/kvcache-ai/Mooncake/releases/tag/"
            "v0.3.14.post1|v0.3.14.post1>",
            links,
        )
        self.assertIn(
            "<https://pypi.org/project/mooncake-transfer-engine/0.3.14.post1/"
            "|mooncake-transfer-engine==0.3.14.post1>",
            links,
        )

    def test_missing_webhook_exits_cleanly_without_posting(self):
        result = self.run_step(webhook=None)
        self.assert_not_posted(result)
        self.assertIn("SLACK_RELEASE_WEBHOOK_URL is unset", result.stdout)

    def test_blank_webhook_exits_cleanly_without_posting(self):
        result = self.run_step(webhook="  \n")
        self.assert_not_posted(result)
        self.assertIn("SLACK_RELEASE_WEBHOOK_URL is unset", result.stdout)

    def test_fork_does_not_post_even_with_a_webhook(self):
        result = self.run_step(repository="example/Mooncake")
        self.assert_not_posted(result)
        self.assertIn("outside kvcache-ai/Mooncake", result.stdout)

    def test_non_stable_tags_skip_without_posting(self):
        non_stable_tags = [
            "v0.3.14rc1",
            "v0.3.14a1",
            "v0.3.14b1",
            "v0.3.14.dev1",
            "v0.3.14-rc1",
            "v0.3.14-alpha.1",
            "0.3.14",
            "v0.3",
            "v0.3.14.1",
            "v0.3.14.post",
            "release-test",
            "",
        ]
        for tag in non_stable_tags:
            with self.subTest(tag=tag):
                result = self.run_step(release_tag=tag)
                self.assert_not_posted(result)
                self.assertIn("non-stable tag", result.stdout)

    def test_slack_http_error_fails_the_step_without_leaking_the_webhook(self):
        previous = os.environ.get("FAKE_CURL_CODE")
        os.environ["FAKE_CURL_CODE"] = "500"
        self.addCleanup(self._restore_http_code, previous)
        result = self.run_step()
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("HTTP 500", result.stdout)
        self.assertNotIn("SECRETTOKEN", result.stdout + result.stderr)
        self.assertNotIn(WEBHOOK, result.stdout + result.stderr)

    def _restore_http_code(self, previous):
        if previous is None:
            os.environ.pop("FAKE_CURL_CODE", None)
        else:
            os.environ["FAKE_CURL_CODE"] = previous
