"""Exercise the pre-release Slack summary without posting to Slack."""

import json
import os
from pathlib import Path
import stat
import subprocess
import tempfile
import unittest

import yaml


REPOSITORY = Path(__file__).resolve().parents[3]
WEBHOOK = "https://hooks.slack.com/services/T000/B000/SECRETTOKEN"
CORE_JOBS = [
    "version-stamp",
    "build",
    "publish-github-release",
    "publish-testpypi",
    "consume-testpypi",
    "tone-integration",
]
NPU_JOBS = ["build-npu", "publish-npu-wheels"]
ALL_JOBS = [
    "version-stamp",
    "build",
    "build-npu",
    "publish-github-release",
    "publish-testpypi",
    "publish-npu-wheels",
    "consume-testpypi",
    "tone-integration",
]


class PreReleaseSlackNotifyTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        workflow = yaml.safe_load(
            (REPOSITORY / ".github/workflows/pre-release.yaml").read_text()
        )
        cls.job = workflow["jobs"]["notify-slack"]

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

    def needs(self, **results):
        body = {
            job: {"result": "success", "outputs": {"leak": "super-secret-output"}}
            for job in ALL_JOBS
        }
        for job, result in results.items():
            self.assertIn(job, body)
            body[job]["result"] = result
        return json.dumps(body)

    def run_step(self, *, webhook=WEBHOOK, repository="kvcache-ai/Mooncake", **results):
        env = os.environ.copy()
        env.update(
            {
                "PATH": f"{self.bindir}{os.pathsep}{env.get('PATH', '')}",
                "GITHUB_REPOSITORY": repository,
                "NEEDS_JSON": self.needs(**results),
                "RELEASE_TAG": "v0.3.9-rc1",
                "COMMIT_SHA": "e6b51fa73d506b91af3c5ee1973975d238deb0b1",
                "ACTOR": "staryxchen",
                "RUN_URL": "https://github.com/kvcache-ai/Mooncake/actions/runs/42",
            }
        )
        if webhook is None:
            env.pop("SLACK_PRE_RELEASE_WEBHOOK_URL", None)
        else:
            env["SLACK_PRE_RELEASE_WEBHOOK_URL"] = webhook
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
        self.assertNotIn("super-secret-output", json.dumps(parsed))
        attachment = parsed["attachments"][0]
        blocks = attachment["blocks"]
        self.assertEqual(
            [block["type"] for block in blocks],
            ["header", "section", "section", "section"],
        )
        self.assertEqual(blocks[0]["text"]["type"], "plain_text")
        self.assertLessEqual(len(blocks[0]["text"]["text"]), 150)
        for block in blocks[1:]:
            self.assertEqual(block["text"]["type"], "mrkdwn")
            self.assertGreater(len(block["text"]["text"]), 0)
            self.assertLessEqual(len(block["text"]["text"]), 3000)
        self.assertIn(
            "<https://github.com/kvcache-ai/Mooncake/actions/runs/42|view run>",
            blocks[1]["text"]["text"],
        )
        self.assertIn("`e6b51fa`", blocks[1]["text"]["text"])
        self.assertIn("`staryxchen`", blocks[1]["text"]["text"])
        self.assertIn("`v0.3.9-rc1`", blocks[1]["text"]["text"])
        self.assertIn(
            "https://github.com/kvcache-ai/Mooncake/actions/runs/42",
            parsed["text"],
        )
        return parsed

    def assert_not_posted(self, result):
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertNotIn("SECRETTOKEN", result.stdout + result.stderr)
        self.assertFalse(self.calls_path.exists())

    def test_job_posts_on_success_and_failure_but_not_when_cancelled(self):
        self.assertEqual(self.job["needs"], ALL_JOBS)
        self.assertEqual(
            self.job["if"],
            "${{ always() && !cancelled() && "
            "github.repository == 'kvcache-ai/Mooncake' }}",
        )
        self.assertNotIn("environment", self.job)
        self.assertIs(self.job["continue-on-error"], True)
        self.assertEqual(self.job["permissions"], {})
        self.assertNotIn("checkout", self.job["steps"][0].get("uses", ""))
        env = self.job["steps"][0]["env"]
        self.assertEqual(
            env["SLACK_PRE_RELEASE_WEBHOOK_URL"],
            "${{ secrets.SLACK_PRE_RELEASE_WEBHOOK_URL }}",
        )
        self.assertNotIn("set -x", self.job["steps"][0]["run"])

    def test_all_jobs_passed(self):
        result = self.run_step()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertNotIn("SECRETTOKEN", result.stdout + result.stderr)
        parsed = self.payload()
        self.assertEqual(parsed["attachments"][0]["color"], "good")
        self.assertIn(
            "Pre-Release: passed", parsed["attachments"][0]["blocks"][0]["text"]["text"]
        )
        core = parsed["attachments"][0]["blocks"][2]["text"]["text"]
        npu = parsed["attachments"][0]["blocks"][3]["text"]["text"]
        self.assertTrue(core.startswith("*Core*\n"))
        self.assertTrue(npu.startswith("*NPU*\n"))
        for job in CORE_JOBS:
            self.assertIn(f"`{job}`: success", core)
        for job in NPU_JOBS:
            self.assertIn(f"`{job}`: success", npu)

    def test_core_failure_keeps_npu_separate(self):
        result = self.run_step(
            **{
                "build": "failure",
                "publish-github-release": "skipped",
                "publish-testpypi": "skipped",
                "publish-npu-wheels": "skipped",
                "consume-testpypi": "skipped",
                "tone-integration": "skipped",
            }
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        parsed = self.payload()
        self.assertEqual(parsed["attachments"][0]["color"], "danger")
        self.assertIn(
            "Pre-Release: failed", parsed["attachments"][0]["blocks"][0]["text"]["text"]
        )
        core = parsed["attachments"][0]["blocks"][2]["text"]["text"]
        npu = parsed["attachments"][0]["blocks"][3]["text"]["text"]
        self.assertIn("`build`: failure", core)
        self.assertIn("`publish-github-release`: skipped", core)
        self.assertIn("`tone-integration`: skipped", core)
        self.assertIn("`build-npu`: success", npu)
        self.assertIn("`publish-npu-wheels`: skipped", npu)

    def test_npu_only_failure_stays_distinct_from_core_failure(self):
        result = self.run_step(
            **{"build-npu": "failure", "publish-npu-wheels": "success"}
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        parsed = self.payload()
        self.assertEqual(parsed["attachments"][0]["color"], "warning")
        header = parsed["attachments"][0]["blocks"][0]["text"]["text"]
        self.assertEqual(header, "Pre-Release: core passed, NPU failed")
        core = parsed["attachments"][0]["blocks"][2]["text"]["text"]
        npu = parsed["attachments"][0]["blocks"][3]["text"]["text"]
        for job in CORE_JOBS:
            self.assertIn(f"`{job}`: success", core)
        self.assertIn("`build-npu`: failure", npu)
        self.assertIn("`publish-npu-wheels`: success", npu)
        self.assertIn("core passed, NPU failed", parsed["text"])

    def test_cancelled_job_result_is_reported_as_failure(self):
        result = self.run_step(**{"tone-integration": "cancelled"})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        parsed = self.payload()
        self.assertEqual(parsed["attachments"][0]["color"], "danger")
        core = parsed["attachments"][0]["blocks"][2]["text"]["text"]
        self.assertIn("`tone-integration`: cancelled", core)

    def test_missing_webhook_exits_cleanly_without_posting(self):
        result = self.run_step(webhook=None)
        self.assert_not_posted(result)
        self.assertIn("SLACK_PRE_RELEASE_WEBHOOK_URL is unset", result.stdout)

    def test_blank_webhook_exits_cleanly_without_posting(self):
        result = self.run_step(webhook="  \n")
        self.assert_not_posted(result)
        self.assertIn("SLACK_PRE_RELEASE_WEBHOOK_URL is unset", result.stdout)

    def test_fork_does_not_post_even_with_a_webhook(self):
        result = self.run_step(repository="example/Mooncake")
        self.assert_not_posted(result)
        self.assertIn("outside kvcache-ai/Mooncake", result.stdout)

    def test_slack_http_error_fails_the_step_without_leaking_the_webhook(self):
        env_code = "500"
        previous = os.environ.get("FAKE_CURL_CODE")
        os.environ["FAKE_CURL_CODE"] = env_code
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
