"""Authorization, revision binding and status isolation for comment-triggered CI."""

import copy
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import urllib.error

import yaml


ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location(
    "comment_ci", ROOT / "scripts/ci/comment_ci.py"
)
CI = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CI)
FILTERS = json.loads((ROOT / ".github/ci-paths.json").read_text())
HEAD = "a" * 40
BASE = "b" * 40
ENV = {
    "GITHUB_SERVER_URL": "https://github.com",
    "GITHUB_REPOSITORY": "example/repo",
    "GITHUB_RUN_ID": "123",
    "GITHUB_RUN_ATTEMPT": "1",
}


class FakeGitHub:
    def __init__(self):
        self.pr = {
            "state": "open",
            "head": {"sha": HEAD},
            "base": {"ref": "main", "sha": BASE},
            "changed_files": 1,
        }
        self.files = [{"filename": "mooncake-common/foo.cpp"}]
        self.permission = {"permission": "write"}
        self.statuses = []
        self.calls = []
        self.after_files = None

    def request(self, method, path, data=None):
        self.calls.append((method, path, data))
        if method == "GET":
            if path.startswith("collaborators/"):
                if isinstance(self.permission, Exception):
                    raise self.permission
                return self.permission
            if path == "pulls/7":
                return copy.deepcopy(self.pr)
            raise AssertionError(path)
        if path.startswith("statuses/"):
            self.statuses.insert(0, {**data, "sha": path.split("/")[1]})
        elif path != "issues/7/comments":
            raise AssertionError(path)

    def pages(self, path):
        if path == "pulls/7/files":
            yield from self.files
            if self.after_files:
                self.after_files(self.pr)
        elif path == f"commits/{HEAD}/statuses":
            yield from self.statuses
        else:
            raise AssertionError(path)


def event(command="/ci"):
    return {
        "issue": {"number": 7, "pull_request": {"url": "unused"}},
        "comment": {"body": command, "user": {"login": "contributor"}},
    }


class CommentCITest(unittest.TestCase):
    def setUp(self):
        self.api = FakeGitHub()
        self.environment = patch.dict(os.environ, ENV)
        self.environment.start()
        self.addCleanup(self.environment.stop)

    def prepare(self, command="/ci"):
        return CI.prepare(self.api, event(command), FILTERS)

    def test_ci_requests_path_selected_jobs_and_both_statuses(self):
        request = self.prepare()
        self.assertTrue(request["accepted"])
        self.assertTrue(request["src"])
        self.assertFalse(request["store_rs"])
        self.assertEqual(request["sha"], HEAD)
        self.assertEqual(request["base_sha"], BASE)
        self.assertEqual(
            {s["context"] for s in self.api.statuses}, {CI.ORDINARY, CI.HEAVY}
        )
        self.assertTrue(all(s["state"] == "pending" for s in self.api.statuses))
        self.assertIn(
            ("GET", "collaborators/contributor/permission", None), self.api.calls
        )

    def test_ci_and_all_require_effective_write_access(self):
        for command in ("/ci", "/ci all"):
            for permission in ("none", "read", "triage", "moderate"):
                with self.subTest(command=command, permission=permission):
                    self.api = FakeGitHub()
                    self.api.permission = {"permission": permission}
                    self.assertEqual(self.prepare(command), {})
                    self.assertEqual(self.api.statuses, [])
                    self.assertFalse(
                        any(path == "pulls/7" for _, path, _ in self.api.calls)
                    )
            for permission in ("write", "maintain", "admin"):
                with self.subTest(command=command, permission=permission):
                    self.api = FakeGitHub()
                    self.api.permission = {"permission": permission}
                    self.assertTrue(self.prepare(command)["accepted"])

    def test_team_and_custom_role_write_permissions_are_supported(self):
        self.api.permission = {
            "permission": "custom",
            "user": {"permissions": {"push": True}},
        }
        self.assertTrue(self.prepare()["accepted"])
        self.assertIn(
            ("GET", "collaborators/contributor/permission", None), self.api.calls
        )

    def test_permission_lookup_fails_closed(self):
        self.api.permission = urllib.error.HTTPError("url", 404, "missing", {}, None)
        self.assertEqual(self.prepare(), {})
        self.api.permission = urllib.error.HTTPError("url", 403, "denied", {}, None)
        with self.assertRaises(urllib.error.HTTPError):
            self.prepare()
        self.assertEqual(self.api.statuses, [])

    def test_commands_are_exact_and_issues_are_ignored(self):
        for command in (
            "/ci heavy",
            "/ci; echo injected",
            "please /ci",
            "/ci\n/ci all",
        ):
            self.assertEqual(self.prepare(command), {})
        issue_event = event()
        del issue_event["issue"]["pull_request"]
        self.assertEqual(CI.prepare(self.api, issue_event, FILTERS), {})
        self.assertEqual(self.api.calls, [])

    def test_closed_and_unsupported_target_prs_are_rejected(self):
        self.api.pr["state"] = "closed"
        self.assertEqual(self.prepare(), {})
        self.api.pr["state"] = "open"
        self.api.pr["base"]["ref"] = "other"
        self.assertEqual(self.prepare(), {})
        self.api.pr["base"]["ref"] = "release/v1"
        self.assertTrue(self.prepare()["accepted"])

    def test_head_or_base_change_during_selection_requires_a_new_request(self):
        for field in ("head", "base"):
            self.api = FakeGitHub()
            self.api.after_files = lambda pr: pr[field].update(sha="c" * 40)
            self.assertEqual(self.prepare(), {})
            self.assertEqual(self.api.statuses, [])

    def test_invalid_revision_is_rejected_before_running_anything(self):
        self.api.pr["head"]["sha"] = "main; echo injected"
        with self.assertRaises(ValueError):
            self.prepare()
        self.assertEqual(self.api.statuses, [])

    def test_docs_only_pr_does_not_require_heavy_execution(self):
        self.api.files = [{"filename": "docs/source/index.rst"}]
        request = self.prepare()
        self.assertTrue(request["docs"])
        self.assertFalse(any(request[group] for group in CI.GROUPS if group != "docs"))
        self.assertEqual(self.api.statuses[0]["context"], CI.HEAVY)
        self.assertEqual(self.api.statuses[0]["state"], "pending")
        CI.report(
            self.api,
            sha=HEAD,
            number=7,
            ordinary_result="success",
            heavy_result="success",
        )
        self.assertEqual(self.api.statuses[0]["state"], "success")

    def test_all_forces_every_group_but_ci_keeps_path_selection(self):
        self.api.files = [{"filename": "docs/source/index.rst"}]
        self.api.permission = {"permission": "write"}
        request = self.prepare()
        self.assertFalse(request["src"])
        request = self.prepare("/ci all")
        self.assertTrue(all(request[group] for group in CI.GROUPS))

    def test_old_pass_cannot_be_written_to_a_new_head(self):
        self.prepare()
        self.api.pr["head"]["sha"] = "c" * 40
        CI.report(
            self.api,
            sha=HEAD,
            number=7,
            ordinary_result="success",
            heavy_result="success",
        )
        self.assertTrue(all(item["sha"] == HEAD for item in self.api.statuses))
        self.assertEqual(self.api.statuses[0]["state"], "success")
        self.assertEqual(
            {item["context"] for item in self.api.statuses}, {CI.ORDINARY, CI.HEAVY}
        )

    def test_incomplete_skipped_failed_or_cancelled_work_never_passes(self):
        for result in ("", "failure", "cancelled", "skipped"):
            with self.subTest(result=result):
                self.api = FakeGitHub()
                self.api.permission = {"permission": "write"}
                self.prepare()
                CI.report(
                    self.api,
                    sha=HEAD,
                    number=7,
                    ordinary_result=result,
                    heavy_result=result,
                )
                self.assertEqual(
                    [s["state"] for s in self.api.statuses[:2]], ["failure", "failure"]
                )

    def test_ordinary_and_heavy_results_are_reported_separately(self):
        self.prepare()
        CI.report(
            self.api,
            sha=HEAD,
            number=7,
            ordinary_result="success",
            heavy_result="failure",
        )
        self.assertEqual(
            {item["context"]: item["state"] for item in self.api.statuses[:2]},
            {CI.ORDINARY: "success", CI.HEAVY: "failure"},
        )

    def test_superseded_run_or_attempt_cannot_overwrite_newer_status(self):
        self.prepare()
        with patch.dict(os.environ, {"GITHUB_RUN_ATTEMPT": "2"}):
            self.prepare()
        calls = len(self.api.calls)
        CI.report(
            self.api,
            sha=HEAD,
            number=7,
            ordinary_result="failure",
            heavy_result="",
        )
        self.assertEqual(len(self.api.calls), calls)
        self.assertEqual(self.api.statuses[0]["state"], "pending")

    def test_failed_job_rerun_can_report_against_the_original_request(self):
        self.prepare()
        with patch.dict(os.environ, {"GITHUB_RUN_ATTEMPT": "2"}):
            CI.report(
                self.api,
                sha=HEAD,
                number=7,
                ordinary_result="success",
                heavy_result="success",
            )
        self.assertEqual(self.api.statuses[0]["state"], "success")
        self.assertTrue(self.api.statuses[0]["target_url"].endswith("/attempts/2"))

    def test_old_run_cannot_report_over_a_new_request(self):
        self.prepare()
        with patch.dict(os.environ, {"GITHUB_RUN_ID": "124"}):
            self.prepare()
        calls = len(self.api.calls)
        CI.report(
            self.api,
            sha=HEAD,
            number=7,
            ordinary_result="success",
            heavy_result="",
        )
        self.assertEqual(len(self.api.calls), calls)


class PathSelectionTest(unittest.TestCase):
    def test_rename_keeps_coverage_for_deleted_source_path(self):
        files = [
            {"filename": "README.md", "previous_filename": "mooncake-common/foo.cpp"}
        ]
        selected = CI.classify(files, 1, FILTERS)
        self.assertTrue(selected["src"])
        self.assertTrue(selected["tent"])
        self.assertTrue(selected["macos"])

    def test_truncated_file_list_selects_everything(self):
        self.assertTrue(all(CI.classify([], 4000, FILTERS).values()))
        files = [{"filename": "README.md"}] * 3000
        self.assertTrue(all(CI.classify(files, 3000, FILTERS).values()))

    def test_controller_changes_select_every_group(self):
        for path in (
            ".github/workflows/ci-comment.yml",
            ".github/workflows/ci-main.yml",
            "scripts/ci/comment_ci.py",
            ".github/ci-paths.json",
            ".github/workflows/ci.yml",
        ):
            with self.subTest(path=path):
                self.assertTrue(
                    all(CI.classify([{"filename": path}], 1, FILTERS).values())
                )


class MainPushTest(unittest.TestCase):
    def test_push_uses_immutable_before_and_after_and_includes_deleted_paths(self):
        with patch.object(
            CI.subprocess,
            "check_output",
            return_value=b"mooncake-common/old.cpp\0docs/new.rst\0",
        ) as diff:
            selected = CI.prepare_push({"after": HEAD, "before": BASE}, FILTERS)
        self.assertEqual(
            diff.call_args.args[0],
            ["git", "diff", "--name-only", "--no-renames", "-z", BASE, HEAD],
        )
        self.assertEqual(selected["sha"], HEAD)
        self.assertEqual(selected["base_sha"], BASE)
        self.assertTrue(selected["src"])
        self.assertTrue(selected["docs"])

    def test_new_branch_runs_all_groups_without_an_invalid_zero_base(self):
        selected = CI.prepare_push({"after": HEAD, "before": "0" * 40}, FILTERS)
        self.assertEqual(selected["base_sha"], HEAD)
        self.assertTrue(all(selected[group] for group in CI.GROUPS))

    def test_merge_group_uses_its_recorded_base_and_head(self):
        with patch.object(
            CI.subprocess,
            "check_output",
            return_value=b"mooncake-common/first.cpp\0docs/second.rst\0",
        ) as diff:
            selected = CI.prepare_push(
                {"merge_group": {"head_sha": HEAD, "base_sha": BASE}}, FILTERS
            )
        self.assertEqual(
            diff.call_args.args[0],
            ["git", "diff", "--name-only", "--no-renames", "-z", BASE, HEAD],
        )
        self.assertEqual(selected["sha"], HEAD)
        self.assertEqual(selected["base_sha"], BASE)
        self.assertTrue(selected["src"])
        self.assertTrue(selected["docs"])

    def test_merge_group_never_falls_back_to_a_branch_or_head_parent(self):
        for base in ("0" * 40, "main", ""):
            with self.subTest(base=base), patch.object(
                CI.subprocess, "check_output"
            ) as diff:
                with self.assertRaises(ValueError):
                    CI.prepare_push(
                        {"merge_group": {"head_sha": HEAD, "base_sha": base}}, FILTERS
                    )
                diff.assert_not_called()

    def test_push_workflow_preserves_the_e2e_artifact_lookup(self):
        workflow = yaml.safe_load((ROOT / ".github/workflows/ci-main.yml").read_text())
        self.assertEqual(workflow["name"], "Build & Test (Linux)")
        self.assertEqual(
            workflow.get("on", workflow.get(True)),
            {
                "push": {"branches": ["main", "release/**"]},
                "pull_request": {
                    "branches": ["main", "release/**"],
                    "types": ["opened", "synchronize", "reopened"],
                },
                "merge_group": {"types": ["checks_requested"], "branches": ["main"]},
            },
        )
        self.assertEqual(workflow["jobs"]["ci"]["uses"], "./.github/workflows/ci.yml")
        self.assertEqual(
            workflow["jobs"]["ci"]["with"]["run_heavy"],
            "${{ github.event_name != 'pull_request' }}",
        )


class AutomaticPRTest(unittest.TestCase):
    def setUp(self):
        self.workflow = yaml.safe_load(
            (ROOT / ".github/workflows/ci-main.yml").read_text()
        )

    def test_pr_checks_use_merge_revision_and_cannot_authorize_heavy_jobs(self):
        self.assertEqual(
            self.workflow["permissions"],
            {"contents": "read", "pull-requests": "read"},
        )
        jobs = self.workflow["jobs"]
        selector = jobs["select"]
        self.assertEqual(
            selector["steps"][0]["with"]["ref"],
            "${{ github.event.merge_group.head_sha || github.sha }}",
        )
        self.assertFalse(selector["steps"][0]["with"]["persist-credentials"])
        self.assertEqual(
            selector["steps"][-1]["if"], "github.event_name != 'pull_request'"
        )
        path_filter = next(s for s in selector["steps"] if s.get("id") == "filter")
        self.assertEqual(path_filter["if"], "github.event_name == 'pull_request'")
        self.assertEqual(path_filter["with"]["filters"], ".github/ci-paths.json")
        self.assertIn("steps.filter.outputs.docs", selector["outputs"]["docs"])
        self.assertIn("github.sha", selector["outputs"]["sha"])
        self.assertIn(
            "github.event.pull_request.base.sha", selector["outputs"]["base_sha"]
        )
        self.assertEqual(
            jobs["ci"]["with"]["run_heavy"],
            "${{ github.event_name != 'pull_request' }}",
        )
        for job in jobs.values():
            self.assertNotIn("secrets", job)
        reporter = jobs["queue-heavy-result"]
        self.assertEqual(
            reporter["if"], "github.event_name == 'merge_group' && always()"
        )
        self.assertEqual(reporter["permissions"], {"statuses": "write"})
        self.assertTrue(
            all(
                s.get("uses", "").startswith("actions/github-script@")
                for s in reporter["steps"]
            )
        )
        self.assertEqual(
            self.workflow["concurrency"]["cancel-in-progress"],
            "${{ github.event_name != 'push' }}",
        )

    def test_required_automatic_result_cannot_be_satisfied_by_missing_checks(self):
        gate = self.workflow["jobs"]["ordinary-result"]
        # This PR check must be distinct from the optional comment-run status,
        # which is written on the head SHA and must not override a merge test.
        self.assertNotEqual(gate["name"], CI.ORDINARY)
        self.assertEqual(gate["if"], "github.event_name != 'push' && always()")
        script = gate["steps"][0]["run"]
        for result, ordinary, passed in (
            ("success", "success", True),
            ("failure", "success", False),
            ("cancelled", "success", False),
            ("skipped", "", False),
            ("success", "failure", False),
            ("success", "", False),
        ):
            with self.subTest(result=result, ordinary=ordinary):
                completed = subprocess.run(
                    ["bash", "-ec", script],
                    env={**os.environ, "RESULT": result, "ORDINARY_RESULT": ordinary},
                    timeout=5,
                )
                self.assertEqual(completed.returncode == 0, passed)


class ControllerIOTest(unittest.TestCase):
    def test_api_pagination_reads_beyond_the_first_page(self):
        api = CI.GitHub.__new__(CI.GitHub)
        first = [{"filename": f"docs/{i}.rst"} for i in range(100)]
        last = [{"filename": "mooncake-common/foo.cpp"}]
        with patch.object(api, "request", side_effect=[first, last]) as request:
            files = list(api.pages("pulls/7/files"))
        self.assertEqual(request.call_count, 2)
        self.assertEqual(
            request.call_args.args, ("GET", "pulls/7/files?per_page=100&page=2")
        )
        self.assertTrue(CI.classify(files, 101, FILTERS)["src"])

    def test_http_status_is_sent_to_the_selected_commit(self):
        environment = {
            **ENV,
            "GITHUB_API_URL": "https://api.github.com",
            "GH_TOKEN": "test-token",
        }
        with patch.dict(os.environ, environment):
            api = CI.GitHub()
            with patch.object(
                CI.urllib.request, "urlopen", return_value=io.BytesIO(b"{}")
            ) as send:
                CI.status(api, HEAD, CI.ORDINARY, "pending", "Requested")
        request = send.call_args.args[0]
        self.assertEqual(
            request.full_url,
            f"https://api.github.com/repos/example/repo/statuses/{HEAD}",
        )
        self.assertEqual(request.method, "POST")
        self.assertEqual(json.loads(request.data)["context"], CI.ORDINARY)

    def test_request_cli_exports_only_validated_revisions_and_boolean_selectors(self):
        with tempfile.TemporaryDirectory() as directory:
            event_path = Path(directory) / "event.json"
            output_path = Path(directory) / "output"
            event_path.write_text(json.dumps(event()))
            environment = {
                **ENV,
                "GITHUB_EVENT_PATH": str(event_path),
                "GITHUB_OUTPUT": str(output_path),
            }
            with patch.dict(os.environ, environment), patch.object(
                CI, "GitHub", return_value=FakeGitHub()
            ), patch("sys.argv", ["comment_ci.py", "request"]):
                CI.main()
            outputs = dict(
                line.split("=", 1) for line in output_path.read_text().splitlines()
            )
        self.assertEqual(outputs["accepted"], "true")
        self.assertEqual(outputs["sha"], HEAD)
        self.assertEqual(outputs["base_sha"], BASE)
        self.assertEqual(outputs["src"], "true")


class WorkflowBoundaryTest(unittest.TestCase):
    def test_trusted_controller_and_read_only_execution_are_separate(self):
        control = yaml.safe_load(
            (ROOT / ".github/workflows/ci-comment.yml").read_text()
        )
        self.assertEqual(set(control.get("on", control.get(True))), {"issue_comment"})
        self.assertEqual(control["permissions"], {})
        self.assertEqual(control["jobs"]["ci"]["permissions"], {"contents": "read"})
        self.assertTrue(control["jobs"]["ci"]["with"]["run_heavy"])
        self.assertNotIn("'/ci heavy'", control["jobs"]["request"]["if"])
        for job in ("request", "report"):
            steps = control["jobs"][job]["steps"]
            checkout = steps[0]["with"]
            self.assertEqual(checkout["ref"], "${{ github.workflow_sha }}")
            self.assertFalse(checkout["persist-credentials"])
            self.assertTrue(
                all("download-artifact" not in s.get("uses", "") for s in steps)
            )

    def test_reusable_builds_receive_authorized_sha_and_no_secrets(self):
        workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())
        self.assertEqual(set(workflow.get("on", workflow.get(True))), {"workflow_call"})
        for name, job in workflow["jobs"].items():
            with self.subTest(job=name):
                self.assertNotIn("secrets", job)
                if "uses" in job:
                    self.assertEqual(
                        job["with"]["checkout_ref"], "${{ inputs.checkout_ref }}"
                    )
                for step in job.get("steps", []):
                    if step.get("uses", "").startswith("actions/checkout@"):
                        self.assertEqual(
                            step["with"]["ref"], "${{ inputs.checkout_ref }}"
                        )
                        self.assertFalse(step["with"]["persist-credentials"])

    def test_heavy_jobs_wait_for_ordinary_success_and_writer_authorization(self):
        jobs = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())["jobs"]
        for name in (
            "build-wheel",
            "unit-tests",
            "build-wheel-cu13",
            "build-wheel-cu13-arm64",
            "build-wheel-rocm",
            "build-wheel-xpu",
            "tent-ci",
            "store-rs-ci",
            "build-master-macos",
        ):
            with self.subTest(job=name):
                self.assertEqual(jobs[name]["needs"], ["ordinary-gate"])
                self.assertIn("inputs.run_heavy", jobs[name]["if"])
                self.assertIn(name, jobs["ci-gate"]["needs"])
        self.assertEqual(jobs["test-wheel-ubuntu"]["needs"], ["build-wheel"])

    def test_result_gates_reject_missing_required_work(self):
        jobs = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())["jobs"]
        script = jobs["ordinary-gate"]["steps"][0]["run"]
        for fast, docs, expected, passed in (
            ("success", "skipped", "skipped", True),
            ("success", "success", "success", True),
            ("failure", "skipped", "skipped", False),
            ("success", "skipped", "success", False),
            ("cancelled", "success", "success", False),
        ):
            result = subprocess.run(
                ["bash", "-e", "-c", script],
                env={
                    **os.environ,
                    "FAST": fast,
                    "DOCS": docs,
                    "EXPECTED_DOCS": expected,
                },
                timeout=5,
            )
            self.assertEqual(result.returncode == 0, passed)


if __name__ == "__main__":
    unittest.main()
