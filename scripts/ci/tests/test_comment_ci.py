"""Behavioral unit tests for scripts/ci/comment_ci.py."""

import copy
import importlib.util
import json
import os
from pathlib import Path
import unittest
from unittest.mock import patch
import urllib.error


ROOT = Path(__file__).resolve().parents[3]
SPEC = importlib.util.spec_from_file_location(
    "comment_ci", ROOT / "scripts/ci/comment_ci.py"
)
assert SPEC is not None and SPEC.loader is not None
CI = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CI)
FILTERS = json.loads((ROOT / ".github/ci-paths.json").read_text())
HEAD = "a" * 40
NEW_HEAD = "c" * 40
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
            "base": {"ref": "main"},
            "changed_files": 1,
        }
        self.files = [{"filename": "mooncake-common/foo.cpp"}]
        self.permission = {"permission": "write"}
        self.statuses = []
        self.comments = []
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
            return {}
        if path == "issues/7/comments":
            self.comments.append(data["body"])
            return {}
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


def make_event(body="/ci", *, login="writer", user_type="User"):
    return {
        "issue": {"number": 7, "pull_request": {"url": "unused"}},
        "comment": {
            "body": body,
            "user": {"login": login, "type": user_type},
        },
    }


class CommentCITest(unittest.TestCase):
    def setUp(self):
        self.api = FakeGitHub()
        env = patch.dict(os.environ, ENV)
        env.start()
        self.addCleanup(env.stop)

    def test_authorization_requires_human_writer(self):
        for body, login, user_type in (
            ("/ci", "dependabot[bot]", "Bot"),
            ("/ci", "fake[bot]", "User"),
            ("/ci help", "writer", "User"),
        ):
            with self.subTest(body=body, login=login, user_type=user_type):
                self.api = FakeGitHub()
                self.assertEqual(
                    CI.prepare(
                        self.api,
                        make_event(body, login=login, user_type=user_type),
                        FILTERS,
                    ),
                    {},
                )
                self.assertEqual(self.api.calls, [])

        not_found = urllib.error.HTTPError("url", 404, "Not Found", {}, None)
        for perm in (
            {"permission": "none"},
            {"permission": "read"},
            {"permission": "triage"},
            not_found,
        ):
            with self.subTest(perm=perm):
                self.api = FakeGitHub()
                self.api.permission = perm
                self.assertEqual(CI.prepare(self.api, make_event(), FILTERS), {})
                self.assertEqual(self.api.statuses, [])
                self.assertEqual(len(self.api.comments), 1)
                self.assertFalse(any(p == "pulls/7" for _, p, _ in self.api.calls))

        for perm in (
            {"permission": "write"},
            {"permission": "maintain"},
            {"permission": "admin"},
            {"permission": "read", "user": {"permissions": {"push": True}}},
        ):
            with self.subTest(perm=perm):
                self.api = FakeGitHub()
                self.api.permission = perm
                out = CI.prepare(self.api, make_event(login="user/name"), FILTERS)
                self.assertTrue(out["accepted"])
                self.assertIn(
                    ("GET", "collaborators/user%2Fname/permission", None),
                    self.api.calls,
                )

    def test_classify_renames_truncation_and_command_modes(self):
        self.api.files = [
            {
                "filename": "README.md",
                "previous_filename": "mooncake-store-rs/src/lib.rs",
            }
        ]
        out = CI.prepare(self.api, make_event("/ci"), FILTERS)
        self.assertEqual(
            (out["src"], out["tent"], out["store_rs"]),
            (False, False, True),
        )

        # Truncated file list conservatively selects all heavy groups.
        self.assertEqual(
            CI.classify([{"filename": "README.md"}], 2, FILTERS),
            {"src": True, "tent": True, "store_rs": True},
        )

        # Docs-only PR short-circuits to green without starting heavy jobs.
        self.api = FakeGitHub()
        self.api.files = [{"filename": "docs/index.md"}]
        self.assertEqual(CI.prepare(self.api, make_event("/ci"), FILTERS), {})
        self.assertEqual(self.api.statuses[0]["state"], "success")

        # /ci all ignores path selection and runs all heavy groups.
        self.api = FakeGitHub()
        self.api.files = [{"filename": "docs/index.md"}]
        out = CI.prepare(self.api, make_event("/ci all\n"), FILTERS)
        self.assertTrue(out["accepted"])
        self.assertTrue(out["src"] and out["tent"] and out["store_rs"])

    def test_prepare_rejects_non_target_and_toctou_mutation(self):
        self.api.pr["base"]["ref"] = "feature/other"
        self.assertEqual(CI.prepare(self.api, make_event(), FILTERS), {})
        self.assertEqual(self.api.statuses, [])

        self.api = FakeGitHub()
        self.api.after_files = lambda pr: pr["head"].update({"sha": NEW_HEAD})
        self.assertEqual(CI.prepare(self.api, make_event(), FILTERS), {})
        self.assertEqual(self.api.statuses, [])
        self.assertIn("changed while preparing", self.api.comments[0])

        # Failing to post the acceptance comment must not leave an orphan pending status.
        self.api = FakeGitHub()
        forbidden = urllib.error.HTTPError("url", 403, "Forbidden", {}, None)
        orig_request = self.api.request

        def fail_comment(method, path, data=None):
            if path == "issues/7/comments":
                raise forbidden
            return orig_request(method, path, data)

        self.api.request = fail_comment
        with self.assertRaises(urllib.error.HTTPError):
            CI.prepare(self.api, make_event(), FILTERS)
        self.assertEqual(self.api.statuses, [])

    def test_report_fencing_rerun_and_cancellation(self):
        # Claimed by a different run -> must not overwrite status or comment.
        self.api.statuses = [
            {
                "context": CI.HEAVY,
                "target_url": "https://github.com/example/repo/actions/runs/999/attempts/1",
            }
        ]
        CI.report(self.api, sha=HEAD, number=7, heavy_result="success")
        self.assertEqual(len(self.api.statuses), 1)
        self.assertEqual(self.api.comments, [])

        # Re-run failed jobs (higher attempt on same run) may update status.
        self.api.statuses = [
            {
                "context": CI.HEAVY,
                "target_url": "https://github.com/example/repo/actions/runs/123/attempts/1",
            }
        ]
        with patch.dict(os.environ, {"GITHUB_RUN_ATTEMPT": "2"}):
            CI.report(self.api, sha=HEAD, number=7, heavy_result="success")
        self.assertEqual(self.api.statuses[0]["state"], "success")
        self.assertIn("/attempts/2", self.api.statuses[0]["target_url"])

        # Missing/skipped result never passes.
        for bad in ("", "skipped", "failure"):
            with self.subTest(bad=bad):
                self.api = FakeGitHub()
                self.api.statuses = [
                    {
                        "context": CI.HEAVY,
                        "target_url": CI.run_url(),
                    }
                ]
                CI.report(self.api, sha=HEAD, number=7, heavy_result=bad)
                self.assertEqual(self.api.statuses[0]["state"], "failure")

        # Superseded cancel updates old commit status without spamming the PR.
        self.api = FakeGitHub()
        self.api.pr["head"]["sha"] = NEW_HEAD
        self.api.statuses = [{"context": CI.HEAVY, "target_url": CI.run_url()}]
        CI.report(self.api, sha=HEAD, number=7, heavy_result="cancelled")
        self.assertEqual(self.api.statuses[0]["state"], "failure")
        self.assertEqual(self.api.statuses[0]["description"], "Heavy CI: superseded")
        self.assertEqual(self.api.comments, [])

        # Active-head cancel reports cancelled status and comment.
        self.api = FakeGitHub()
        self.api.statuses = [{"context": CI.HEAVY, "target_url": CI.run_url()}]
        CI.report(self.api, sha=HEAD, number=7, heavy_result="cancelled")
        self.assertEqual(self.api.statuses[0]["state"], "failure")
        self.assertEqual(self.api.statuses[0]["description"], "Heavy CI: cancelled")
        self.assertIn("**cancelled**", self.api.comments[0])


if __name__ == "__main__":
    unittest.main()
