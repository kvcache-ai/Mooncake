"""Regression tests for dual-SHA ephemeral merge checkout and CTest error annotations."""

import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[3]
HEAVY_WF = ROOT / ".github/workflows/_ci-heavy.yml"
COMMENT_WF = ROOT / ".github/workflows/ci-comment.yml"
WHEEL_WF = ROOT / ".github/workflows/_build-wheel.yaml"
ROCM_WF = ROOT / ".github/workflows/ci_rocm.yml"
XPU_WF = ROOT / ".github/workflows/ci_xpu.yml"
CI_PATHS = ROOT / ".github/ci-paths.json"
MERGE_SH = ROOT / "scripts/ci/merge_pr_head.sh"
SUMMARIZE_SH = ROOT / ".github/actions/ctest-diagnostics/summarize.sh"


def _git(cwd, *args):
    return subprocess.run(
        ["git", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
        timeout=15,
    ).stdout.strip()


class DualShaMergeCheckoutTest(unittest.TestCase):
    def test_workflows_wire_base_ref_and_pr_number(self):
        self.assertTrue(MERGE_SH.is_file())
        paths = json.loads(CI_PATHS.read_text())
        for group in ("src", "tent", "store_rs"):
            self.assertIn("scripts/ci/merge_pr_head.sh", paths[group], group)

        comment = yaml.safe_load(COMMENT_WF.read_text())
        ci_with = comment["jobs"]["ci"]["with"]
        self.assertEqual(ci_with["base_ref"], "${{ needs.request.outputs.base_sha }}")
        self.assertEqual(ci_with["pr_number"], "${{ needs.request.outputs.number }}")

        heavy = yaml.safe_load(HEAVY_WF.read_text())
        for wf_path in (HEAVY_WF, WHEEL_WF, ROCM_WF, XPU_WF):
            wf = yaml.safe_load(wf_path.read_text())
            on_block = wf.get("on") or wf[True]
            inputs = on_block["workflow_call"]["inputs"]
            self.assertIn("base_ref", inputs, wf_path.name)
            self.assertIn("pr_number", inputs, wf_path.name)

        for job_name in (
            "build-wheel",
            "build-wheel-cu13",
            "build-wheel-cu13-arm64",
            "build-wheel-rocm",
            "build-wheel-xpu",
        ):
            job_with = heavy["jobs"][job_name]["with"]
            self.assertEqual(job_with["base_ref"], "${{ inputs.base_ref }}", job_name)
            self.assertEqual(job_with["pr_number"], "${{ inputs.pr_number }}", job_name)

        for job_name in ("test-wheel-ubuntu", "unit-tests", "tent-ci", "store-rs-ci"):
            steps = heavy["jobs"][job_name]["steps"]
            merge_step = next(
                s for s in steps if s.get("name") == "Merge PR head onto pinned base"
            )
            self.assertEqual(
                merge_step["run"].strip(), "bash scripts/ci/merge_pr_head.sh", job_name
            )
            checkout = next(
                s
                for s in steps
                if str(s.get("uses", "")).startswith("actions/checkout@")
            )
            # In GitHub Actions expressions, 0 is falsy so `cond && 0 || 1` always
            # evaluates to 1. Verify we use `base_ref == '' && 1 || 0` instead.
            self.assertEqual(
                checkout["with"]["fetch-depth"],
                "${{ inputs.base_ref == '' && 1 || 0 }}",
                job_name,
            )

        for wf_path, job_name in (
            (WHEEL_WF, "build"),
            (ROCM_WF, "build-wheel-rocm"),
            (XPU_WF, "build-wheel-xpu"),
        ):
            wf = yaml.safe_load(wf_path.read_text())
            steps = wf["jobs"][job_name]["steps"]
            merge_step = next(
                s for s in steps if s.get("name") == "Merge PR head onto pinned base"
            )
            self.assertEqual(
                merge_step["run"].strip(),
                "bash scripts/ci/merge_pr_head.sh",
                wf_path.name,
            )
            checkout = next(
                s
                for s in steps
                if str(s.get("uses", "")).startswith("actions/checkout@")
            )
            self.assertEqual(
                checkout["with"]["fetch-depth"],
                "${{ inputs.base_ref == '' && 1 || 0 }}",
                wf_path.name,
            )

    def test_ephemeral_merge_inherits_main_actions_and_handles_conflicts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            origin = root / "origin.git"
            seed = root / "seed"
            work = root / "work"

            _git(root, "init", "--bare", str(origin))
            _git(root, "clone", str(origin), str(seed))
            _git(seed, "config", "user.name", "Test")
            _git(seed, "config", "user.email", "test@example.com")

            # Initial commit shared by main and a stale PR.
            (seed / "shared.txt").write_text("v1\n")
            _git(seed, "add", "shared.txt")
            _git(seed, "commit", "-m", "initial")
            _git(seed, "branch", "-M", "main")
            _git(seed, "push", "origin", "main")

            # Stale PR branch created before main adds .github/actions/setup-swap.
            _git(seed, "checkout", "-b", "stale-pr")
            (seed / "pr_feature.txt").write_text("feature\n")
            _git(seed, "add", "pr_feature.txt")
            _git(seed, "commit", "-m", "stale pr change")
            pr_head_sha = _git(seed, "rev-parse", "HEAD")
            _git(seed, "push", "origin", "HEAD:refs/pull/42/head")

            # Conflicting PR branch modifying shared.txt.
            _git(seed, "checkout", "main")
            _git(seed, "checkout", "-b", "conflict-pr")
            (seed / "shared.txt").write_text("pr-conflict\n")
            _git(seed, "add", "shared.txt")
            _git(seed, "commit", "-m", "conflicting pr change")
            conflict_sha = _git(seed, "rev-parse", "HEAD")
            _git(seed, "push", "origin", "HEAD:refs/pull/43/head")

            # Main advances with new CI action + edit to shared.txt.
            _git(seed, "checkout", "main")
            swap_dir = seed / ".github/actions/setup-swap"
            swap_dir.mkdir(parents=True)
            (swap_dir / "action.yml").write_text("name: Setup swap\n")
            (seed / "shared.txt").write_text("main-v2\n")
            _git(seed, "add", ".github/actions/setup-swap/action.yml", "shared.txt")
            _git(seed, "commit", "-m", "add setup-swap on main")
            base_sha = _git(seed, "rev-parse", "HEAD")
            _git(seed, "push", "origin", "main")

            # Case 1: Stale PR merges cleanly onto base_sha and inherits setup-swap.
            _git(root, "clone", "--branch", "main", str(origin), str(work))
            _git(work, "checkout", "--detach", base_sha)
            res = subprocess.run(
                ["bash", str(MERGE_SH)],
                cwd=work,
                check=False,
                env={
                    **os.environ,
                    "GITHUB_WORKSPACE": str(work),
                    "BASE_REF": base_sha,
                    "CHECKOUT_REF": pr_head_sha,
                    "PR_NUMBER": "42",
                },
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
            self.assertTrue((work / ".github/actions/setup-swap/action.yml").is_file())
            self.assertEqual((work / "pr_feature.txt").read_text(), "feature\n")

            # Case 2: Conflicting PR fails fast with a Merge conflict annotation.
            _git(work, "checkout", "--detach", base_sha)
            res_conflict = subprocess.run(
                ["bash", str(MERGE_SH)],
                cwd=work,
                check=False,
                env={
                    **os.environ,
                    "GITHUB_WORKSPACE": str(work),
                    "BASE_REF": base_sha,
                    "CHECKOUT_REF": conflict_sha,
                    "PR_NUMBER": "43",
                },
                capture_output=True,
                text=True,
                timeout=15,
            )
            self.assertNotEqual(res_conflict.returncode, 0)
            self.assertIn("::error title=Merge conflict::", res_conflict.stdout)
            self.assertEqual(_git(work, "status", "--porcelain"), "")


class CTestDiagnosticsAnnotationTest(unittest.TestCase):
    def test_summarize_emits_capped_error_annotations(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            summary = root / "summary.md"
            failed_log = root / "LastTestsFailed.log"
            last_log = root / "LastTest.log"
            failed_log.write_text("1:target_a\n2:target_b\n")
            last_log.write_text(
                "[  FAILED  ] Suite.Case1 (12 ms)\n"
                "[  FAILED  ] Suite.Case2 (15 ms)\n"
                "[  FAILED  ] Suite.Case3 (18 ms)\n"
                "[  FAILED  ] Suite.Case4 (20 ms)\n"
                "[  FAILED  ] Suite.Case5 (22 ms)\n"
                "[  FAILED  ] Suite.Case6 (25 ms)\n"
                "[  FAILED  ] 6 tests, listed below:\n"
            )
            res = subprocess.run(
                [
                    "bash",
                    str(SUMMARIZE_SH),
                    "PR CTest failure",
                    str(failed_log),
                    str(last_log),
                ],
                check=False,
                env={**os.environ, "GITHUB_STEP_SUMMARY": str(summary)},
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            annotations = [
                line
                for line in res.stdout.splitlines()
                if line.startswith("::error title=Failed CTest::")
            ]
            self.assertEqual(len(annotations), 5)
            self.assertEqual(annotations[0], "::error title=Failed CTest::Suite.Case1")
            self.assertIn("### Failed test cases", summary.read_text())

    def test_summarize_fallback_with_fewer_than_five_targets_exits_zero(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            summary = root / "summary.md"
            failed_log = root / "LastTestsFailed.log"
            last_log = root / "LastTest.log"
            failed_log.write_text("1:timeout_target_a\n2:crash_target_b\n")
            last_log.write_text("Test timed out without gtest FAILED lines\n")
            res = subprocess.run(
                [
                    "bash",
                    str(SUMMARIZE_SH),
                    "PR CTest failure",
                    str(failed_log),
                    str(last_log),
                ],
                check=False,
                env={**os.environ, "GITHUB_STEP_SUMMARY": str(summary)},
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            annotations = [
                line
                for line in res.stdout.splitlines()
                if line.startswith("::error title=Failed CTest::")
            ]
            self.assertEqual(
                annotations,
                [
                    "::error title=Failed CTest::timeout_target_a",
                    "::error title=Failed CTest::crash_target_b",
                ],
            )


if __name__ == "__main__":
    unittest.main()
