import os
import pathlib
import subprocess
import unittest

import yaml


REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]
CI_WORKFLOW = yaml.safe_load((REPO_ROOT / ".github/workflows/ci.yml").read_text())


class CiApprovalGateTests(unittest.TestCase):
    def test_obsolete_approval_and_macos_files_are_removed(self):
        removed_paths = [
            ".github/workflows/ci-macos.yml",
            ".github/workflows/ci-on-approval-signal.yml",
            ".github/workflows/ci-retrigger.yml",
            ".github/actions/check-approval/action.yml",
        ]
        for rel_path in removed_paths:
            self.assertFalse(
                (REPO_ROOT / rel_path).exists(),
                f"Expected obsolete file {rel_path} to be removed",
            )

    def test_fast_checks_exposes_macos_filter_without_legacy_approval(self):
        fast = CI_WORKFLOW["jobs"]["fast-checks"]
        self.assertNotIn("run_ci", fast["outputs"])
        self.assertIn("macos", fast["outputs"])
        self.assertNotIn("permissions", fast)

        for step in fast["steps"]:
            self.assertNotIn("check-approval", str(step.get("uses", "")))

        filter_step = next(s for s in fast["steps"] if s.get("id") == "filter")
        filters = yaml.safe_load(filter_step["with"]["filters"])
        self.assertIn("macos", filters)
        for required_path in (
            "mooncake-common/**",
            "mooncake-transfer-engine/**",
            "mooncake-store/**",
            "mooncake-integration/**",
            "extern/**",
            "cmake/**",
            "CMakeLists.txt",
            ".github/workflows/ci.yml",
        ):
            self.assertIn(required_path, filters["macos"])

    def test_no_custom_approval_or_environment_gate_job_exists(self):
        jobs = CI_WORKFLOW["jobs"]
        self.assertNotIn("approve-heavy-ci", jobs)
        for job_name, job in jobs.items():
            self.assertNotIn(
                "environment",
                job,
                f"{job_name} should not declare an environment gate",
            )

    def test_downstream_jobs_depend_directly_on_fast_checks(self):
        jobs = CI_WORKFLOW["jobs"]
        self.assertEqual(jobs["docs-check"]["needs"], ["fast-checks"])
        self.assertEqual(jobs["test-wheel-ubuntu"]["needs"], ["build-wheel"])

        gated_jobs_by_filter = {
            "docs-check": "docs",
            "build-wheel": "src",
            "unit-tests": "src",
            "build-wheel-cu13": "src",
            "build-wheel-cu13-arm64": "src",
            "build-wheel-rocm": "src",
            "build-wheel-xpu": "src",
            "tent-ci": "tent",
            "store-rs-ci": "store_rs",
            "build-master-macos": "macos",
        }
        for job_name, filter_key in gated_jobs_by_filter.items():
            job = jobs[job_name]
            self.assertEqual(
                job["needs"],
                ["fast-checks"],
                f"{job_name} must depend directly on fast-checks",
            )
            self.assertEqual(
                job["if"],
                f"needs.fast-checks.outputs.{filter_key} == 'true'",
            )

    def test_build_master_macos_runs_on_macos_and_smoke_tests_master(self):
        macos_job = CI_WORKFLOW["jobs"]["build-master-macos"]
        self.assertEqual(macos_job["runs-on"], "macos-15")
        run_cmds = "\n".join(str(step.get("run", "")) for step in macos_job["steps"])
        self.assertIn("--target mooncake_master", run_cmds)
        self.assertIn("mooncake_master --version", run_cmds)

    def test_ci_gate_enforces_macos_build_without_custom_approval_step(self):
        gate = CI_WORKFLOW["jobs"]["ci-gate"]
        self.assertNotIn("approve-heavy-ci", gate["needs"])
        self.assertIn("build-master-macos", gate["needs"])

        step_names = [step["name"] for step in gate["steps"]]
        self.assertNotIn("Require approval for heavy CI", step_names)
        self.assertNotIn("Check heavy CI approval", step_names)
        self.assertIn("Check macOS build job", step_names)

        macos_step = next(
            s for s in gate["steps"] if s["name"] == "Check macOS build job"
        )
        self.assertIn("outputs.macos == 'true'", macos_step["env"]["EXPECTED"])
        self.assertEqual(
            macos_step["env"]["RESULT"],
            "${{ needs.build-master-macos.result }}",
        )

        for expected, result, passes in (
            ("success", "success", True),
            ("skipped", "skipped", True),
            ("success", "skipped", False),
            ("success", "failure", False),
            ("success", "cancelled", False),
            ("skipped", "failure", False),
        ):
            proc = subprocess.run(
                ["bash", "-ec", macos_step["run"]],
                env={
                    **os.environ,
                    "EXPECTED": expected,
                    "RESULT": result,
                },
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(
                proc.returncode == 0,
                passes,
                f"{macos_step['name']} expected={expected} result={result}",
            )


if __name__ == "__main__":
    unittest.main()
