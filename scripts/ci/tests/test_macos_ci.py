"""Exercise the macOS gate with selected, skipped, and failed builds."""

import itertools
import os
from pathlib import Path
import subprocess
import unittest

import yaml


ROOT = Path(__file__).resolve().parents[3]


class MacOSGateTests(unittest.TestCase):
    def test_gate_requires_success_for_selected_builds(self):
        workflow = yaml.safe_load((ROOT / ".github/workflows/ci-macos.yml").read_text())
        script = workflow["jobs"]["macos-gate"]["steps"][0]["run"]
        for selector, selected, build in itertools.product(
            ("success", "failure", "cancelled", "skipped"),
            ("true", "false", ""),
            ("success", "failure", "cancelled", "skipped"),
        ):
            with self.subTest(selector=selector, selected=selected, build=build):
                result = subprocess.run(
                    ["bash", "-e", "-o", "pipefail", "-c", script],
                    env={
                        **os.environ,
                        "SELECTOR_RESULT": selector,
                        "MACOS": selected,
                        "BUILD_RESULT": build,
                    },
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                expected = selector == "success" and (
                    (selected == "true" and build == "success")
                    or (selected == "false" and build == "skipped")
                )
                self.assertEqual(
                    result.returncode == 0, expected, result.stdout + result.stderr
                )


if __name__ == "__main__":
    unittest.main()
