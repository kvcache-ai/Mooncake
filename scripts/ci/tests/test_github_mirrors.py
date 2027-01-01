"""Check CI download routes without contacting GitHub, T-One or a mirror."""

import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

import yaml


ROOT = Path(__file__).resolve().parents[3]


class GitHubMirrorTest(unittest.TestCase):
    def test_tone_clones_mooncake_from_github(self):
        workflow = yaml.safe_load(
            (ROOT / ".github/workflows/integration-test.yml").read_text()
        )
        steps = workflow["jobs"]["test-sglang-integration"]["steps"]
        trigger = next(s["run"] for s in steps if s.get("name") == "trigger T-one test")
        # Provide an artifact up front and intercept the one job creation request.
        script = re.sub(r"\$\{\{.*?\}\}", "fixture", trigger)
        with tempfile.TemporaryDirectory() as tmp:
            subprocess.run(
                [
                    "bash",
                    "-e",
                    "-c",
                    """curl() {
                        while [ "$1" != "-d" ]; do shift; done
                        echo "$2" > request.json
                        echo '{"code":200,"data":{"id":1}}'
                    }
                    """
                    + script,
                ],
                cwd=tmp,
                env={**os.environ, "GITHUB_ENV": "env", "TESTPYPI_ARTIFACT_ID": "42"},
                check=True,
                capture_output=True,
                timeout=10,
            )
            request = json.loads((Path(tmp) / "request.json").read_text())
            job_env = dict(item.split("=", 1) for item in request["env_info"].split())
            # tone-cli's installer uses this literal mirror before our scripts run.
            upstream = "https://github.com/kvcache-ai/Mooncake.git"
            mirror = "https://ghfast.top/"
            other = mirror + "https://github.com/other/repo.git"
            for original, expected in ((mirror + upstream, upstream), (other, other)):
                actual = subprocess.check_output(
                    ["git", "ls-remote", "--get-url", original],
                    cwd=tmp,
                    env={
                        **os.environ,
                        "GIT_CONFIG_GLOBAL": os.devnull,
                        "GIT_CONFIG_NOSYSTEM": "1",
                        **job_env,
                    },
                    text=True,
                )
                self.assertEqual(actual.strip(), expected)

    def test_ylt_mirror_keeps_pinned_upstream_fallback(self):
        module = ROOT / "mooncake-common/FindYLT.cmake"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "ylt").mkdir()
            (root / "ylt/CMakeLists.txt").write_text(
                "add_library(yalantinglibs INTERFACE)\n"
            )
            (root / "CMakeLists.txt").write_text(
                "cmake_minimum_required(VERSION 3.16)\nproject(probe NONE)\n"
                'set(FETCHCONTENT_SOURCE_DIR_YALANTINGLIBS "${CMAKE_CURRENT_SOURCE_DIR}/ylt")\n'
                f'include("{module.as_posix()}")\n'
            )
            result = subprocess.run(
                [
                    "cmake",
                    "-S",
                    ".",
                    "-B",
                    "build",
                    "--trace-expand",
                    f"--trace-source={module}",
                    "-DGH_MIRROR=https://mirror.invalid/",
                ],
                cwd=tmp,
                text=True,
                capture_output=True,
                check=True,
                timeout=15,
            )
            self.assertRegex(
                result.stderr,
                r"FetchContent_Declare\(yalantinglibs URL https://mirror.invalid/"
                r"(https://github.com/alibaba/yalantinglibs/archive/\w+\.tar\.gz)[; ]"
                r"\1 URL_HASH SHA256=[a-f0-9]{64}",
            )
