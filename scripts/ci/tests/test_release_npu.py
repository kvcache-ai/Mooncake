"""Unit tests for independent Ascend NPU release tags."""

from __future__ import annotations

import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

import yaml


REPO = Path(__file__).resolve().parents[3]
NPU_WF = REPO / ".github/workflows/release-npu.yaml"
OTHER_RELEASE_WFS = (
    REPO / ".github/workflows/release.yaml",
    REPO / ".github/workflows/release-cuda13.yaml",
    REPO / ".github/workflows/release-non-cuda.yaml",
    REPO / ".github/workflows/release-rocm.yaml",
    REPO / ".github/workflows/release-xpu.yaml",
    REPO / ".github/workflows/release-musa.yaml",
    REPO / ".github/workflows/release-memfabric.yaml",
    REPO / ".github/workflows/pre-release.yaml",
)


def github_filter_matches(pattern: str, tag: str) -> bool:
    """Match a GitHub Actions tag filter, which supports `+` and `[...]`."""
    regex = []
    index = 0
    while index < len(pattern):
        char = pattern[index]
        if pattern.startswith("**", index):
            regex.append(".*")
            index += 2
            continue
        if char == "*":
            regex.append("[^/]*")
        elif char in "+?":
            regex.append(char)
        elif char == "[":
            end = pattern.index("]", index)
            regex.append(pattern[index : end + 1])
            index = end
        else:
            regex.append(re.escape(char))
        index += 1
    return re.fullmatch("".join(regex), tag) is not None


def matches_tags(patterns: list[str], tag: str) -> bool:
    matched = False
    for p in patterns:
        if p.startswith("!"):
            if github_filter_matches(p[1:], tag):
                matched = False
        elif github_filter_matches(p, tag):
            matched = True
    return matched


class ReleaseNpuWorkflowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.wf = yaml.load(NPU_WF.read_text(encoding="utf-8"), Loader=yaml.BaseLoader)
        cls.align_script = next(
            s["run"]
            for s in cls.wf["jobs"]["build"]["steps"]
            if s.get("name") == "Align wheel version with release tag"
        )

    def test_tag_filters_and_isolation(self) -> None:
        npu_tags = self.wf["on"]["push"]["tags"]
        for tag, expected in (
            ("v0.3.15", True),
            ("v0.3.14.post1", False),
            ("v0.3.15-rc1", True),
            ("v0.3.15rc1", False),
            ("v0.3.15-foo", False),
            ("npu-v0.3.14", True),
            ("npu-v0.3.14.post1", True),
            ("npu-v0.3.14-rc1", False),
            ("npu-v0.3.14rc1", False),
        ):
            self.assertEqual(matches_tags(npu_tags, tag), expected, tag)

        for path in OTHER_RELEASE_WFS:
            wf = yaml.load(path.read_text(encoding="utf-8"), Loader=yaml.BaseLoader)
            self.assertFalse(
                matches_tags(wf["on"]["push"]["tags"], "npu-v0.3.14.post1"), path.name
            )

    def test_align_version_script(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wheel_dir = Path(tmp) / "mooncake-wheel"
            wheel_dir.mkdir()
            pyproject = wheel_dir / "pyproject.toml"
            pyproject.write_text('version = "0.3.14"\n', encoding="utf-8")

            res = subprocess.run(
                ["bash", "-c", self.align_script],
                cwd=tmp,
                env={**os.environ, "RELEASE_TAG": "npu-v0.3.14.post1"},
                capture_output=True,
                text=True,
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertEqual(
                pyproject.read_text(encoding="utf-8"), 'version = "0.3.14.post1"\n'
            )

            for bad_tag in ("npu-v0.3.15", "v0.3.14", "npu-v0.3.14-rc1"):
                bad = subprocess.run(
                    ["bash", "-c", self.align_script],
                    cwd=tmp,
                    env={**os.environ, "RELEASE_TAG": bad_tag},
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(bad.returncode, 0, bad_tag)
