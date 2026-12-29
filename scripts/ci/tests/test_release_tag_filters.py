from pathlib import Path
import os
import re
import subprocess
import tempfile
import unittest

import yaml


REPOSITORY = Path(__file__).resolve().parents[3]
WORKFLOWS = REPOSITORY / ".github" / "workflows"

# Core workflows: stable tags only; pre-release.yaml builds core pre-releases.
CORE_RELEASE_WORKFLOWS = (
    "release.yaml",
    "release-cuda13.yaml",
    "release-non-cuda.yaml",
)
# Hardware workflows also build hyphenated pre-release tags in place, and their
# publish jobs treat any tag without '-' as stable.
HARDWARE_RELEASE_WORKFLOWS = (
    "release-memfabric.yaml",
    "release-musa.yaml",
    "release-rocm.yaml",
    "release-xpu.yaml",
)
STABLE_RELEASE_WORKFLOWS = CORE_RELEASE_WORKFLOWS + HARDWARE_RELEASE_WORKFLOWS

STABLE_TAGS = ("v0.3.14", "v1.0.0", "v0.3.12.post1", "v0.3.10.post12")
PRERELEASE_TAGS = (
    "v0.3.14rc1",
    "v0.3.14-rc1",
    "v0.3.14.rc1",
    "v0.3.14alpha1",
    "v0.3.14-alpha.1",
    "v0.3.14beta2",
    "v0.3.14-pre1",
)
HYPHENATED_PRERELEASE_TAGS = tuple(t for t in PRERELEASE_TAGS if "-" in t)
NON_RELEASE_TAGS = PRERELEASE_TAGS + (
    "v0.3.14a1",
    "v0.3.14b1",
    "v0.3.14.dev1",
    "v0.3.14+local",
    "v0.3",
    "vnext",
)


def github_filter_to_regex(pattern):
    """Translate a GitHub Actions branch/tag filter pattern to a regex."""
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
    return re.compile("".join(regex))


def tag_patterns(name):
    with (WORKFLOWS / name).open() as workflow_file:
        workflow = yaml.safe_load(workflow_file)
    triggers = workflow.get("on", workflow.get(True))
    return triggers["push"]["tags"]


def matches(patterns, tag):
    matched = False
    for pattern in patterns:
        if pattern.startswith("!"):
            if github_filter_to_regex(pattern[1:]).fullmatch(tag):
                matched = False
        elif github_filter_to_regex(pattern).fullmatch(tag):
            matched = True
    return matched


# Stable workflows that build through a reusable workflow carry the version
# check there; the others run it in their own build job.
VERSION_CHECK_STEP = "Check tag matches wheel version"
VERSION_CHECK_SOURCES = {
    "release.yaml": ("_build-wheel.yaml", VERSION_CHECK_STEP),
    "release-cuda13.yaml": ("_build-wheel.yaml", VERSION_CHECK_STEP),
    "release-non-cuda.yaml": ("_build-wheel.yaml", VERSION_CHECK_STEP),
    "release-memfabric.yaml": ("release-memfabric.yaml", VERSION_CHECK_STEP),
    "release-musa.yaml": ("release-musa.yaml", VERSION_CHECK_STEP),
    "release-rocm.yaml": ("release-rocm.yaml", VERSION_CHECK_STEP),
    "release-xpu.yaml": (
        "release-xpu.yaml",
        "Validate release tag and wheel version",
    ),
}


def version_check_step(name, step_name):
    with (WORKFLOWS / name).open() as workflow_file:
        workflow = yaml.safe_load(workflow_file)
    steps = [
        step
        for job in workflow["jobs"].values()
        for step in job.get("steps", [])
        if step.get("name") == step_name
    ]
    if len(steps) != 1:
        raise AssertionError(f"{name}: expected one '{step_name}' step")
    return steps[0]


def run_version_check(script, tag, pyproject_version):
    with tempfile.TemporaryDirectory() as root:
        wheel_dir = Path(root) / "mooncake-wheel"
        wheel_dir.mkdir()
        (wheel_dir / "pyproject.toml").write_text(
            "[project]\n"
            'name = "mooncake-transfer-engine"\n'
            f'version = "{pyproject_version}"\n'
        )
        env = dict(os.environ, RELEASE_TAG=tag, GITHUB_EVENT_NAME="push")
        return subprocess.run(
            ["bash", "-c", script],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
        )


class ReleaseTagFilterTest(unittest.TestCase):
    def test_core_release_workflows_only_trigger_on_stable_tags(self):
        for name in CORE_RELEASE_WORKFLOWS:
            patterns = tag_patterns(name)
            for tag in STABLE_TAGS:
                with self.subTest(workflow=name, tag=tag):
                    self.assertTrue(matches(patterns, tag))
            for tag in NON_RELEASE_TAGS:
                with self.subTest(workflow=name, tag=tag):
                    self.assertFalse(matches(patterns, tag))

    def test_hardware_release_workflows_skip_hyphen_free_prerelease_tags(self):
        for name in HARDWARE_RELEASE_WORKFLOWS:
            patterns = tag_patterns(name)
            for tag in STABLE_TAGS + HYPHENATED_PRERELEASE_TAGS:
                with self.subTest(workflow=name, tag=tag):
                    self.assertTrue(matches(patterns, tag))
            for tag in NON_RELEASE_TAGS + ("v0.3.15-foo",):
                if tag in HYPHENATED_PRERELEASE_TAGS:
                    continue
                with self.subTest(workflow=name, tag=tag):
                    self.assertFalse(matches(patterns, tag))

    def test_npu_release_workflow_skips_non_release_tags(self):
        # release-npu.yaml ships vX.Y.Z and its own npu-vX.Y.Z[.postN] hotfix
        # tags; test_release_npu.py covers those and its version check.
        patterns = tag_patterns("release-npu.yaml")
        self.assertTrue(matches(patterns, "v0.3.14"))
        for tag in NON_RELEASE_TAGS + tuple("npu-" + t for t in NON_RELEASE_TAGS):
            if tag in HYPHENATED_PRERELEASE_TAGS:
                continue
            with self.subTest(tag=tag):
                self.assertFalse(matches(patterns, tag))

    def test_pre_release_workflow_triggers_on_prerelease_tags(self):
        patterns = tag_patterns("pre-release.yaml")
        for tag in PRERELEASE_TAGS:
            with self.subTest(tag=tag):
                self.assertTrue(matches(patterns, tag))
        for tag in STABLE_TAGS:
            with self.subTest(tag=tag):
                self.assertFalse(matches(patterns, tag))


class ReleaseVersionCheckTest(unittest.TestCase):
    def test_every_stable_workflow_has_a_version_check(self):
        self.assertEqual(set(STABLE_RELEASE_WORKFLOWS), set(VERSION_CHECK_SOURCES))

    def test_hardware_version_check_skips_prerelease_tags(self):
        # Pre-release builds stamp pyproject.toml from the tag later in the job.
        for name in (
            "release-memfabric.yaml",
            "release-musa.yaml",
            "release-rocm.yaml",
        ):
            with self.subTest(workflow=name):
                condition = version_check_step(name, VERSION_CHECK_STEP).get("if", "")
                self.assertIn("!contains(", condition)
                self.assertIn("'-')", condition)

    def test_matching_tag_passes(self):
        for name, step in sorted(set(VERSION_CHECK_SOURCES.values())):
            script = version_check_step(name, step)["run"]
            for tag, version in (
                ("v0.3.14", "0.3.14"),
                ("v0.3.13.post1", "0.3.13.post1"),
            ):
                with self.subTest(workflow=name, tag=tag):
                    result = run_version_check(script, tag, version)
                    self.assertEqual(
                        0, result.returncode, result.stdout + result.stderr
                    )

    def test_valid_stable_tag_with_stale_pyproject_fails(self):
        for name, step in sorted(set(VERSION_CHECK_SOURCES.values())):
            script = version_check_step(name, step)["run"]
            for tag, version in (("v0.3.14", "0.3.13"), ("v0.3.13.post1", "0.3.13")):
                with self.subTest(workflow=name, tag=tag):
                    result = run_version_check(script, tag, version)
                    self.assertNotEqual(0, result.returncode)
                    self.assertIn("does not match", result.stdout)


if __name__ == "__main__":
    unittest.main()
