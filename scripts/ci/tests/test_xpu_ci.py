"""CPU-only regressions for XPU packaging and hardware CI orchestration."""

import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from importlib import metadata
import xml.etree.ElementTree as ET
import zipfile

import yaml


ROOT = Path(__file__).resolve().parents[3]
CORE_SCRIPT = ROOT / "scripts/xpu/run_core.sh"


def load_script(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


WORKFLOW = yaml.safe_load((ROOT / ".github/workflows/ci_xpu.yml").read_text())
E2E_WORKFLOW = yaml.safe_load((ROOT / ".github/workflows/e2e-ci.yml").read_text())
E2E_REUSABLE = yaml.safe_load((ROOT / ".github/workflows/_e2e.yml").read_text())
INTEGRATION = yaml.safe_load(
    (ROOT / ".github/workflows/integration-test-xpu.yml").read_text()
)


def workflow_step(name):
    return next(
        step
        for step in WORKFLOW["jobs"]["build-wheel-xpu"]["steps"]
        if step.get("name") == name
    )["run"]


def hardware_step(name):
    return next(
        step
        for step in INTEGRATION["jobs"]["core"]["steps"]
        if step.get("name") == name
    )["run"]


ROCM = load_script("verify_rocm_wheel", "scripts/e2e/python/verify_rocm_wheel.py")
with patch.dict(sys.modules, {"verify_rocm_wheel": ROCM}):
    VERIFY = load_script("verify_xpu_ci", "scripts/e2e/python/verify_xpu_ci.py")


class HostReportTest(unittest.TestCase):
    def test_workflow_uses_xpu_report_validation(self):
        script = workflow_step("Run host-side unit tests")
        self.assertIn("python scripts/e2e/python/verify_xpu_ci.py reports", script)
        self.assertNotIn("--allow-skipped", script)
        for name in ("config", "ep", "crc32c"):
            self.assertIn(f"xpu-ci-output/reports/{name}.xml", script)

    def test_reports_command(self):
        completed = (
            '<testcase classname="Host" name="Pass" status="run" result="completed"/>'
        )
        for case, success in (
            (completed, True),
            ("", False),
            ('<testcase classname="Host" name="MissingStatus"/>', False),
            (completed.replace("/>", "><failure/></testcase>"), False),
            (completed.replace("/>", "><error/></testcase>"), False),
            (completed.replace("/>", "><skipped/></testcase>"), False),
            (completed.replace('result="completed"', 'result="skipped"'), False),
            (
                completed.replace(
                    'status="run" result="completed"',
                    'status="notrun" result="suppressed"',
                ),
                False,
            ),
        ):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as directory:
                valid = Path(directory) / "valid.xml"
                report = Path(directory) / "report.xml"
                valid.write_text(
                    f"<testsuites><testsuite>{completed}</testsuite></testsuites>"
                )
                report.write_text(
                    f"<testsuites><testsuite>{case}</testsuite></testsuites>"
                )
                result = subprocess.run(
                    [
                        sys.executable,
                        str(Path(VERIFY.__file__)),
                        "reports",
                        str(valid),
                        str(report),
                    ],
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(result.returncode == 0, success, result.stderr)

    def test_reports_command_requires_reports(self):
        with patch.object(sys, "argv", [VERIFY.__file__, "reports"]):
            with self.assertRaisesRegex(RuntimeError, "at least one test report"):
                VERIFY.cli()


class BuildDirectoryTest(unittest.TestCase):
    def test_cleanup_defaults_and_explicit_override(self):
        wheel_step = next(
            step
            for step in WORKFLOW["jobs"]["build-wheel-xpu"]["steps"]
            if step.get("name") == "Build Python wheel"
        )
        self.assertEqual(wheel_step["env"]["FREE_BUILD_DIR"], "0")
        for ci, free_build_dir, preserved in (
            ("true", None, False),
            ("true", "1", False),
            ("true", wheel_step["env"]["FREE_BUILD_DIR"], True),
            ("false", None, True),
            ("false", "1", False),
            ("false", "0", True),
        ):
            with self.subTest(ci=ci, free_build_dir=free_build_dir):
                with tempfile.TemporaryDirectory() as directory:
                    build = Path(directory) / "build-xpu-ci"
                    build.mkdir()
                    library = build / "libtent_metrics.so"
                    library.write_bytes(b"shared dependency")
                    binary = build / "tent_xpu_platform_test"
                    binary.write_bytes(b"native test")
                    environment = {**os.environ, "CI": ci, "BUILD_DIR": str(build)}
                    environment.pop("FREE_BUILD_DIR", None)
                    if free_build_dir is not None:
                        environment["FREE_BUILD_DIR"] = free_build_dir
                    environment["DEVICE_STAGING_DIR"] = str(build / "ep_pg_staging")
                    environment["CUDA_EP_JIT_DIR"] = str(build / "mooncake_ep_jit")
                    result = subprocess.run(
                        [
                            "bash",
                            "-ec",
                            'source "$1"; cleanup_build_directory',
                            "bash",
                            str(ROOT / "scripts/build_wheel.sh"),
                        ],
                        cwd=directory,
                        env=environment,
                        capture_output=True,
                        text=True,
                        timeout=10,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(build.exists(), preserved)
                    if preserved:
                        self.assertEqual(library.read_bytes(), b"shared dependency")
                        self.assertEqual(binary.read_bytes(), b"native test")

    def test_cleanup_preserves_device_libraries_and_jit_headers(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            build = root / "build"
            staging = build / "ep_pg_staging"
            staging.mkdir(parents=True)
            (staging / "libmooncake_ep_device.so").write_bytes(b"device library")
            jit = build / "mooncake_ep_jit"
            jit.mkdir()
            (jit / "kernel.cuh").write_text("kernel header")
            paths = root / "staging-paths"
            result = subprocess.run(
                [
                    "bash",
                    "-ec",
                    'source "$1"; DEVICE_LIBRARY_BASENAMES=(libmooncake_ep_device.so); '
                    "cleanup_build_directory; "
                    'printf "%s\\n" "$DEVICE_STAGING_TEMP" "$CUDA_EP_JIT_DIR" > "$2"',
                    "bash",
                    str(ROOT / "scripts/build_wheel.sh"),
                    str(paths),
                ],
                cwd=root,
                env={
                    **os.environ,
                    "CI": "true",
                    "FREE_BUILD_DIR": "1",
                    "BUILD_DIR": str(build),
                    "DEVICE_STAGING_DIR": str(staging),
                    "WITH_EP_BUILD": "1",
                    "USE_XPU_BUILD": "0",
                    "CUDA_EP_JIT_DIR": str(jit),
                    "TMPDIR": str(root),
                },
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse(build.exists())
            staged, staged_jit = map(Path, paths.read_text().splitlines())
            self.assertEqual(
                (staged / "libmooncake_ep_device.so").read_bytes(), b"device library"
            )
            self.assertEqual((staged_jit / "kernel.cuh").read_text(), "kernel header")


class WheelVariantTest(unittest.TestCase):
    def test_xpu_metadata_and_mutual_exclusion(self):
        script = (ROOT / "scripts/build_wheel.sh").read_text()
        block = script[
            script.index('BUILD_VARIANTS="') : script.index(
                'echo "Cleaning up previous build artifacts'
            )
        ]
        with tempfile.TemporaryDirectory() as directory:
            project = Path(directory) / "pyproject.toml"
            original = (ROOT / "mooncake-wheel/pyproject.toml").read_text()
            project.write_text(original)
            environment = {
                key: value
                for key, value in os.environ.items()
                if not key.endswith("_BUILD")
            }
            environment["XPU_BUILD"] = "1"
            result = subprocess.run(
                ["bash", "-ec", block],
                cwd=directory,
                env=environment,
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            modified = project.read_text()
            self.assertIn('name = "mooncake-transfer-engine-xpu"', modified)
            self.assertNotIn("NVIDIA CUDA", modified)
            self.assertIn('"intel", "xpu", "sycl"', modified)
            self.assertEqual(
                (Path(directory) / "pyproject.toml.backup").read_text(), original
            )
            project.write_text(original)
            environment["HIP_BUILD"] = "1"
            result = subprocess.run(
                ["bash", "-ec", block],
                cwd=directory,
                env=environment,
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("only one", result.stdout)
            self.assertEqual(project.read_text(), original)


class WorkflowTest(unittest.TestCase):
    def test_sccache_is_read_only_outside_trusted_builds_without_local_actions(self):
        job = WORKFLOW["jobs"]["build-wheel-xpu"]
        self.assertEqual(job["env"]["SCCACHE_GHA_ENABLED"], "true")
        self.assertEqual(
            job["env"]["SCCACHE_GHA_RW_MODE"],
            "${{ (github.event_name == 'push' || github.event_name == 'schedule') && 'READ_WRITE' || 'READ_ONLY' }}",
        )
        self.assertIn(
            "-DENABLE_SCCACHE=ON",
            workflow_step("Configure and build project"),
        )
        cache_step = next(
            step for step in job["steps"] if step.get("name") == "Run sccache-cache"
        )
        self.assertTrue(
            cache_step["uses"].startswith("mozilla-actions/sccache-action@")
        )
        configure_step = next(
            step for step in job["steps"] if step.get("name") == "Configure sccache"
        )
        self.assertIn("ACTIONS_RESULTS_URL", configure_step["with"]["script"])
        self.assertIn("ACTIONS_RUNTIME_TOKEN", configure_step["with"]["script"])
        self.assertEqual(
            [
                step["uses"]
                for step in job["steps"]
                if step.get("uses", "").startswith("./")
            ],
            [],
        )

    def test_xpu_selection_and_strict_gate_are_wired(self):
        workflow = yaml.safe_load(
            (ROOT / ".github/workflows/_ci-heavy.yml").read_text()
        )
        jobs = workflow["jobs"]
        self.assertEqual(jobs["build-wheel-xpu"]["if"], jobs["build-wheel"]["if"])
        self.assertIn("inputs.src", jobs["build-wheel-xpu"]["if"])
        gate = jobs["ci-gate"]
        self.assertIn("build-wheel-xpu", gate["needs"])
        step = next(s for s in gate["steps"] if s["name"] == "Check source jobs")
        self.assertIn("needs.build-wheel-xpu.result", step["env"]["RESULTS"])
        self.assertIn("inputs.src", step["env"]["EXPECTED"])
        for selected, result, passes in (
            (True, "success", True),
            (False, "skipped", True),
            (True, "skipped", False),
            (True, "failure", False),
            (True, "cancelled", False),
            (False, "failure", False),
        ):
            status = subprocess.run(
                ["bash", "-ec", step["run"]],
                env={
                    **os.environ,
                    "EXPECTED": "success" if selected else "skipped",
                    "RESULTS": f"success {result} success"
                    if selected
                    else f"skipped {result} skipped",
                },
                capture_output=True,
                timeout=5,
            ).returncode
            self.assertEqual(status == 0, passes, (selected, result))
        nightly = yaml.safe_load((ROOT / ".github/workflows/nightly.yml").read_text())[
            "jobs"
        ]
        self.assertIn("build-wheel-xpu", nightly["nightly-gate"]["needs"])
        self.assertNotIn("build-wheel-xpu", nightly["publish-testpypi"]["needs"])

    def test_uses_container_and_shared_wheel_builder(self):
        job = WORKFLOW["jobs"]["build-wheel-xpu"]
        self.assertIn("@sha256:", job["container"])
        commands = "\n".join(step.get("run", "") for step in job["steps"])
        self.assertNotIn("docker ", commands)
        self.assertIn("bash scripts/build_wheel.sh", commands)
        self.assertLess(
            [step.get("name") for step in job["steps"]].index(
                "Install git (pre-checkout)"
            ),
            [step.get("name") for step in job["steps"]].index("Check out source"),
        )

    def test_hosted_wheelhouse_is_hashed_inside_the_native_bundle(self):
        script = workflow_step("Package Python dependencies for hardware")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            payload = root / "xpu-ci-output"
            payload.mkdir()
            wheel = payload / "fixture.whl"
            wheel.write_bytes(b"wheel")
            python = root / "python"
            python.write_text("""#!/bin/bash
set -eu
[ "$*" = "-m pip download --only-binary=:all: --dest xpu-ci-output/python-deps xpu-ci-output/fixture.whl" ]
cp xpu-ci-output/fixture.whl xpu-ci-output/python-deps/
echo dependency > xpu-ci-output/python-deps/dependency.whl
""")
            python.chmod(0o755)
            result = subprocess.run(
                ["bash", "-ec", script],
                cwd=root,
                env={**os.environ, "PATH": f"{root}:{os.environ['PATH']}"},
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(
                [path.name for path in (payload / "python-deps").iterdir()],
                ["dependency.whl"],
            )
        self.assertIn(
            'cp -R xpu-ci-output/python-deps "$out/"',
            workflow_step("Package native tests"),
        )

    def test_unified_trigger_and_matching_artifact_handoff(self):
        entry_event = E2E_WORKFLOW.get("on", E2E_WORKFLOW.get(True))
        self.assertEqual(set(entry_event), {"schedule", "workflow_dispatch"})
        self.assertFalse(E2E_WORKFLOW["concurrency"]["cancel-in-progress"])
        self.assertEqual(E2E_WORKFLOW["jobs"]["e2e"]["needs"], "prepare")
        self.assertNotIn("permissions", E2E_WORKFLOW["jobs"]["e2e-gate"])
        self.assertIn("always()", E2E_WORKFLOW["jobs"]["e2e-gate"]["if"])

        jobs = E2E_REUSABLE["jobs"]
        self.assertNotIn("xpu-authorize", jobs)
        self.assertIn("inputs.xpu", jobs["build-wheel-xpu"]["if"])
        self.assertFalse((ROOT / ".github/workflows/xpu-core.yml").exists())
        self.assertNotIn("needs", jobs["build-wheel-xpu"])
        self.assertEqual(
            jobs["build-wheel-xpu"]["with"]["checkout_ref"],
            "${{ inputs.checkout_sha }}",
        )
        self.assertEqual(
            jobs["xpu-integration-test"]["needs"],
            "build-wheel-xpu",
        )
        self.assertEqual(
            jobs["xpu-integration-test"]["with"]["checkout_sha"],
            "${{ inputs.checkout_sha }}",
        )
        self.assertEqual(
            jobs["xpu-integration-test"]["with"]["run_model_tests"],
            "${{ inputs.xpu_model }}",
        )
        for name in (
            "artifact_id",
            "artifact_digest",
            "artifact_attempt",
            "source_sha",
        ):
            self.assertEqual(
                jobs["xpu-integration-test"]["with"][name],
                "${{ needs.build-wheel-xpu.outputs." + name + " }}",
            )
        build_event = WORKFLOW.get("on", WORKFLOW.get(True))
        self.assertEqual(
            build_event["workflow_call"]["outputs"]["artifact_attempt"]["value"],
            "${{ jobs.build-wheel-xpu.outputs.artifact_attempt }}",
        )
        self.assertEqual(
            WORKFLOW["jobs"]["build-wheel-xpu"]["outputs"]["artifact_attempt"],
            "${{ steps.source.outputs.attempt }}",
        )
        self.assertIn(
            'echo "attempt=$GITHUB_RUN_ATTEMPT" >> "$GITHUB_OUTPUT"',
            workflow_step("Record selected source"),
        )
        hardware_event = INTEGRATION.get("on", INTEGRATION.get(True))
        self.assertEqual(
            hardware_event["workflow_call"]["inputs"]["artifact_attempt"],
            {"type": "string", "required": True},
        )
        download = next(
            step
            for step in INTEGRATION["jobs"]["core"]["steps"]
            if step.get("name") == "Download exact build artifact"
        )
        self.assertEqual(
            download["env"]["XPU_BUILD_ATTEMPT"], "${{ inputs.artifact_attempt }}"
        )
        self.assertEqual(
            set(jobs["e2e-gate"]["needs"]),
            {
                "ascend-test",
                "hygon-test",
                "build-wheel-cu13",
                "build-wheel-rocm",
                "integration-test",
                "rocm-integration-test",
                "integration-test-tent",
                "build-wheel-xpu",
                "xpu-integration-test",
            },
        )
        self.assertIn("always()", jobs["e2e-gate"]["if"])
        self.assertNotIn("permissions", jobs["e2e-gate"])
        self.assertNotIn("continue-on-error", jobs["e2e-gate"]["steps"][0])
        self.assertNotIn("cleanup-label", jobs)
        integration = yaml.safe_load(
            (ROOT / ".github/workflows/integration-test-xpu.yml").read_text()
        )
        job = integration["jobs"]["core"]
        self.assertEqual(job["runs-on"], "xpu")
        build = yaml.safe_load((ROOT / ".github/workflows/ci_xpu.yml").read_text())
        self.assertEqual(
            job["env"]["XPU_IMAGE"], build["jobs"]["build-wheel-xpu"]["container"]
        )
        self.assertIn("github.workflow_sha", job["steps"][0]["with"]["ref"])
        self.assertTrue(
            all(
                not step.get("with", {}).get("persist-credentials", False)
                for step in job["steps"]
            )
        )

    def test_shared_gate_still_checks_other_platforms(self):
        steps = E2E_REUSABLE["jobs"]["e2e-gate"]["steps"]
        self.assertEqual(len(steps), 1)
        step = next(step for step in steps if step["name"] == "Check E2E results")
        script = step["run"]
        base_env = {
            **os.environ,
            "CHECKOUT_SHA": "a" * 40,
            "PR_NUMBER": "",
            "RUN_CUDA_CLASSIC": "false",
            "RUN_CUDA_TENT": "false",
            "RUN_STORE_RS": "false",
            "RUN_STORE_P2P": "false",
            "RUN_ROCM": "true",
            "RUN_ASCEND": "false",
            "RUN_XPU": "true",
            "RUN_XPU_MODEL": "false",
            "RUN_HYGON": "false",
        }
        for status in ("success", "failure", "cancelled", "skipped"):
            with self.subTest(status=status):
                result = subprocess.run(
                    ["bash", "-ec", script],
                    env={
                        **base_env,
                        "NEEDS_JSON": json.dumps(
                            {
                                "rocm-integration-test": {"result": status},
                                "xpu-integration-test": {"result": "success"},
                            }
                        ),
                    },
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertEqual(
                    result.returncode == 0,
                    status == "success",
                    result.stdout + result.stderr,
                )


class CommandLineTest(unittest.TestCase):
    def test_run_library_path_excludes_empty_components(self):
        for previous in (None, "", "/existing/lib", "/first::/second:"):
            with (
                self.subTest(previous=previous),
                tempfile.TemporaryDirectory() as directory,
                patch.dict(os.environ),
                patch.object(VERIFY, "verify_hashes"),
                patch.object(VERIFY, "extract_native") as extract,
                patch.object(VERIFY, "command"),
            ):
                root = Path(directory)
                (root / "test.whl").touch()
                extract.return_value = root / "native"
                if previous is None:
                    os.environ.pop("LD_LIBRARY_PATH", None)
                else:
                    os.environ["LD_LIBRARY_PATH"] = previous
                VERIFY.run(root, root / "source", root / "output")
                expected = [str(root / "native/lib"), str(Path(sys.prefix) / "lib")]
                expected.extend(path for path in (previous or "").split(":") if path)
                self.assertEqual(os.environ["LD_LIBRARY_PATH"].split(":"), expected)

    def test_no_arguments_preserve_host_only_wheel_checks(self):
        with (
            patch.object(sys, "argv", ["verify_xpu_ci.py"]),
            patch.object(VERIFY, "main") as verify,
        ):
            VERIFY.cli()
            verify.assert_called_once_with()

    def test_hardware_subcommands_and_unknown_command(self):
        for arguments, callback, expected in (
            (
                ["unpack", "dir", "sha", "42", "digest"],
                "unpack",
                [Path("dir"), "sha", "42", "digest"],
            ),
            (
                ["run", "bundle", "source", "output"],
                "run",
                [Path("bundle"), Path("source"), Path("output")],
            ),
            (
                ["suite", "native", "source", "output"],
                "suite",
                [Path("native"), Path("source"), Path("output")],
            ),
            (
                ["store", "source", "report"],
                "store_test",
                [Path("source"), Path("report")],
            ),
            (["seccomp", "profile"], "prepare_seccomp", [Path("profile")]),
        ):
            with (
                self.subTest(arguments=arguments),
                patch.object(sys, "argv", ["verify_xpu_ci.py", *arguments]),
                patch.object(VERIFY, callback) as command,
            ):
                VERIFY.cli()
                command.assert_called_once_with(*expected)
        with patch.object(sys, "argv", ["verify_xpu_ci.py", "unknown"]):
            with self.assertRaisesRegex(RuntimeError, "Unknown XPU verification"):
                VERIFY.cli()


class InstalledWheelTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.package = self.root / "mooncake"
        self.package.mkdir()
        self.modules = {
            "mooncake": SimpleNamespace(__file__=str(self.package / "__init__.py"))
        }
        self.records = []
        for filename in (
            "engine.so",
            "_store.so",
            "_ep.so",
            "_fast_copy.so",
            "mooncake_master",
        ):
            path = self.package / filename
            path.write_bytes(filename.encode())
            record = metadata.PackagePath(f"mooncake/{filename}")
            record.hash = metadata.FileHash(
                f"sha256={ROCM.record_digest(path, 'sha256')}"
            )
            self.records.append(record)
            if filename.endswith(".so"):
                self.modules[f"mooncake.{filename[:-3]}"] = SimpleNamespace(
                    __file__=str(path)
                )
        (self.package / "pg.py").write_text("")
        (self.package / "_pg_jit").mkdir()
        for name in VERIFY.PG_JIT_SOURCES:
            (self.package / "_pg_jit" / name).write_text(name)
        for name in ("libmooncake_pg.so", "libmooncake_pg_device.so"):
            (self.package / name).write_bytes(name.encode())
        self.records.append(
            metadata.PackagePath(
                "mooncake_transfer_engine_xpu.libs/libglog-1a2b3c4d.so.2"
            )
        )
        self.modules["mooncake.engine"].SUPPORT_XPU = True
        self.modules["mooncake.engine"].SUPPORT_TENT = True
        self.modules["mooncake.engine"].SUPPORT_CUDA = False
        self.modules["mooncake.ep"] = SimpleNamespace(DEVICE_TYPE="xpu")
        store_class = object()
        self.modules["mooncake._store"].MooncakeDistributedStore = store_class
        self.modules["mooncake.store"] = SimpleNamespace(
            _BACKEND="centralized", MooncakeDistributedStore=store_class
        )
        distribution = SimpleNamespace(
            files=self.records,
            version="0.0.0.dev0",
            locate_file=lambda record: self.root / str(record),
        )
        for patcher in (
            patch.object(VERIFY.metadata, "distribution", return_value=distribution),
            patch.object(
                VERIFY.importlib, "import_module", side_effect=self.modules.__getitem__
            ),
            patch.object(VERIFY.subprocess, "run"),
            patch.object(VERIFY.subprocess, "Popen"),
            patch.object(VERIFY.socket, "create_connection"),
            patch.dict(os.environ),
        ):
            patcher.start()
            self.addCleanup(patcher.stop)
        self.popen = VERIFY.subprocess.Popen.return_value.__enter__.return_value
        self.popen.poll.return_value = None
        self.set_pg_device_needs("libsycl.so.9", "libc.so.6")

    @staticmethod
    def set_pg_device_needs(*libraries):
        VERIFY.subprocess.run.return_value.stdout = "".join(
            f" 0x0000000000000001 (NEEDED)  Shared library: [{library}]\n"
            for library in libraries
        )

    def test_accepts_exact_wheel_and_stops_master(self):
        VERIFY.main()
        self.popen.terminate.assert_called_once()
        VERIFY.subprocess.run.assert_any_call(
            ["readelf", "--dynamic", str(self.package / "libmooncake_pg_device.so")],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )

    def test_rejects_missing_pg_payload(self):
        for name in ("_pg_jit/pg_py.cpp", "libmooncake_pg_device.so"):
            with self.subTest(name=name):
                moved = self.root / "moved"
                (self.package / name).rename(moved)
                with self.assertRaisesRegex(RuntimeError, "Wheel lacks"):
                    VERIFY.main()
                moved.rename(self.package / name)

    def test_accepts_wheel_built_without_pg(self):
        # build_wheel.sh ships none of these when WITH_PG is off.
        shutil.rmtree(self.package / "_pg_jit")
        for name in ("pg.py", "libmooncake_pg.so", "libmooncake_pg_device.so"):
            (self.package / name).unlink()
        VERIFY.main()
        self.popen.terminate.assert_called_once()
        VERIFY.subprocess.run.assert_called_once_with(
            [str(self.package / "mooncake_master"), "--version"],
            check=True,
            timeout=15,
        )

    def test_rejects_pg_device_library_needing_a_bundled_library(self):
        self.set_pg_device_needs("libglog.so.2", "libsycl.so.9")
        with self.assertRaisesRegex(RuntimeError, "needs libglog.so.2,"):
            VERIFY.main()

    def test_rejects_modified_extension(self):
        (self.package / "engine.so").write_bytes(b"different build")
        with self.assertRaisesRegex(RuntimeError, "RECORD mismatch"):
            VERIFY.main()

    def test_rejects_shadowed_import(self):
        self.modules["mooncake.engine"].__file__ = "/tmp/another-engine.so"
        with self.assertRaisesRegex(RuntimeError, "outside wheel"):
            VERIFY.main()

    def test_rejects_missing_xpu_or_tent_capability(self):
        for capability in ("SUPPORT_XPU", "SUPPORT_TENT"):
            with self.subTest(capability=capability):
                setattr(self.modules["mooncake.engine"], capability, False)
                with self.assertRaisesRegex(RuntimeError, "native XPU/TENT"):
                    VERIFY.main()
                setattr(self.modules["mooncake.engine"], capability, True)

    def test_rejects_non_xpu_ep(self):
        self.modules["mooncake.ep"].DEVICE_TYPE = "cuda"
        with self.assertRaisesRegex(RuntimeError, "native XPU EP"):
            VERIFY.main()

    def test_rejects_failed_master(self):
        self.popen.poll.return_value = 1
        with self.assertRaisesRegex(RuntimeError, "master exited"):
            VERIFY.main()
        self.popen.terminate.assert_called_once()

    def test_rejects_master_readiness_timeout_and_cleans_up(self):
        with (
            patch.object(VERIFY.socket, "create_connection", side_effect=OSError),
            patch.object(VERIFY.time, "sleep"),
        ):
            with self.assertRaisesRegex(RuntimeError, "did not start"):
                VERIFY.main()
        self.popen.terminate.assert_called_once()


class NativeBundleTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.build = self.root / "build-xpu-ci"
        self.out = self.root / "xpu-ci-output" / "native-tests"
        self.out.parent.mkdir()
        (self.out.parent / "provenance.txt").write_text("source_sha=test\n")
        (self.out.parent / "fixture.whl").write_bytes(b"wheel artifact")
        (self.out.parent / "python-deps").mkdir()
        (self.out.parent / "python-deps" / "fixture-dep.whl").write_bytes(b"dependency")
        self.build.mkdir()
        (self.build / "CMakeCache.txt").write_text("USE_XPU:BOOL=ON\n")
        self.library = self.root / "libfixture.so"
        self.library.write_bytes(b"shared dependency")
        self.tools = self.root / "tools"
        self.tools.mkdir()
        self.ldd = self.tools / "ldd"
        self.ldd.write_text(
            f"#!/bin/sh\necho 'libfixture.so => {self.library} (0x1234)'\n"
        )
        self.ldd.chmod(0o755)
        for name in (
            "tent_xpu_platform_test",
            "tent_xpu_transport_test",
            "tent_xpu_engine_test",
            "tent_xpu_ipc_process_test",
            "pybind_client_test",
        ):
            directory = (
                "mooncake-store/tests"
                if name == "pybind_client_test"
                else "mooncake-transfer-engine/tent/tests"
            )
            binary = self.build / directory / name
            binary.parent.mkdir(parents=True, exist_ok=True)
            binary.write_text(
                "#!/bin/sh\nprintf 'RealClientTest.\\n  XpuDeviceBufferPutGetRoundTrips\\n'\n"
            )
            binary.chmod(0o755)

    def package(self):
        code = workflow_step("Package native tests").replace(
            "source /opt/intel/oneapi/setvars.sh >/dev/null", ":"
        )
        return subprocess.run(
            ["bash", "-ec", code],
            cwd=self.root,
            env={
                **os.environ,
                "PATH": f"{self.tools}:{os.environ['PATH']}",
                "GITHUB_WORKSPACE": str(self.root),
                "BUILD_DIR": self.build.name,
            },
            capture_output=True,
            text=True,
            timeout=10,
        )

    def test_packages_dependencies_inventories_and_hashes(self):
        result = self.package()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(len(list(self.out.glob("*.list"))), 5)
        self.assertEqual(
            (self.out / "lib/libfixture.so").read_bytes(), self.library.read_bytes()
        )
        self.assertIn("provenance.txt", (self.out / "SHA256SUMS").read_text())
        result = subprocess.run(
            ["sha256sum", "--check", "SHA256SUMS"],
            cwd=self.out,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_rejects_unresolved_dependency(self):
        self.ldd.write_text("#!/bin/sh\necho 'libfixture.so => not found'\n")
        result = self.package()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("not found", result.stderr)

    def test_rejects_missing_required_executable(self):
        (self.build / "mooncake-store/tests/pybind_client_test").unlink()
        self.assertNotEqual(self.package().returncode, 0)

    def test_rejects_zero_test_inventory(self):
        binary = (
            self.build / "mooncake-transfer-engine/tent/tests/tent_xpu_platform_test"
        )
        binary.write_text("#!/bin/sh\necho 'Running main from gtest_main.cc'\n")
        result = self.package()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Empty GoogleTest inventory", result.stderr)


def write_sums(root, excluded=()):
    (root / "SHA256SUMS").write_text(
        "".join(
            f"{VERIFY.digest(path)}  ./{path.relative_to(root)}\n"
            for path in sorted(root.rglob("*"))
            if path.is_file() and path.name not in (*excluded, "SHA256SUMS")
        )
    )


class ArtifactTest(unittest.TestCase):
    def test_exact_artifact_identity_digest_sha_and_complete_manifest(self):
        sha = "a" * 40
        image = "intel/pytorch@sha256:" + "b" * 64
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            provenance = f"source_sha={sha}\nimage={image}\nci_run=123/2\n"
            wheel = "mooncake_transfer_engine_xpu-0.0.0-cp312-cp312-linux_x86_64.whl"
            payload = {wheel: b"wheel", "native-tests.tar.gz": b"native"}
            sums = "".join(
                f"{hashlib.sha256(data).hexdigest()}  ./{name}\n"
                for name, data in payload.items()
            )
            payload.update(
                {"provenance.txt": provenance.encode(), "SHA256SUMS": sums.encode()}
            )
            with zipfile.ZipFile(root / "artifact.zip", "w") as archive:
                for name, data in payload.items():
                    archive.writestr(name, data)
            checksum = VERIFY.digest(root / "artifact.zip")
            original = {
                "id": 42,
                "name": f"mooncake-xpu-ci-py312-{sha}-123-2",
                "expired": False,
                "workflow_run": {"id": 123},
                "digest": f"sha256:{checksum}",
            }
            environment = {
                "GITHUB_RUN_ID": "123",
                "GITHUB_RUN_ATTEMPT": "3",
                "XPU_BUILD_ATTEMPT": "2",
                "XPU_IMAGE": image,
            }
            for change in (
                {"id": 43},
                {"name": "latest"},
                {"expired": True},
                {"workflow_run": {"id": 122}},
                {"digest": "sha256:" + "0" * 64},
            ):
                with self.subTest(change=change), patch.dict(os.environ, environment):
                    (root / "artifact.json").write_text(
                        json.dumps({**original, **change})
                    )
                    with self.assertRaises(RuntimeError):
                        VERIFY.unpack(root, sha, "42", checksum)
            (root / "artifact.json").write_text(json.dumps(original))
            with patch.dict(os.environ, environment):
                for attempt in ("", "0", "-1", "2/3", "3"):
                    with self.subTest(attempt=attempt), patch.dict(
                        os.environ, {"XPU_BUILD_ATTEMPT": attempt}
                    ):
                        with self.assertRaises(RuntimeError):
                            VERIFY.unpack(root, sha, "42", checksum)
                with self.assertRaises(RuntimeError):
                    VERIFY.unpack(root, sha, "42", "0" * 64)
                VERIFY.unpack(root, sha, "42", checksum)
            bundle = root / "bundle"
            with self.assertRaises(RuntimeError):
                VERIFY.verify_provenance(bundle, "c" * 40, image, "123/2")
            with self.assertRaises(RuntimeError):
                VERIFY.verify_provenance(bundle, sha, image + "changed", "123/2")
            with self.assertRaises(RuntimeError):
                VERIFY.verify_provenance(bundle, sha, image, "123/3")
            (bundle / wheel).write_bytes(b"corrupted")
            with self.assertRaises(RuntimeError):
                VERIFY.verify_hashes(bundle, {"provenance.txt"})

    def test_zip_rejects_traversal_and_duplicate_entries(self):
        for names in (
            ["../escape", "a", "b", "c"],
            ["/escape", "a", "b", "c"],
            ["nested/file", "a", "b", "c"],
        ):
            with self.subTest(names=names), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                with zipfile.ZipFile(root / "artifact.zip", "w") as archive:
                    for name in names:
                        archive.writestr(name, b"data")
                checksum = VERIFY.digest(root / "artifact.zip")
                (root / "artifact.json").write_text(
                    json.dumps(
                        {
                            "id": 1,
                            "name": f"mooncake-xpu-ci-py312-{'a' * 40}-1-1",
                            "expired": False,
                            "workflow_run": {"id": 1},
                            "digest": f"sha256:{checksum}",
                        }
                    )
                )
                with patch.dict(
                    os.environ,
                    {
                        "GITHUB_RUN_ID": "1",
                        "GITHUB_RUN_ATTEMPT": "1",
                        "XPU_BUILD_ATTEMPT": "1",
                    },
                ):
                    with self.assertRaises(RuntimeError):
                        VERIFY.unpack(root, "a" * 40, "1", checksum)

    def test_hash_inventory_rejects_unhashed_missing_duplicate_and_unsafe_files(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "a").write_bytes(b"a")
            write_sums(root)
            valid = (root / "SHA256SUMS").read_text()
            VERIFY.verify_hashes(root)
            for content in (
                "",
                valid * 2,
                valid.replace("./a", "../a"),
                valid + "invalid\n",
            ):
                with self.subTest(content=content):
                    (root / "SHA256SUMS").write_text(content)
                    with self.assertRaises(RuntimeError):
                        VERIFY.verify_hashes(root)
            (root / "SHA256SUMS").write_text(valid)
            (root / "unhashed").write_text("extra")
            with self.assertRaises(RuntimeError):
                VERIFY.verify_hashes(root)

    def test_native_tar_roundtrip_and_rejection_of_links_and_traversal(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            native = root / "native-tests"
            native.mkdir()
            (native / "provenance.txt").write_text("source provenance")
            (native / "test").write_bytes(b"executable")
            (native / "test").chmod(0o755)
            write_sums(native)
            (root / "provenance.txt").write_bytes(
                (native / "provenance.txt").read_bytes()
            )
            with tarfile.open(root / "native-tests.tar.gz", "w:gz") as archive:
                archive.add(native, arcname="native-tests")
            output = root / "valid"
            output.mkdir()
            extracted = VERIFY.extract_native(root, output)
            self.assertEqual((extracted / "test").stat().st_mode & 0o777, 0o755)
            for index, (name, kind) in enumerate(
                (
                    ("../escape", tarfile.REGTYPE),
                    ("native-tests/link", tarfile.SYMTYPE),
                    ("native-tests/link", tarfile.LNKTYPE),
                    ("native-tests/device", tarfile.CHRTYPE),
                )
            ):
                with self.subTest(name=name, kind=kind):
                    entry = tarfile.TarInfo(name)
                    entry.type = kind
                    with tarfile.open(root / "native-tests.tar.gz", "w:gz") as archive:
                        archive.addfile(entry, io.BytesIO())
                    output = root / str(index)
                    output.mkdir()
                    with self.assertRaises(RuntimeError):
                        VERIFY.extract_native(root, output)


class ReportTest(unittest.TestCase):
    def test_suite_requires_store_report_and_ep_completion_before_success(self):
        import importlib.metadata

        def write_report(path, identities):
            root = ET.Element("testsuites")
            suite = ET.SubElement(root, "testsuite")
            for identity in identities:
                classname, name = identity.split(".", 1)
                ET.SubElement(
                    suite,
                    "testcase",
                    classname=classname,
                    name=name,
                    status="run",
                    result="completed",
                )
            ET.ElementTree(root).write(path)

        def inventory_text(identities):
            return "".join(
                f"{identity.split('.', 1)[0]}.\n  {identity.split('.', 1)[1]}\n"
                for identity in sorted(identities)
            )

        fixture_inventories = {
            "tent_xpu_platform_test": {
                "XpuPlatformTest.DeviceAllocCopyFreeRoundTrip",
                "XpuPlatformTest.NewlyAddedPlatformCase",
            },
            "tent_xpu_transport_test": {"XpuTransportTest.CopiesDeviceToDevice"},
            "tent_xpu_engine_test": {
                "NetworkAndDispatchModes/XpuEngineTest.DefaultRegistrationSelectsLocalXpuCopy/0",
                "NetworkAndDispatchModes/XpuEngineTest.NewlyAddedEngineCase/0",
                "NetworkAndDispatchModes/XpuEngineTest.RetryKeepsHostTransportBehindStaging/0",
                "SelectionModes/XpuDirectRdmaTest.DeviceToDeviceReadAndWrite/0",
            },
            "tent_xpu_ipc_process_test": {
                "SelectionModes/XpuIpcProcessTest.DeviceToPeerDeviceReadAndWrite/0"
            },
            "pybind_client_test": {
                "RealClientTest.HostOnlyPutGet",
                "RealClientTest.XpuDeviceBufferPutGetRoundTrips",
            },
        }
        expected_selected = {
            name: VERIFY.select_suite_cases(name, cases)[0]
            for name, cases in fixture_inventories.items()
        }

        for store_report, runtime_drift, valid in (
            (True, False, True),
            (False, False, False),
            (True, True, False),
        ):
            with self.subTest(
                store_report=store_report,
                runtime_drift=runtime_drift,
                valid=valid,
            ):
                with tempfile.TemporaryDirectory() as temporary:
                    root = Path(temporary)
                    for name, inventory in fixture_inventories.items():
                        (root / f"{name}.list").write_text(inventory_text(inventory))

                    def run_command(args, log, timeout=600):
                        if log.name == "wheel.log":
                            self.assertEqual(args, [sys.executable, VERIFY.__file__])
                            self.assertTrue(Path(args[1]).is_file())
                        if "--gtest_list_tests" in args:
                            suite_name = Path(args[0]).name
                            listed = set(fixture_inventories[suite_name])
                            if runtime_drift and suite_name == "tent_xpu_engine_test":
                                listed.add("XpuEngineTest.UnexpectedRuntimeCase")
                            return inventory_text(listed)
                        for argument in args:
                            if argument.startswith("--gtest_output=xml:"):
                                write_report(
                                    Path(argument.split("xml:", 1)[1]),
                                    expected_selected[Path(args[0]).name],
                                )
                        if len(args) > 2 and args[2] == "store" and store_report:
                            write_report(
                                Path(args[4]), {"StorePython.test_xpu_local_copy_paths"}
                            )
                        if "test_mooncake_ep_xpu.py" in args[1]:
                            return ""
                        return ""

                    with (
                        patch.object(VERIFY, "preflight"),
                        patch.object(VERIFY, "command", side_effect=run_command),
                        patch.object(
                            VERIFY, "validate_report", wraps=VERIFY.validate_report
                        ) as validate,
                        patch.object(VERIFY.socket, "create_connection"),
                        patch.object(VERIFY.subprocess, "Popen") as process,
                        patch.object(
                            importlib.metadata, "distribution"
                        ) as distribution,
                        patch.dict(os.environ, {"XPU_SOURCE_SHA": "a" * 40}),
                    ):
                        distribution.return_value.locate_file.return_value = root
                        process.return_value.__enter__.return_value.poll.return_value = None
                        if valid:
                            VERIFY.suite(root, ROOT, root)
                            self.assertTrue(validate.called)
                            for call in validate.call_args_list:
                                self.assertTrue(call.kwargs["require_gtest_status"])
                                self.assertTrue(call.args[1])
                            selection = json.loads(
                                (root / "selection.json").read_text()
                            )
                            self.assertEqual(
                                selection["required"],
                                {
                                    name: sorted(selected)
                                    for name, selected in expected_selected.items()
                                },
                            )
                            self.assertEqual(
                                selection["excluded"],
                                {
                                    "NetworkAndDispatchModes/XpuEngineTest.RetryKeepsHostTransportBehindStaging/0": "TCP recovers inside the device stage",
                                    "SelectionModes/XpuDirectRdmaTest.DeviceToDeviceReadAndWrite/0": "No RDMA hardware",
                                },
                            )
                            result = json.loads((root / "result.json").read_text())
                            self.assertEqual(
                                result["cpp_cases"],
                                sum(
                                    len(selected)
                                    for selected in expected_selected.values()
                                ),
                            )
                            self.assertEqual(result["ep_rounds"], 8)
                        else:
                            with self.assertRaises((RuntimeError, FileNotFoundError)):
                                VERIFY.suite(root, ROOT, root)
                            self.assertFalse((root / "result.json").exists())

    def test_inventory_parser(self):
        self.assertEqual(
            VERIFY.parse_inventory(
                "noise\nModes/Suite.\n  Case/0  # GetParam() = false\n  Case/1\n"
            ),
            {"Modes/Suite.Case/0", "Modes/Suite.Case/1"},
        )
        for text in ("", "noise\n", "  Case\n", "Suite.\n  Case\n  Case\n"):
            with self.subTest(text=text), self.assertRaises(RuntimeError):
                VERIFY.parse_inventory(text)

    def test_adaptive_suite_selection(self):
        for name in (
            "tent_xpu_platform_test",
            "tent_xpu_transport_test",
            "tent_xpu_ipc_process_test",
        ):
            cases = {"Suite.ExistingCase", "Modes/Suite.NewlyAddedCase/0"}
            selected, excluded = VERIFY.select_suite_cases(name, cases)
            self.assertEqual(selected, cases)
            self.assertEqual(excluded, {})

        engine_cases = {
            "NetworkAndDispatchModes/XpuEngineTest.NewCaseWithoutScriptEdit/0",
            "XpuStandaloneSuite.UnparameterizedCase",
            "SelectionModes/XpuDirectRdmaTest.AnyRdmaCase/0",
            "XpuDirectRdmaTest.UnparameterizedRdmaCase",
            "DispatchModes/XpuIpcEngineTest.PolicyWithoutXpuStaysStaged/2",
        }
        selected_engine, excluded_engine = VERIFY.select_suite_cases(
            "tent_xpu_engine_test", engine_cases
        )
        self.assertEqual(
            selected_engine,
            {
                "NetworkAndDispatchModes/XpuEngineTest.NewCaseWithoutScriptEdit/0",
                "XpuStandaloneSuite.UnparameterizedCase",
            },
        )
        self.assertEqual(
            excluded_engine,
            {
                "DispatchModes/XpuIpcEngineTest.PolicyWithoutXpuStaysStaged/2": "Policies apply to selector mode only",
                "SelectionModes/XpuDirectRdmaTest.AnyRdmaCase/0": "No RDMA hardware",
                "XpuDirectRdmaTest.UnparameterizedRdmaCase": "No RDMA hardware",
            },
        )
        with self.assertRaisesRegex(RuntimeError, "No runnable tests selected"):
            VERIFY.select_suite_cases(
                "tent_xpu_engine_test",
                {"SelectionModes/XpuDirectRdmaTest.OnlyExcludedCase/0"},
            )

        selected_store, excluded_store = VERIFY.select_suite_cases(
            "pybind_client_test",
            {
                "RealClientTest.HostOnlyCase",
                "RealClientTest.XpuDeviceBufferPutGetRoundTrips",
                "RealClientTest.FutureXpuBatchCase",
            },
        )
        self.assertEqual(
            selected_store,
            {
                "RealClientTest.XpuDeviceBufferPutGetRoundTrips",
                "RealClientTest.FutureXpuBatchCase",
            },
        )
        self.assertEqual(excluded_store, {})
        with self.assertRaisesRegex(RuntimeError, "Missing required Store XPU tests"):
            VERIFY.select_suite_cases(
                "pybind_client_test", {"RealClientTest.HostOnlyCase"}
            )
        with self.assertRaisesRegex(RuntimeError, "Empty test inventory"):
            VERIFY.select_suite_cases("tent_xpu_platform_test", set())
        with self.assertRaisesRegex(RuntimeError, "Unknown XPU test suite"):
            VERIFY.select_suite_cases("unknown_test", {"Suite.Case"})

    def test_command_exit_and_timeout_propagate(self):
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "command.log"
            diagnostics = io.StringIO()
            with (
                patch.object(VERIFY.sys, "stderr", diagnostics),
                self.assertRaises(subprocess.CalledProcessError),
            ):
                VERIFY.command(["bash", "-c", "echo failed; exit 2"], log)
            self.assertIn("failed", log.read_text())
            self.assertIn(str(log), diagnostics.getvalue())
            self.assertIn("failed", diagnostics.getvalue())
            diagnostics = io.StringIO()
            with (
                patch.object(VERIFY.sys, "stderr", diagnostics),
                self.assertRaises(subprocess.TimeoutExpired),
            ):
                VERIFY.command(["sleep", "2"], log, timeout=0.01)
            self.assertIn(str(log), diagnostics.getvalue())

    def test_command_failure_diagnostics_are_bounded(self):
        with tempfile.TemporaryDirectory() as temporary:
            log = Path(temporary) / "command.log"
            diagnostics = io.StringIO()
            with (
                patch.object(VERIFY.sys, "stderr", diagnostics),
                self.assertRaises(subprocess.CalledProcessError),
            ):
                VERIFY.command(["bash", "-c", "seq 1 100; exit 2"], log)
            lines = diagnostics.getvalue().splitlines()
            self.assertEqual(len(lines), 41)
            self.assertEqual(lines[1:], [str(i) for i in range(61, 101)])


class PDProcessLifecycleTest(unittest.TestCase):
    def setUp(self):
        base = SimpleNamespace(
            torch=SimpleNamespace(xpu=SimpleNamespace(device_count=lambda: 2))
        )
        with (
            patch.dict(sys.modules, {"vllm_store_smoke": base}),
            patch.object(sys, "path", list(sys.path)),
        ):
            self.module = load_script(
                "vllm_store_pd_smoke", "scripts/xpu/vllm_store_pd_smoke.py"
            )
        with patch.object(sys, "argv", ["pd", "--model", "test"]):
            self.args = self.module.parse_args()
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.workdir = patch.object(
            self.module.tempfile, "mkdtemp", return_value=self.temporary.name
        )
        self.workdir.start()
        self.addCleanup(self.workdir.stop)

    def test_second_spawn_failure_cleans_prefill_and_logs(self):
        prefill = unittest.mock.MagicMock(pid=12345)
        logs = []

        def spawn(*args, **kwargs):
            logs.append(kwargs["stdout"])
            if len(logs) == 2:
                raise OSError("decode spawn failed")
            return prefill

        with (
            patch.object(self.module.subprocess, "Popen", side_effect=spawn),
            patch.object(self.module.os, "killpg") as killpg,
        ):
            try:
                with self.assertRaisesRegex(OSError, "decode spawn failed"):
                    self.module.run_local(self.args)
                killpg.assert_called_once()
                self.assertEqual(killpg.call_args.args[0], prefill.pid)
                prefill.wait.assert_called_once()
                self.assertTrue(all(log.closed for log in logs))
            finally:
                for log in logs:
                    log.close()

    def test_first_spawn_failure_closes_log_without_signalling(self):
        logs = []

        def spawn(*args, **kwargs):
            logs.append(kwargs["stdout"])
            raise OSError("prefill spawn failed")

        with (
            patch.object(self.module.subprocess, "Popen", side_effect=spawn),
            patch.object(self.module.os, "killpg") as killpg,
        ):
            with self.assertRaisesRegex(OSError, "prefill spawn failed"):
                self.module.run_local(self.args)
            killpg.assert_not_called()
        self.assertEqual(len(logs), 1)
        self.assertTrue(logs[0].closed)

    def test_wait_timeouts_clean_both_process_groups_and_preserve_logs(self):
        for role in ("prefill", "decode"):
            with self.subTest(role=role):
                prefill = unittest.mock.MagicMock(pid=12345)
                decode = unittest.mock.MagicMock(pid=12346)
                prefill.wait.return_value = decode.wait.return_value = 0
                failed = prefill if role == "prefill" else decode
                timeout = subprocess.TimeoutExpired(role, 1)
                failed.wait.side_effect = [timeout, 0]
                logs = []

                def spawn(*args, **kwargs):
                    log = kwargs["stdout"]
                    log.write("full diagnostic\n")
                    logs.append(log)
                    self.assertTrue(kwargs["start_new_session"])
                    return prefill if len(logs) == 1 else decode

                with (
                    patch.object(self.module.subprocess, "Popen", side_effect=spawn),
                    patch.object(self.module.os, "killpg") as killpg,
                ):
                    with self.assertRaises(subprocess.TimeoutExpired) as raised:
                        self.module.run_local(self.args)
                    self.assertIs(raised.exception, timeout)
                    self.assertEqual(
                        killpg.call_args_list,
                        [
                            unittest.mock.call(decode.pid, signal.SIGKILL),
                            unittest.mock.call(prefill.pid, signal.SIGKILL),
                        ],
                    )
                self.assertGreaterEqual(prefill.wait.call_count, 1)
                self.assertGreaterEqual(decode.wait.call_count, 1)
                for log in logs:
                    self.assertTrue(log.closed)
                    self.assertEqual(Path(log.name).read_text(), "full diagnostic\n")

    def test_exit_codes_and_already_exited_process_groups(self):
        for prefill_status, decode_status, expected in (
            (0, 0, 0),
            (0, 7, 7),
            (7, 0, 1),
        ):
            with self.subTest(prefill=prefill_status, decode=decode_status):
                prefill = unittest.mock.MagicMock(pid=12345)
                decode = unittest.mock.MagicMock(pid=12346)
                prefill.wait.return_value = prefill_status
                decode.wait.return_value = decode_status
                with (
                    patch.object(
                        self.module.subprocess, "Popen", side_effect=[prefill, decode]
                    ) as spawn,
                    patch.object(
                        self.module.os, "killpg", side_effect=ProcessLookupError
                    ) as killpg,
                    patch("sys.stdout", new_callable=io.StringIO),
                    patch("sys.stderr", new_callable=io.StringIO),
                ):
                    self.assertEqual(self.module.run_local(self.args), expected)
                self.assertEqual(killpg.call_count, 2)
                self.assertEqual(prefill.wait.call_count, 2)
                self.assertEqual(decode.wait.call_count, 2)
                self.assertTrue(
                    all(call.kwargs["stdout"].closed for call in spawn.call_args_list)
                )


class ShellLifecycleTest(unittest.TestCase):
    def test_hardware_shell_syntax_and_trusted_entry_points(self):
        result = subprocess.run(
            ["bash", "-n", str(CORE_SCRIPT)], capture_output=True, timeout=10
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        for step in INTEGRATION["jobs"]["core"]["steps"]:
            if "run" in step:
                with self.subTest(step=step["name"]):
                    result = subprocess.run(
                        ["bash", "-n"],
                        input=step["run"],
                        capture_output=True,
                        text=True,
                        timeout=10,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
        for name in ("run_xpu_core.sh", "xpu_core.py"):
            self.assertFalse((ROOT / "scripts/ci" / name).exists())
        self.assertIn(
            "scripts/e2e/python/verify_xpu_ci.py unpack",
            hardware_step("Download exact build artifact"),
        )
        for name, command in (
            ("Execute isolated two-XPU core", "run"),
            ("Recheck current-run container cleanup", "cleanup"),
        ):
            self.assertEqual(
                hardware_step(name).strip(),
                f"bash xpu-control/scripts/xpu/run_core.sh {command}",
            )
        core_step = next(
            step
            for step in INTEGRATION["jobs"]["core"]["steps"]
            if step.get("name") == "Execute isolated two-XPU core"
        )
        self.assertEqual(
            core_step["env"]["RUN_MODEL_TESTS"], "${{ inputs.run_model_tests }}"
        )
        self.assertNotIn(
            "Run XPU Store pytest on device",
            {step.get("name") for step in INTEGRATION["jobs"]["core"]["steps"]},
        )
        core_script = CORE_SCRIPT.read_text()
        self.assertIn("run_model_tests()", core_script)
        self.assertIn("vllm_store_smoke.py", core_script)
        self.assertIn("vllm_store_pd_smoke.py", core_script)
        self.assertIn("--network bridge", core_script)
        self.assertIn("dst=/cache", core_script)
        self.assertIn("dst=/control,readonly", core_script)
        self.assertNotIn("/source/scripts/xpu", core_script)
        self.assertIn("revision=7ae557604adf67be50417f59c2c2f167def9a775", core_script)
        self.assertNotIn("HF_HUB_OFFLINE=1", core_script)
        build_workflow = (ROOT / ".github/workflows/ci_xpu.yml").read_text()
        self.assertNotIn("include_application_model", build_workflow)
        self.assertNotIn("model-provenance.json", build_workflow)
        cleanup_step = next(
            step
            for step in INTEGRATION["jobs"]["core"]["steps"]
            if step.get("name") == "Recheck current-run container cleanup"
        )
        self.assertIn("always()", cleanup_step["if"])
        self.assertNotIn("cleanup.sh", hardware_step("Allocate run directory"))

    def prepare_host(self, root):
        run_directory = self.prepare_run(root)
        (root / "xpu-tested-source").mkdir()
        startup = root / "host-mocks.sh"
        startup.write_text(
            "compgen() {\n"
            '  if [ "${MOCK_DEVICES:-two}" = two ]; then\n'
            "    printf '/dev/dri/renderD128\\n/dev/dri/renderD129\\n'\n"
            "  fi\n"
            "}\n"
            "function [() {\n"
            '  if [[ "$1" = -c && "$2" = /dev/dri/renderD* ]]; then\n'
            "    return 0\n"
            "  fi\n"
            '  builtin [ "$@"\n'
            "}\n"
            'id() { echo "${MOCK_UID:-1000}"; }\n'
            'git() { echo "${MOCK_SHA:-$CHECKOUT_SHA}"; }\n'
            "stat() { echo 109; }\n"
            'python3() { printf "%s\\n" "$@" > "$RUN_DIRECTORY/python.arguments"; }\n'
            "timeout() {\n"
            '  printf "%s\\n" "$@" > "$RUN_DIRECTORY/timeout.arguments"\n'
            '  if [[ -n "${SUITE_SIGNAL:-}" ]]; then kill -s "$SUITE_SIGNAL" "$BASHPID"; fi\n'
            '  if [[ "${MOCK_MODEL_TIMEOUT:-false}" = true && "$5" = run ]]; then return 124; fi\n'
            "  shift 3\n"
            '  "$@"\n'
            "}\n"
        )
        docker = root / "docker"
        docker.write_text(
            "#!/bin/bash\n"
            "set -eu\n"
            'echo "$*" >> "$RUN_DIRECTORY/docker.commands"\n'
            'case "$1" in\n'
            "  pull|info|stop) exit 0 ;;\n"
            "  image)\n"
            '    [ "${MOCK_IMAGE_CACHE:-warm}" = warm ] ||\n'
            '      grep -Fxq "pull $3" "$RUN_DIRECTORY/docker.commands" ;;\n'
            "  run)\n"
            '    printf "%s\\n" "$@" > "$RUN_DIRECTORY/docker.model.arguments"\n'
            '    exit "${MODEL_STATUS:-0}" ;;\n'
            "  create)\n"
            '    printf "%s\\n" "$@" > "$RUN_DIRECTORY/docker.arguments"\n'
            "    echo owned-container ;;\n"
            '  start) exit "${SUITE_STATUS:-0}" ;;\n'
            "  inspect)\n"
            '    [ ! -e "$RUN_DIRECTORY/removed" ] || exit 1\n'
            '    [ "${CLEANUP_FAILURE:-no}" != inspect ] || exit 1\n'
            '    if [ "${2:-}" = --format ]; then echo false; else echo "{}"; fi ;;\n'
            "  rm)\n"
            '    [ "${CLEANUP_FAILURE:-no}" != yes ] || exit 1\n'
            '    touch "$RUN_DIRECTORY/removed" ;;\n'
            "  *) exit 99 ;;\n"
            "esac\n"
        )
        docker.chmod(0o755)
        return {
            **os.environ,
            "BASH_ENV": str(startup),
            "PATH": f"{root}:{os.environ['PATH']}",
            "GITHUB_WORKSPACE": str(root),
            "GITHUB_RUN_ID": "123",
            "GITHUB_RUN_ATTEMPT": "1",
            "XPU_IMAGE": "image@sha256:" + "a" * 64,
            "ZE_AFFINITY_MASK": "4,5",
            "CHECKOUT_SHA": "b" * 40,
            "RUN_DIRECTORY": str(run_directory),
        }

    def prepare_run(self, root):
        output = root / "github-output"
        subprocess.run(
            ["bash", "-ec", hardware_step("Allocate run directory")],
            env={
                **os.environ,
                "RUNNER_TEMP": str(root),
                "GITHUB_OUTPUT": str(output),
            },
            check=True,
            capture_output=True,
            text=True,
            timeout=10,
        )
        return Path(output.read_text().strip().removeprefix("directory="))

    def test_network_isolation_sets_store_and_ep_loopback_interfaces(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            environment = self.prepare_host(root)
            run_directory = Path(environment["RUN_DIRECTORY"])
            result = subprocess.run(
                ["bash", str(CORE_SCRIPT), "run"],
                cwd=root,
                env=environment,
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            args = (run_directory / "docker.arguments").read_text().splitlines()
            self.assertEqual(args[args.index("--network") + 1], "none")
            self.assertEqual(args[args.index("--pids-limit") + 1], "2048")
            for variable in (
                "MOONCAKE_LOCAL_HOSTNAME=127.0.0.1",
                "CCL_KVS_IFACE=lo",
                "GLOO_SOCKET_IFNAME=lo",
                "LOCAL_HOSTNAME=127.0.0.1",
                "MASTER_SERVER=127.0.0.1:50051",
                "ZE_AFFINITY_MASK=4,5",
            ):
                self.assertIn(variable, args)
                self.assertEqual(args[args.index(variable) - 1], "--env")
            self.assertNotIn("--privileged", args)
            for device in ("/dev/dri/renderD128", "/dev/dri/renderD129"):
                self.assertEqual(args[args.index(device) - 1], "--device")
            for mount in (
                f"type=bind,src={ROOT / 'scripts'},dst=/control,readonly",
                f"type=bind,src={root / 'xpu-tested-source'},dst=/source,readonly",
            ):
                self.assertIn(mount, args)
            self.assertIn("no-new-privileges", args)
            self.assertIn("ALL", args)
            self.assertIn(f"seccomp={run_directory}/output/seccomp.json", args)
            self.assertEqual(
                (run_directory / "timeout.arguments").read_text().splitlines(),
                [
                    "--signal=TERM",
                    "--kill-after=30s",
                    "70m",
                    "docker",
                    "start",
                    "--attach",
                    "owned-container",
                ],
            )
            self.assertIn(
                "python3 /control/e2e/python/verify_xpu_ci.py run /bundle /source /output",
                "\n".join(args),
            )

    def test_pinned_images_and_model_hub_cache(self):
        for image_cache in ("warm", "cold"):
            with (
                self.subTest(image_cache=image_cache),
                tempfile.TemporaryDirectory() as temporary,
            ):
                root = Path(temporary).resolve()
                environment = self.prepare_host(root)
                home = root / "runner home"
                default_hub = home / ".cache/huggingface/hub"
                custom_hub = root / "custom hub"
                hub = default_hub if image_cache == "warm" else custom_hub
                environment.update(
                    HOME=str(home),
                    RUNNER_TOOL_CACHE=str(root / "tools"),
                    RUN_MODEL_TESTS="true",
                    MOCK_IMAGE_CACHE=image_cache,
                    XPU_APP_IMAGE="model-image@sha256:" + "c" * 64,
                    XPU_MODEL_CACHE_DIR="" if hub == default_hub else str(hub),
                )
                result = subprocess.run(
                    ["bash", str(CORE_SCRIPT), "run"],
                    cwd=root,
                    env=environment,
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                run_directory = Path(environment["RUN_DIRECTORY"])
                commands = (run_directory / "docker.commands").read_text().splitlines()
                images = [environment["XPU_IMAGE"], environment["XPU_APP_IMAGE"]]
                pulls = [command for command in commands if command.startswith("pull ")]
                self.assertEqual(
                    pulls,
                    [f"pull {image}" for image in images]
                    if image_cache == "cold"
                    else [],
                )
                for image in images:
                    self.assertEqual(commands.count(f"image inspect {image}"), 2)
                args = (
                    (run_directory / "docker.model.arguments").read_text().splitlines()
                )
                self.assertTrue(hub.is_dir())
                self.assertIn(f"type=bind,src={hub},dst=/cache/huggingface/hub", args)
                self.assertIn("HF_HUB_CACHE=/cache/huggingface/hub", args)

    def test_model_failures_and_timeouts_preserve_status_and_cleanup(self):
        for model_status, timed_out, cleanup_failure, expected in (
            (23, False, "no", 23),
            (0, True, "no", 124),
            (23, False, "yes", 1),
            (0, True, "yes", 1),
        ):
            with (
                self.subTest(
                    status=model_status, timeout=timed_out, cleanup=cleanup_failure
                ),
                tempfile.TemporaryDirectory() as temporary,
            ):
                root = Path(temporary)
                environment = self.prepare_host(root)
                environment.update(
                    RUN_MODEL_TESTS="true",
                    XPU_APP_IMAGE="model-image@sha256:" + "c" * 64,
                    HOME=str(root / "home"),
                    RUNNER_TOOL_CACHE=str(root / "tools"),
                    MODEL_STATUS=str(model_status),
                    MOCK_MODEL_TIMEOUT=str(timed_out).lower(),
                    CLEANUP_FAILURE=cleanup_failure,
                )
                result = subprocess.run(
                    ["bash", str(CORE_SCRIPT), "run"],
                    cwd=root,
                    env=environment,
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertEqual(
                    result.returncode, expected, result.stdout + result.stderr
                )
                run_directory = Path(environment["RUN_DIRECTORY"])
                report = json.loads((run_directory / "output/cleanup.json").read_text())
                self.assertEqual(
                    report["suite_status"], 124 if timed_out else model_status
                )
                self.assertEqual(report["cleanup_status"], int(cleanup_failure != "no"))
                commands = (run_directory / "docker.commands").read_text()
                self.assertIn("stop --time 10 owned-container", commands)
                self.assertIn("rm owned-container", commands)

    def test_pid_diagnostics_preserve_suite_status(self):
        for layout in ("v2", "v1", "missing"):
            for suite_status in (0, 7):
                with (
                    self.subTest(layout=layout, suite_status=suite_status),
                    tempfile.TemporaryDirectory() as temporary,
                ):
                    root = Path(temporary)
                    environment = self.prepare_host(root)
                    run_directory = Path(environment["RUN_DIRECTORY"])
                    subprocess.run(
                        ["bash", str(CORE_SCRIPT), "run"],
                        cwd=root,
                        env=environment,
                        check=True,
                        capture_output=True,
                        timeout=10,
                    )
                    arguments = (run_directory / "docker.arguments").read_text()
                    entrypoint = arguments.split("\n-c\n", 1)[1]
                    cgroup = root / "cgroup"
                    counters = cgroup / "pids" if layout == "v1" else cgroup
                    counters.mkdir(parents=True)
                    if layout != "missing":
                        for name, value in (
                            ("pids.current", "2"),
                            ("pids.peak", "1134"),
                            ("pids.events", "max 0"),
                            ("pids.max", "2048"),
                        ):
                            (counters / name).write_text(value + "\n")
                    output = run_directory / "output"
                    entrypoint = entrypoint.replace("/sys/fs/cgroup", str(cgroup))
                    entrypoint = entrypoint.replace(
                        "/output/pids.log", str(output / "pids.log")
                    )
                    entrypoint = entrypoint.replace(
                        "python3 /control/e2e/python/verify_xpu_ci.py run /bundle /source /output",
                        f"exit {suite_status}",
                    )
                    result = subprocess.run(
                        ["bash", "-c", entrypoint],
                        env={**os.environ, "HOME": str(root / "home")},
                        capture_output=True,
                        text=True,
                        timeout=10,
                    )
                    self.assertEqual(result.returncode, suite_status, result.stderr)
                    report = (output / "pids.log").read_text()
                    self.assertIn("logical_cpus=", report)
                    self.assertIn("process_limit=", report)
                    if layout == "missing":
                        self.assertEqual(report.count("unavailable"), 4)
                    else:
                        self.assertIn("pids.peak:\n1134\n", report)
                        self.assertIn("pids.events:\nmax 0\n", report)
                        self.assertIn("pids.max:\n2048\n", report)

    def test_fixed_runner_masks_need_no_lock_or_profile_variables(self):
        for mask, valid in (
            ("0,1", True),
            ("2,3", True),
            ("4,5", True),
            ("6,7", True),
            ("0,0", False),
            ("00,0", False),
            ("0", False),
            ("0.0,0.1", False),
            ("", False),
        ):
            with self.subTest(mask=mask), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                environment = self.prepare_host(root)
                for key in (
                    "XPU_LOCK_DIRECTORY",
                    "XPU_SECCOMP_PROFILE",
                    "XPU_RENDER_DEVICES",
                ):
                    environment.pop(key, None)
                environment["ZE_AFFINITY_MASK"] = mask
                result = subprocess.run(
                    ["bash", str(CORE_SCRIPT), "run"],
                    cwd=root,
                    env=environment,
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertEqual(result.returncode == 0, valid, result.stderr)
                self.assertEqual(
                    (Path(environment["RUN_DIRECTORY"]) / "docker.arguments").exists(),
                    valid,
                )

    def test_cleanup_recheck_propagates_docker_query_failure(self):
        for query_status in (0, 2):
            with self.subTest(
                query_status=query_status
            ), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                run_directory = self.prepare_run(root)
                docker = root / "docker"
                docker.write_text("""#!/bin/bash
set -eu
case "$1" in
  ps) exit "$QUERY_STATUS" ;;
  info) exit 0 ;;
  *) exit 99 ;;
esac
""")
                docker.chmod(0o755)
                result = subprocess.run(
                    ["bash", str(CORE_SCRIPT), "cleanup"],
                    env={
                        **os.environ,
                        "PATH": f"{root}:{os.environ['PATH']}",
                        "GITHUB_RUN_ID": "123",
                        "GITHUB_RUN_ATTEMPT": "1",
                        "QUERY_STATUS": str(query_status),
                        "RUN_DIRECTORY": str(run_directory),
                    },
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertEqual(result.returncode, query_status, result.stderr)
                self.assertEqual(
                    (run_directory / "output/cleanup-recheck.json").exists(),
                    query_status == 0,
                )

    def test_owned_container_cleanup_and_failures_propagate(self):
        for suite_status, cleanup_failure, expected in (
            (0, "no", 0),
            (2, "no", 2),
            (0, "yes", 1),
            (0, "inspect", 1),
        ):
            with self.subTest(
                suite_status=suite_status, cleanup_failure=cleanup_failure
            ):
                with tempfile.TemporaryDirectory() as temporary:
                    root = Path(temporary)
                    environment = self.prepare_host(root)
                    run_directory = Path(environment["RUN_DIRECTORY"])
                    result = subprocess.run(
                        ["bash", str(CORE_SCRIPT), "run"],
                        cwd=root,
                        env={
                            **environment,
                            "SUITE_STATUS": str(suite_status),
                            "CLEANUP_FAILURE": cleanup_failure,
                        },
                        capture_output=True,
                        text=True,
                        timeout=10,
                    )
                    self.assertEqual(
                        result.returncode, expected, result.stdout + result.stderr
                    )
                    commands = (run_directory / "docker.commands").read_text()
                    self.assertIn("stop --time 10 owned-container", commands)
                    self.assertIn("rm owned-container", commands)
                    self.assertNotIn("prune", commands)
                    report = json.loads(
                        (run_directory / "output/cleanup.json").read_text()
                    )
                    self.assertEqual(
                        report["cleanup_status"] == 0, cleanup_failure == "no"
                    )
                    self.assertEqual(report["suite_status"], suite_status)

    def test_cleanup_recheck_removes_only_current_run_container(self):
        for container_id, valid in (("a" * 64, True), ("invalid-id", False)):
            with self.subTest(
                container_id=container_id
            ), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                run_directory = self.prepare_run(root)
                docker = root / "docker"
                docker.write_text("""#!/bin/bash
set -eu
echo "$*" >> "$RUN_DIRECTORY/docker.commands"
case "$1" in
  ps) echo "$OWNED_CONTAINER" ;;
  info|stop) exit 0 ;;
  inspect)
    [ ! -e "$RUN_DIRECTORY/removed" ] || exit 1
    if [ "${2:-}" = --format ]; then echo false; else echo '{}'; fi ;;
  rm) touch "$RUN_DIRECTORY/removed" ;;
  *) exit 99 ;;
esac
""")
                docker.chmod(0o755)
                result = subprocess.run(
                    ["bash", str(CORE_SCRIPT), "cleanup"],
                    env={
                        **os.environ,
                        "PATH": f"{root}:{os.environ['PATH']}",
                        "RUN_DIRECTORY": str(run_directory),
                        "OWNED_CONTAINER": container_id,
                        "GITHUB_RUN_ID": "123",
                        "GITHUB_RUN_ATTEMPT": "1",
                    },
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertEqual(result.returncode == 0, valid, result.stderr)
                commands = (run_directory / "docker.commands").read_text()
                self.assertIn("--filter label=mooncake.xpu.run=123-1", commands)
                self.assertEqual((run_directory / "removed").exists(), valid)
                self.assertEqual(
                    (run_directory / "output/cleanup-recheck.json").exists(), valid
                )
                if valid:
                    self.assertIn(f"rm {container_id}", commands)
                else:
                    self.assertNotIn("stop ", commands)
                    self.assertNotIn("rm ", commands)
                self.assertNotIn("prune", commands)

    def test_host_preflight_rejects_root(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            environment = self.prepare_host(root)
            result = subprocess.run(
                ["bash", str(CORE_SCRIPT), "run"],
                cwd=root,
                env={**environment, "MOCK_UID": "0"},
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("must not run as root", result.stdout + result.stderr)

    def test_preflight_failures_do_not_launch_containers(self):
        for overrides, message in (
            ({"MOCK_SHA": "c" * 40}, "source differs"),
            ({"XPU_IMAGE": "unpinned:latest"}, "digest-pinned"),
            ({"MOCK_DEVICES": "none"}, "At least two GPU"),
        ):
            with self.subTest(
                overrides=overrides
            ), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                environment = self.prepare_host(root)
                result = subprocess.run(
                    ["bash", str(CORE_SCRIPT), "run"],
                    cwd=root,
                    env={**environment, **overrides},
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stdout + result.stderr)
                self.assertFalse(
                    (Path(environment["RUN_DIRECTORY"]) / "docker.commands").exists()
                )

    def test_signals_preserve_failure_status_and_cleanup(self):
        for signal_name, status in (("INT", 130), ("TERM", 143)):
            with self.subTest(
                signal=signal_name
            ), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                environment = self.prepare_host(root)
                run_directory = Path(environment["RUN_DIRECTORY"])
                result = subprocess.run(
                    ["bash", str(CORE_SCRIPT), "run"],
                    cwd=root,
                    env={**environment, "SUITE_SIGNAL": signal_name},
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertEqual(
                    result.returncode, status, result.stdout + result.stderr
                )
                self.assertTrue((run_directory / "removed").exists())
                self.assertEqual(
                    json.loads((run_directory / "output/cleanup.json").read_text()),
                    {"cleanup_status": 0, "suite_status": status},
                )


class SeccompTest(unittest.TestCase):
    def test_only_required_syscalls_are_unconditionally_allowed(self):
        original = {
            "defaultAction": "SCMP_ACT_ERRNO",
            "defaultErrnoRet": 1,
            "archMap": [{"architecture": "SCMP_ARCH_X86_64", "subArchitectures": []}],
            "syscalls": [
                {"names": ["read", "write", "pidfd_open"], "action": "SCMP_ACT_ALLOW"},
                {
                    "names": ["pidfd_getfd", "ptrace"],
                    "action": "SCMP_ACT_ALLOW",
                    "includes": {"caps": ["CAP_SYS_PTRACE"]},
                },
                {
                    "names": ["io_uring_setup"],
                    "action": "SCMP_ACT_ERRNO",
                    "errnoRet": 1,
                },
                {
                    "names": ["mount"],
                    "action": "SCMP_ACT_ALLOW",
                    "includes": {"caps": ["CAP_SYS_ADMIN"]},
                },
            ],
        }
        content = json.dumps(original).encode()
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "seccomp.json"
            with (
                patch.object(VERIFY.urllib.request, "urlopen") as download,
                patch.object(
                    VERIFY, "SECCOMP_SHA256", hashlib.sha256(content).hexdigest()
                ),
            ):
                download.return_value.__enter__.return_value.read.return_value = content
                VERIFY.prepare_seccomp(output)
                download.assert_called_once_with(VERIFY.SECCOMP_URL, timeout=30)
            actual = json.loads(output.read_text())
            self.assertEqual(actual["defaultAction"], original["defaultAction"])
            self.assertEqual(actual["archMap"], original["archMap"])
            self.assertEqual(
                actual["syscalls"][-1],
                {
                    "names": sorted(VERIFY.XPU_SYSCALLS),
                    "action": "SCMP_ACT_ALLOW",
                },
            )
            remaining = []
            for rule in original["syscalls"]:
                names = [
                    name for name in rule["names"] if name not in VERIFY.XPU_SYSCALLS
                ]
                if names:
                    remaining.append({**rule, "names": names})
            self.assertEqual(actual["syscalls"][:-1], remaining)

    def test_download_checksum_and_default_action_failures_abort(self):
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "seccomp.json"
            with patch.object(
                VERIFY.urllib.request, "urlopen", side_effect=OSError("download failed")
            ):
                with self.assertRaisesRegex(OSError, "download failed"):
                    VERIFY.prepare_seccomp(output)
            with patch.object(VERIFY.urllib.request, "urlopen") as download:
                download.return_value.__enter__.return_value.read.return_value = (
                    b"corrupted"
                )
                with self.assertRaisesRegex(RuntimeError, "checksum mismatch"):
                    VERIFY.prepare_seccomp(output)
                content = b'{"defaultAction":"SCMP_ACT_ALLOW"}'
                download.return_value.__enter__.return_value.read.return_value = content
                with patch.object(
                    VERIFY, "SECCOMP_SHA256", hashlib.sha256(content).hexdigest()
                ):
                    with self.assertRaisesRegex(RuntimeError, "deny-by-default"):
                        VERIFY.prepare_seccomp(output)
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
