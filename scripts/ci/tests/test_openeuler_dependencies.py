"""Exercise dependencies.sh through its OS detection and package selection."""

import os
from pathlib import Path
import subprocess
import tempfile
import unittest

INSTALLER = Path(__file__).resolve().parents[3] / "dependencies.sh"
MSGPACK_COMMIT = "44c0f705c9a60217d7e07de844fb13ce4c1c1e6e"

# Stop at CMake configure (or the missing .gitmodules guard) before any
# real dependency installation. Record package manager and build arguments.
MOCKS = r"""
id() { echo 0; }
dpkg-query() { return 1; }
yum() { printf '%s\n' "$@" >> "$YUM_LOG"; }
git() {
    printf '%s\n' "$@" >> "$GIT_LOG"
    case "$3" in
        status) return 0 ;;
        rev-parse) printf '%s\n' "$TEST_MSGPACK_COMMIT" ;;
        *) return 1 ;;
    esac
}
cmake() {
    printf '%s\n' "$@" >> "$CMAKE_LOG"
    return 23
}
"""


class OpenEulerDependenciesTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.work = Path(temp.name)
        self.source = self.work / "local msgpack checkout"
        (self.source / ".git").mkdir(parents=True)
        self.mocks = self.work / "mocks.sh"
        self.mocks.write_text(MOCKS, encoding="utf-8")
        self.os_release = self.work / "os-release"
        self.logs = {name: self.work / name for name in ("yum", "git", "cmake")}

    def run_installer(self, distribution, commit=MSGPACK_COMMIT):
        self.os_release.write_text(f'ID="{distribution}"\n', encoding="utf-8")
        env = {
            **os.environ,
            "OS_RELEASE_FILE": str(self.os_release),
            "BASH_ENV": str(self.mocks),
            "MSGPACK_SOURCE_DIR": str(self.source),
            "TEST_MSGPACK_COMMIT": commit,
            **{f"{name.upper()}_LOG": str(path) for name, path in self.logs.items()},
        }
        return subprocess.run(
            ["bash", str(INSTALLER), "-y"],
            cwd=self.work,
            env=env,
            text=True,
            capture_output=True,
            timeout=30,
        )

    def logged(self, command):
        return self.logs[command].read_text(encoding="utf-8").splitlines()

    def test_openeuler_uses_pinned_local_source(self):
        result = self.run_installer("openEuler")
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("Failed to configure msgpack-c", result.stdout)
        packages = self.logged("yum")
        self.assertIn("cppzmq-devel", packages)
        self.assertNotIn("msgpack-devel", packages)
        self.assertNotIn("", packages)
        self.assertNotIn("clone", self.logged("git"))
        self.assertEqual(self.logged("cmake")[:2], ["-S", str(self.source)])

    def test_openeuler_rejects_an_unpinned_checkout(self):
        result = self.run_installer("openEuler", commit="0" * 40)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("Unexpected msgpack-c commit", result.stdout)
        self.assertFalse(self.logs["cmake"].exists())

    def test_rocky_keeps_the_distribution_package(self):
        result = self.run_installer("rocky")
        self.assertIn("No .gitmodules file found", result.stdout)
        self.assertIn("msgpack-devel", self.logged("yum"))
        self.assertNotIn("cppzmq-devel", self.logged("yum"))
        self.assertFalse(self.logs["git"].exists())
        self.assertFalse(self.logs["cmake"].exists())


if __name__ == "__main__":
    unittest.main()
