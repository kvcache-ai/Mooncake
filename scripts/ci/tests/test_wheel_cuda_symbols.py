from contextlib import redirect_stdout
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from scripts.ci.check_wheel_cuda import (
    check_wheel,
    driver_symbols,
    forbidden_dependencies,
)


class WheelCudaSymbolTests(unittest.TestCase):
    def test_cufile_symbols_do_not_trigger_driver_check(self):
        self.assertEqual(
            driver_symbols(
                "                 U cuFileBatchIOCancel\n"
                "                 U cuFileDriverOpen\n"
                "                 U cuFileHandleRegister@LIBCUFILE_1.0"
            ),
            [],
        )

    def test_driver_symbols_are_still_reported(self):
        symbols = (
            "                 U cuInit\n"
            "                 U cuMemCreate@libcuda.so.1\n"
            "                 w cuCtxCreate_v2\n"
            "                 U cuFileDriverOpen"
        )
        self.assertEqual(
            driver_symbols(symbols),
            ["cuInit", "cuMemCreate@libcuda.so.1", "cuCtxCreate_v2"],
        )

    def test_driver_and_runtime_dependencies(self):
        dynamic = (
            " (NEEDED) Shared library: [libcuda.so.1]\n"
            " (NEEDED) Shared library: [libcudart.so.13]\n"
            " (NEEDED) Shared library: [libc.so.6]\n"
        )
        self.assertEqual(list(forbidden_dependencies(dynamic, False)), ["libcuda.so.1"])
        self.assertEqual(
            list(forbidden_dependencies(dynamic, True)),
            ["libcuda.so.1", "libcudart.so.13"],
        )

    def test_unresolved_driver_call_outside_pg(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            package = root / "mooncake"
            package.mkdir()
            (package / "__init__.py").touch()
            (package / "engine.so").write_bytes(b"\x7fELF")
            output = io.StringIO()
            with patch("subprocess.check_output", side_effect=["", " U cuInit"]):
                with redirect_stdout(output):
                    self.assertFalse(check_wheel(root, non_cuda=False))
            self.assertIn("engine.so", output.getvalue())
            self.assertIn("cuInit", output.getvalue())


if __name__ == "__main__":
    unittest.main()
