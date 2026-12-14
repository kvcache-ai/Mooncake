"""Exercise the installed host loader in fresh processes with controlled libraries."""

import os
from pathlib import Path
import subprocess
import sys
import tempfile

SOURCE = Path(__file__).with_name("nccl_stub.c")
PROBE = """
from mooncake import engine
import sys
assert engine.SUPPORT_NCCL_HOST
available = engine.is_nccl_host_runtime_available()
error = engine.get_nccl_host_runtime_error()
assert available == (sys.argv[1] == 'available'), (available, error)
assert sys.argv[2] in error, error
"""

with tempfile.TemporaryDirectory() as tmp:
    for name, flags, expected, error in (
        ("matched", [], "available", ""),
        ("old", ["-DNCCL_VERSION=23003"], "unavailable", "too old"),
        ("missing", ["-DMISSING_SIGNAL"], "unavailable", "ncclSignal"),
    ):
        directory = Path(tmp) / name
        directory.mkdir()
        library = directory / "libnccl.so.2"
        subprocess.run(
            [
                "cc",
                "-shared",
                "-fPIC",
                "-Wl,-soname,libnccl.so.2",
                *flags,
                str(SOURCE),
                "-o",
                str(library),
            ],
            check=True,
        )
        env = os.environ.copy()
        env["LD_LIBRARY_PATH"] = str(directory) + ":" + env.get("LD_LIBRARY_PATH", "")
        env.pop("LD_PRELOAD", None)
        subprocess.run(
            [sys.executable, "-I", "-c", PROBE, expected, error], env=env, check=True
        )
