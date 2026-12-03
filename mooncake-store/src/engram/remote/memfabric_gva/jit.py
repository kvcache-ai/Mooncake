"""Build the small AscendC gather library against the installed MemFabric SDK."""

import ctypes
import fcntl
import functools
import hashlib
import os
import shutil
import subprocess
import tempfile
from pathlib import Path


def architecture_for_soc(soc_name):
    """Map the SoC names recognized by MemFabric to AscendC targets."""
    if "Ascend910_93" in soc_name:
        return "a3"
    if "Ascend910_95" in soc_name or "Ascend950" in soc_name:
        return "a5"
    raise RuntimeError(f"Unsupported MemFabric Engram SoC: {soc_name!r}")


def detect_architecture():
    """Read the current NPU's SoC after the caller selects its device."""
    library = ctypes.CDLL("libascendcl.so")
    library.aclrtGetSocName.argtypes = ()
    library.aclrtGetSocName.restype = ctypes.c_char_p
    name = library.aclrtGetSocName()
    if not name:
        raise RuntimeError("Cannot detect the current Ascend NPU SoC")
    return architecture_for_soc(name.decode("ascii"))


class GvaGatherKernel:
    def __init__(self, path):
        library = self._library = ctypes.CDLL(str(path))
        function = library.mooncake_engram_gva_lookup
        function.argtypes = [
            ctypes.c_uint64,
            ctypes.c_uint64,
            ctypes.c_uint64,
            ctypes.c_uint64,
            ctypes.c_uint32,
            ctypes.c_uint32,
            ctypes.c_uint64,
            ctypes.c_uint64,
            ctypes.c_uint64,
            ctypes.c_uint64,
            ctypes.c_uint32,
            ctypes.c_void_p,
        ]
        function.restype = ctypes.c_int
        self._function = function

    def lookup(self, *args):
        if self._function(*args) != 0:
            raise RuntimeError("Cannot launch MemFabric GVA lookup")


@functools.lru_cache(maxsize=2)
def load_kernel(arch):
    compiler = shutil.which("bisheng")
    root = Path(os.environ.get("MEMFABRIC_HYBRID_HOME_PATH", ""))
    if not compiler:
        raise RuntimeError("bisheng is required for MemFabric Engram lookup")
    if not root.is_dir():
        raise RuntimeError("Set MEMFABRIC_HYBRID_HOME_PATH to the MemFabric SDK")
    candidates = [root / "include/smem/device"]
    candidates += list(root.glob("*-linux/include/smem/device"))
    include = next(
        (p for p in candidates if (p / "smem_shm_aicore_base_api.h").is_file()),
        None,
    )
    if include is None:
        raise RuntimeError("MemFabric SHM AICore headers are unavailable")
    source = Path(__file__).with_name("gather.cpp")
    target_arch = {"a3": "dav-c220", "a5": "dav-c310"}[arch]
    key = hashlib.sha256(
        source.read_bytes() + target_arch.encode() + str(include).encode()
    ).hexdigest()[:20]
    directory = Path(tempfile.gettempdir()) / "mooncake-engram-gva" / str(os.getuid())
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    if directory.stat().st_uid != os.getuid() or directory.stat().st_mode & 0o077:
        raise RuntimeError("MemFabric Engram kernel cache must be private")
    output = directory / f"gather-{key}.so"
    with (directory / f"gather-{key}.lock").open("a+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if not output.is_file():
            temporary = output.with_suffix(".tmp.so")
            try:
                subprocess.run(
                    [
                        compiler,
                        "-x",
                        "asc",
                        str(source),
                        "-shared",
                        "-fPIC",
                        "-O2",
                        "-o",
                        str(temporary),
                        f"--cce-aicore-arch={target_arch}",
                        f"-I{include}",
                    ],
                    check=True,
                )
                os.replace(temporary, output)
            finally:
                temporary.unlink(missing_ok=True)
    return GvaGatherKernel(output)
