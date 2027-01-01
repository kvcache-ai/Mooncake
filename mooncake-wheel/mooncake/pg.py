"""Mooncake ProcessGroup Torch adapter loaded through runtime JIT."""

import argparse
import contextlib
import fcntl
import hashlib
import importlib.util
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

import torch


_SOURCE_NAMES = ("pg_py.cpp", "mooncake_backend.cpp", "work_handles.cpp")
_HEADER_NAMES = (
    "mooncake_backend.h",
    "work_handles.h",
    "torch_gpu.h",
    "torch_utils.h",
    "pg_utils.h",
    "mooncake_pg.h",
)


def _env_enabled(name: str) -> bool:
    return os.environ.get(name, "").upper() in {"1", "ON", "TRUE", "YES"}


def _using_musa() -> bool:
    configured = os.environ.get("MOONCAKE_EP_USE_MUSA")
    if configured is not None:
        return _env_enabled("MOONCAKE_EP_USE_MUSA")
    return bool(getattr(getattr(torch, "version", None), "musa", None))


def _using_maca() -> bool:
    configured = os.environ.get("MOONCAKE_EP_USE_MACA")
    if configured is not None:
        return _env_enabled("MOONCAKE_EP_USE_MACA")
    return bool(getattr(getattr(torch, "version", None), "maca", None))


def _using_hip() -> bool:
    return bool(getattr(getattr(torch, "version", None), "hip", None))


def _using_xpu() -> bool:
    return bool(getattr(getattr(torch, "version", None), "xpu", None))


def _sycl_home() -> Path | None:
    """The SYCL compiler or runtime root PyTorch XPU extensions build against."""
    from torch.utils.cpp_extension import SYCL_HOME

    if not SYCL_HOME:
        return None
    root = Path(SYCL_HOME)
    return root if (root / "include" / "sycl" / "sycl.hpp").is_file() else None


def _load_torchada() -> None:
    """Install torchada's MUSA mappings before loading cpp_extension."""
    if not _using_musa():
        return
    try:
        import torchada  # noqa: F401
    except ImportError as exc:
        raise ImportError(
            "Mooncake PG MUSA JIT requires torchada. "
            "Install it with `python -m pip install torchada`."
        ) from exc


def _mcc_path() -> Path | None:
    musa_home = os.environ.get("MUSA_HOME")
    if musa_home:
        candidate = Path(musa_home) / "bin" / "mcc"
        return candidate if candidate.is_file() else None
    mcc = shutil.which("mcc")
    return Path(mcc) if mcc else None


def _mxcc_path() -> Path | None:
    for variable in ("MACA_HOME", "MACA_PATH"):
        root = os.environ.get(variable)
        if root:
            candidate = Path(root) / "bin" / "mxcc"
            if candidate.is_file():
                return candidate
    mxcc = shutil.which("mxcc")
    return Path(mxcc) if mxcc else None


def _source_dir() -> Path:
    installed = Path(__file__).with_name("_pg_jit")
    if installed.is_dir():
        return installed
    # In a source checkout, consume the authoritative adapter sources directly.
    return Path(__file__).parents[2] / "mooncake-pg" / "torch"


def _source_path(source_dir: Path, name: str) -> Path:
    candidate = source_dir / name
    if candidate.is_file():
        return candidate
    subdir = "src" if name.endswith(".cpp") else "include"
    if name in {"mooncake_pg.h", "pg_utils.h"}:
        return source_dir.parent / "include" / name
    return source_dir / subdir / name


def _cache_root() -> Path:
    configured = os.environ.get("MOONCAKE_PG_JIT_DIR")
    if configured:
        return Path(configured).expanduser()
    return Path.home() / ".cache" / "mooncake" / "pg_jit"


def _cache_key(source_dir: Path, core_path: Path, backend: str) -> str:
    digest = hashlib.sha256()
    digest.update(torch.__version__.encode())
    digest.update(str(torch.version.cuda).encode())
    digest.update(str(getattr(torch.version, "musa", None)).encode())
    digest.update(str(getattr(torch.version, "xpu", None)).encode())
    digest.update(str(torch._C._GLIBCXX_USE_CXX11_ABI).encode())
    digest.update(str(torch.version.git_version).encode())
    digest.update(backend.encode())
    digest.update(str(core_path.resolve()).encode())
    digest.update(str(sys.implementation.cache_tag).encode())
    digest.update(core_path.read_bytes())
    for name in (*_SOURCE_NAMES, *_HEADER_NAMES):
        digest.update(name.encode())
        digest.update(_source_path(source_dir, name).read_bytes())
    return digest.hexdigest()[:20]


@contextlib.contextmanager
def _build_lock(lock_path: Path):
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("w") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


def _adapter_module_name(is_musa: bool) -> str:
    if _using_xpu():
        return "_mooncake_pg_jit_xpu"
    return "_mooncake_pg_jit_musa" if is_musa else "_mooncake_pg_jit_cuda"


def _cached_extension_path(build_dir: Path, is_musa: bool) -> Path | None:
    matches = sorted(build_dir.glob(f"{_adapter_module_name(is_musa)}*.so"))
    return matches[0] if matches else None


def _cached_so_looks_complete(path: Path) -> bool:
    # A SIGKILL mid-compile leaves a truncated .so. dlopen then reports
    # "file too short" and the caller used to treat that as a fatal JIT
    # failure instead of rebuilding. ELF magic plus a non-header-sized
    # length is enough to skip those leftovers without unlinking a file
    # another process may still be writing.
    try:
        with path.open("rb") as fh:
            magic = fh.read(4)
        return magic == b"\x7fELF" and path.stat().st_size > 64
    except OSError:
        return False


def _musa_source_paths(ported_dir: Path) -> list[Path]:
    paths = []
    for name in _SOURCE_NAMES:
        candidates = (
            ported_dir / name,
            ported_dir / "src_musa" / name,
            ported_dir / "src" / name,
        )
        path = next(
            (candidate for candidate in candidates if candidate.is_file()), None
        )
        if path is None:
            raise ImportError(
                "MUSA PG JIT source staging is incomplete; missing "
                f"{name} under {ported_dir}"
            )
        paths.append(path)
    return paths


def _load_cached_extension(
    build_dir: Path, is_musa: bool, *, discard_corrupt: bool = False
):
    extension_path = _cached_extension_path(build_dir, is_musa)
    if extension_path is None:
        return None
    if not _cached_so_looks_complete(extension_path):
        if discard_corrupt:
            try:
                extension_path.unlink()
            except OSError:
                pass
        return None
    module_name = _adapter_module_name(is_musa)
    spec = importlib.util.spec_from_file_location(module_name, extension_path)
    if spec is None or spec.loader is None:
        if discard_corrupt:
            try:
                extension_path.unlink()
            except OSError:
                pass
        return None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    try:
        spec.loader.exec_module(module)
    except Exception:
        sys.modules.pop(module_name, None)
        if discard_corrupt:
            try:
                extension_path.unlink()
            except OSError:
                pass
        return None
    return module


def _cache_directory(source_dir: Path, core_path: Path, is_musa: bool) -> Path:
    if is_musa:
        backend = f"musa:{os.environ.get('MTGPU_TARGET', 'mp_31')}"
    elif _using_maca():
        backend = "maca"
    elif _using_hip():
        backend = f"hip:{torch.version.hip}"
    elif _using_xpu():
        backend = "xpu"
    else:
        backend = "cuda"
    return _cache_root() / _cache_key(source_dir, core_path, backend)


def _build_adapter(source_dir: Path, core_path: Path, build_dir: Path):
    _load_torchada()
    verbose = os.environ.get("MOONCAKE_PG_JIT_VERBOSE", "0") == "1"
    is_musa = _using_musa()
    is_maca = _using_maca()
    is_hip = _using_hip()
    is_xpu = _using_xpu()
    extra_cflags = [
        "-std=c++20",
        "-O3",
        "-g0",
        f"-D_GLIBCXX_USE_CXX11_ABI={int(torch._C._GLIBCXX_USE_CXX11_ABI)}",
    ]
    if is_musa:
        # torchada exposes the MUSA-aware runtime loader; importing the
        # similarly named torch loader would fall back to CUDA arch detection.
        from torchada.utils.cpp_extension import library_paths, load

        # torchada's MUSA JIT loader does not run SimplePorting for C++ source
        # files. Port a private copy first so CUDA namespace/header references
        # in the unchanged adapter sources are translated for MUSA.
        from torchada.utils.cpp_extension import BuildExtension

        musa_input = build_dir / "musa_input"
        input_ready = musa_input.is_dir() and all(
            _source_path(musa_input, name).is_file()
            for name in (*_SOURCE_NAMES, *_HEADER_NAMES)
        )
        if not input_ready:
            if musa_input.exists():
                shutil.rmtree(musa_input)
            staging_root = Path(tempfile.mkdtemp(prefix=".musa-input-", dir=build_dir))
            staged_input = staging_root / "musa_input"
            try:
                shutil.copytree(source_dir, staged_input)
                external_include = source_dir.parent / "include"
                if external_include.is_dir():
                    target_include = staged_input / "include"
                    target_include.mkdir(parents=True, exist_ok=True)
                    for header in ("pg_utils.h", "mooncake_pg.h"):
                        source_header = external_include / header
                        if source_header.is_file():
                            shutil.copy2(source_header, target_include / header)
                os.replace(staged_input, musa_input)
            finally:
                shutil.rmtree(staging_root, ignore_errors=True)

        ported_dir = musa_input.with_name(musa_input.name + "_musa")
        try:
            source_paths = _musa_source_paths(ported_dir)
        except ImportError:
            if ported_dir.exists():
                shutil.rmtree(ported_dir)
            staging_root = Path(tempfile.mkdtemp(prefix=".musa-port-", dir=build_dir))
            staged_input = staging_root / "musa_input"
            try:
                shutil.copytree(musa_input, staged_input)
                generated_dir = Path(
                    object.__new__(BuildExtension)._port_directory(str(staged_input))
                )
                os.replace(generated_dir, ported_dir)
            finally:
                shutil.rmtree(staging_root, ignore_errors=True)
            source_paths = _musa_source_paths(ported_dir)
        adapter_source_dir = ported_dir
    else:
        from torch.utils.cpp_extension import library_paths, load

    extra_ldflags = [
        f"-Wl,-rpath,{core_path.parent}",
        *[f"-Wl,-rpath,{path}" for path in library_paths()],
        str(core_path),
    ]
    if is_musa:
        # MUSA Torch builds report no CUDA SM list. An explicit MUSA target
        # prevents PyTorch's CUDA helper from calling max([]) before mcc runs.
        musa_target = os.environ.get("MTGPU_TARGET", "mp_31")
        if musa_target not in {"mp_22", "mp_31"}:
            raise ImportError(
                "Unsupported MUSA target {!r}; set MTGPU_TARGET to mp_22 or mp_31".format(
                    musa_target
                )
            )
        extra_cuda_cflags = [
            f"--cuda-gpu-arch={musa_target}",
            "-x",
            "musa",
            "-mtgpu",
            "-DUSE_MUSA",
            "-DMOONCAKE_EP_USE_MUSA=1",
        ]
        extra_cflags += ["-DUSE_MUSA", "-DMOONCAKE_EP_USE_MUSA=1"]
    elif is_xpu:
        # The adapter is host C++ that includes PyTorch's XPU stream headers,
        # which need the SYCL headers; no SYCL device code is compiled here.
        from torch.utils.cpp_extension import include_paths

        sycl_lib_dirs = [
            path for path in library_paths("xpu") if path not in library_paths()
        ]
        extra_ldflags += [
            *[f"-Wl,-rpath,{path}" for path in sycl_lib_dirs],
            *[f"-L{path}" for path in sycl_lib_dirs],
            "-lc10_xpu",
            "-ltorch_xpu",
            "-lsycl",
        ]
        extra_cuda_cflags = None
        extra_cflags += ["-DUSE_XPU"]
        adapter_source_dir = source_dir
        source_paths = [_source_path(source_dir, name) for name in _SOURCE_NAMES]
    else:
        # Retain the CUDA link contract validated by the fresh-wheel smoke.
        if is_hip:
            extra_ldflags += ["-lc10_hip", "-ltorch_hip"]
        elif not is_maca:
            extra_ldflags += ["-lc10_cuda", "-ltorch_cuda"]
        extra_cuda_cflags = None
        if is_maca:
            extra_cflags += ["-DUSE_MACA", "-DMOONCAKE_EP_USE_MACA=1"]
        adapter_source_dir = source_dir
        if is_hip:
            # ROCm Torch hipifies its inputs in place; build from a copy.
            adapter_source_dir = build_dir / "hip_input"
            adapter_source_dir.mkdir(exist_ok=True)
            for name in (*_SOURCE_NAMES, *_HEADER_NAMES):
                shutil.copy2(_source_path(source_dir, name), adapter_source_dir)
        source_paths = [
            _source_path(adapter_source_dir, name) for name in _SOURCE_NAMES
        ]

    extra_include_paths = [
        str(adapter_source_dir),
        str(adapter_source_dir / "include"),
        str(adapter_source_dir.parent / "include"),
    ]
    if is_xpu:
        extra_include_paths += [
            path for path in include_paths("xpu") if path not in include_paths()
        ]
    return load(
        name=_adapter_module_name(is_musa),
        sources=[str(path) for path in source_paths],
        extra_cflags=extra_cflags,
        extra_cuda_cflags=extra_cuda_cflags,
        extra_include_paths=extra_include_paths,
        extra_ldflags=extra_ldflags,
        build_directory=str(build_dir),
        verbose=verbose,
        with_cuda=not is_xpu,
    )


def _load_jit_adapter():
    source_dir = _source_dir()
    core_path = Path(__file__).with_name("libmooncake_pg.so")
    if not core_path.is_file():
        raise ImportError(
            "Mooncake PG JIT requires libmooncake_pg.so beside mooncake.pg"
        )
    missing = [
        str(source_dir / name)
        for name in (*_SOURCE_NAMES, *_HEADER_NAMES)
        if not _source_path(source_dir, name).is_file()
    ]
    if missing:
        raise ImportError(
            "Mooncake PG JIT source bundle is incomplete: " + ", ".join(missing)
        )

    is_musa = _using_musa()
    is_maca = _using_maca()
    is_xpu = _using_xpu()
    build_dir = _cache_directory(source_dir, core_path, is_musa)
    lock_path = build_dir.with_suffix(".lock")
    try:
        cached = _load_cached_extension(build_dir, is_musa)
        if cached is not None:
            return cached
        with _build_lock(lock_path):
            build_dir.mkdir(parents=True, exist_ok=True)
            cached = _load_cached_extension(build_dir, is_musa, discard_corrupt=True)
            if cached is not None:
                return cached

            if shutil.which("ninja") is None:
                raise ImportError(
                    "Mooncake PG JIT requires Ninja to compile the Torch adapter. "
                    "Install it with `python -m pip install ninja`."
                )

            if is_musa:
                _load_torchada()
                if _mcc_path() is None:
                    raise ImportError(
                        "Mooncake PG MUSA JIT requires the MUSA compiler (mcc). "
                        "Set MUSA_HOME or add mcc to PATH."
                    )
            elif is_maca:
                if _mxcc_path() is None:
                    raise ImportError(
                        "Mooncake PG MACA JIT requires the MACA compiler (mxcc). "
                        "Set MACA_HOME or add mxcc to PATH."
                    )
            elif _using_hip():
                from torch.utils.cpp_extension import ROCM_HOME

                if not ROCM_HOME:
                    raise ImportError(
                        "Mooncake PG HIP JIT requires the ROCm SDK. "
                        "Set ROCM_PATH or add hipcc to PATH."
                    )
            elif is_xpu:
                if _sycl_home() is None:
                    raise ImportError(
                        "Mooncake PG XPU JIT requires the SYCL headers. Install "
                        "the Intel oneAPI DPC++ compiler and put icpx on PATH "
                        "(for example, source /opt/intel/oneapi/setvars.sh)."
                    )
            else:
                from torch.utils.cpp_extension import CUDA_HOME

                if not CUDA_HOME or not (Path(CUDA_HOME) / "bin" / "nvcc").is_file():
                    raise ImportError(
                        "Mooncake PG Torch adapter JIT requires a CUDA toolkit with nvcc; "
                        "install a CUDA toolkit or use a compatible runtime environment"
                    )
                if (
                    not os.environ.get("TORCH_CUDA_ARCH_LIST")
                    and not torch.cuda.is_available()
                ):
                    raise ImportError(
                        "Mooncake PG CUDA JIT is running without a visible CUDA device. "
                        "Set TORCH_CUDA_ARCH_LIST to a compatible architecture (for example, 8.0) "
                        "before importing mooncake.pg."
                    )

            started = time.monotonic()
            print(
                "[mooncake.pg] Building the Torch adapter with JIT; "
                "the first import may take a few minutes.",
                file=sys.stderr,
                flush=True,
            )
            module = _build_adapter(source_dir, core_path, build_dir)
            elapsed = time.monotonic() - started
            print(
                f"[mooncake.pg] Torch adapter JIT build completed in {elapsed:.1f}s.",
                file=sys.stderr,
                flush=True,
            )
            return module
    except Exception as exc:
        raise ImportError(
            "Mooncake PG Torch adapter JIT compilation failed: " + str(exc)
        ) from exc


def _compatibility_report() -> int:
    is_musa = _using_musa()
    is_maca = _using_maca()
    is_hip = _using_hip()
    is_xpu = _using_xpu()
    ready = True
    backend = (
        "MUSA"
        if is_musa
        else "MACA"
        if is_maca
        else "HIP"
        if is_hip
        else "XPU"
        if is_xpu
        else "CUDA"
    )
    print("Mooncake PG JIT compatibility report")
    print(f"  torch: {torch.__version__}")
    print(f"  backend: {backend}")
    print(f"  torch.version.cuda: {torch.version.cuda}")
    print(f"  torch.version.musa: {getattr(torch.version, 'musa', None)}")
    print(f"  torch.version.xpu: {getattr(torch.version, 'xpu', None)}")
    source_dir = _source_dir()
    core_path = Path(__file__).with_name("libmooncake_pg.so")
    source_ready = source_dir.is_dir() and all(
        _source_path(source_dir, name).is_file()
        for name in (*_SOURCE_NAMES, *_HEADER_NAMES)
    )
    core_ready = core_path.is_file()
    cache_dir = None
    cache_ready = False
    if source_ready and core_ready:
        cache_dir = _cache_directory(source_dir, core_path, is_musa)
        cache_ready = _cached_extension_path(cache_dir, is_musa) is not None

    ninja = shutil.which("ninja")
    print(f"  ninja: {ninja or 'missing'}")
    print(f"  cached adapter: {cache_dir if cache_ready else 'missing'}")
    print(
        f"  TORCH_CUDA_ARCH_LIST: {os.environ.get('TORCH_CUDA_ARCH_LIST', '<unset>')}"
    )
    if is_musa:
        mcc = _mcc_path()
        print(f"  mcc: {mcc or 'missing'}")
        toolchain_ready = mcc is not None
        print(f"  MTGPU_TARGET: {os.environ.get('MTGPU_TARGET', 'mp_31')}")
    elif is_maca:
        mxcc = _mxcc_path()
        print(f"  mxcc: {mxcc or 'missing'}")
        toolchain_ready = mxcc is not None
    elif is_hip:
        from torch.utils.cpp_extension import ROCM_HOME

        print(f"  ROCM_HOME: {ROCM_HOME or 'missing'}")
        toolchain_ready = bool(ROCM_HOME)
    elif is_xpu:
        sycl_home = _sycl_home()
        print(f"  SYCL headers: {sycl_home or 'missing'}")
        print(f"  XPU available: {torch.xpu.is_available()}")
        toolchain_ready = sycl_home is not None
    else:
        try:
            from torch.utils.cpp_extension import CUDA_HOME
        except Exception:
            CUDA_HOME = None
        nvcc = Path(CUDA_HOME) / "bin" / "nvcc" if CUDA_HOME else None
        cuda_available = torch.cuda.is_available()
        print(f"  CUDA_HOME: {CUDA_HOME or 'missing'}")
        print(f"  nvcc: {nvcc if nvcc and nvcc.is_file() else 'missing'}")
        print(f"  CUDA available: {cuda_available}")
        toolchain_ready = nvcc is not None and nvcc.is_file()
        if not cuda_available and not os.environ.get("TORCH_CUDA_ARCH_LIST"):
            toolchain_ready = False
    ready &= (
        source_ready
        and core_ready
        and (cache_ready or (ninja is not None and toolchain_ready))
    )
    print(f"  source bundle: {source_dir if source_ready else 'missing'}")
    print(f"  PG core library: {core_path if core_ready else 'missing'}")
    print(f"  cache: {_cache_root()}")
    print(f"  status: {'ready' if ready else 'not ready'}")
    return 0 if ready else 1


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Mooncake PG Torch JIT utility")
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument(
        "--prebuild", action="store_true", help="build the PG adapter now"
    )
    action.add_argument(
        "--report", action="store_true", help="print JIT compatibility information"
    )
    args = parser.parse_args(argv)
    if args.report:
        return _compatibility_report()
    if args.prebuild:
        _load_jit_adapter()
        return 0
    raise AssertionError("argparse accepted no PG JIT action")


if __name__ == "__main__":
    raise SystemExit(main())
else:
    backend_module = _load_jit_adapter()
    globals().update(
        {
            key: value
            for key, value in backend_module.__dict__.items()
            if not key.startswith("_")
        }
    )
