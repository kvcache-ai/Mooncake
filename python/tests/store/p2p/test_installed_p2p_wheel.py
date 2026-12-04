"""Verify a root P-only wheel from a fresh environment outside the checkout."""

from importlib import metadata, util
import os
from pathlib import Path
import subprocess
import sys
import sysconfig
import zipfile


REPOSITORY_ROOT = Path(__file__).resolve().parents[4]


def test_p2p_only_wheel(tmp_path: Path) -> None:
    import pytest

    wheel_value = os.environ.get("MOONCAKE_TEST_P2P_WHEEL")
    if not wheel_value:
        pytest.skip("set MOONCAKE_TEST_P2P_WHEEL to a root P-only CPython 3.12 wheel")

    import tomllib

    wheel = Path(wheel_value).resolve()
    assert wheel.name.split("-")[-3:-1] == ["cp312", "cp312"], wheel
    assert wheel.is_file(), f"wheel does not exist: {wheel}"
    master_config = "mooncake/store/p2p/conf/p2p_master.json"
    with zipfile.ZipFile(wheel) as archive:
        wheel_files = set(archive.namelist())
    assert {
        "mooncake/store/__init__.py",
        "mooncake/_structured_ranges.py",
        "mooncake/py.typed",
        "mooncake/engine.pyi",
    } <= wheel_files
    assert not any(name.endswith("mooncake_store_rs.pth") for name in wheel_files)
    assert not any(name.startswith("mooncake_store_rs/") for name in wheel_files)
    assert not any("_shim.py" in name or "meta_path" in name for name in wheel_files)
    assert {
        "mooncake/libmooncake_store_p2p.so",
        "mooncake/mooncake_p2p_master",
        "mooncake/mooncake_p2p_client",
        master_config,
    } <= wheel_files
    p2p_extensions = [
        name
        for name in wheel_files
        if name.startswith("mooncake/_store_p2p.") and name.endswith(".so")
    ]
    assert len(p2p_extensions) == 1
    assert not any(
        name.startswith(("mooncake/_store.", "mooncake/_store_rs."))
        and name.endswith(".so")
        for name in wheel_files
    )
    assert not tmp_path.resolve().is_relative_to(REPOSITORY_ROOT), tmp_path

    env = os.environ.copy()
    for name in (
        "PYTHONPATH",
        "PYTHONHOME",
        "LD_LIBRARY_PATH",
        "LD_PRELOAD",
        "LD_AUDIT",
        "MOONCAKE_STORE_BACKEND",
    ):
        env.pop(name, None)
    env["PYTHONNOUSERSITE"] = "1"
    environment = tmp_path / "p2p-environment"
    subprocess.run(
        [sys.executable, "-m", "venv", str(environment)],
        cwd=tmp_path,
        env=env,
        check=True,
    )
    python = environment / "bin" / "python"
    subprocess.run(
        [python, "-m", "pip", "install", "aiohttp", "msgpack", "requests"],
        cwd=tmp_path,
        env=env,
        check=True,
    )
    subprocess.run(
        [python, "-m", "pip", "install", "--no-deps", str(wheel)],
        cwd=tmp_path,
        env=env,
        check=True,
    )
    env["PATH"] = f"{python.parent}{os.pathsep}{env['PATH']}"
    project = tomllib.loads(
        (REPOSITORY_ROOT / "pyproject.toml").read_text(encoding="utf-8")
    )
    subprocess.run(
        [python, "-I", Path(__file__).resolve(), project["project"]["version"]],
        cwd=tmp_path,
        env={**env, "MOONCAKE_STORE_BACKEND": "p2p"},
        check=True,
    )
    # The fixed launchers use the wheel's executables irrespective of the Python selection.
    for command in ("mooncake_p2p_master", "mooncake_p2p_client"):
        subprocess.run(
            [python.parent / command, "--version"],
            cwd=tmp_path,
            env={**env, "MOONCAKE_STORE_BACKEND": "centralized"},
            check=True,
            timeout=15,
        )
    subprocess.run(
        [python, "-I", "-m", "pip", "install", "numpy"],
        cwd=tmp_path,
        env=env,
        check=True,
    )
    subprocess.run(
        [
            python,
            "-I",
            "-m",
            "pip",
            "install",
            "--index-url",
            "https://download.pytorch.org/whl/cpu",
            "torch",
        ],
        cwd=tmp_path,
        env=env,
        check=True,
    )
    site_packages = Path(
        sysconfig.get_path(
            "platlib",
            scheme="venv",
            vars={"base": str(environment), "platbase": str(environment)},
        )
    )
    env["MOONCAKE_TEST_P2P_MASTER_CONFIG"] = str(site_packages / master_config)
    env["RUN_TESTS_METADATA_SERVER_MODE"] = "managed"
    subprocess.run(
        ["bash", REPOSITORY_ROOT / "scripts/p2p/run_p2p_tests.sh"],
        cwd=tmp_path,
        env=env,
        check=True,
    )


def check_installed_wheel(expected_version: str) -> None:
    import mooncake
    from mooncake import _store_p2p, async_store, engine, store
    from mooncake.store.p2p.store import MooncakeDistributedStore

    package = Path(mooncake.__file__).resolve().parent
    assert package.is_relative_to(Path(sys.prefix).resolve()), package
    assert metadata.version("mooncake-transfer-engine") == expected_version
    assert store._BACKEND == "p2p"
    assert store.MooncakeDistributedStore is MooncakeDistributedStore
    assert issubclass(MooncakeDistributedStore, _store_p2p.MooncakeDistributedStore)
    assert issubclass(async_store.MooncakeDistributedStoreAsync, MooncakeDistributedStore)
    assert engine.TransferEngine is not None and engine.TransferOpcode is not None
    assert util.find_spec("mooncake._store") is None
    assert util.find_spec("mooncake._store_rs") is None
    for name, module in tuple(sys.modules.items()):
        path = getattr(module, "__file__", None)
        if path and (name == "mooncake" or name.startswith("mooncake.")):
            assert Path(path).resolve().is_relative_to(package), (name, path)

    libraries = set()
    for line in Path("/proc/self/maps").read_text().splitlines():
        mapping = line.split(maxsplit=5)
        if len(mapping) == 6 and mapping[5].startswith("/"):
            libraries.add(Path(mapping[5]).resolve())
    for name in (
        "libmooncake_store_p2p.so",
        "libtransfer_engine.so",
        "libmooncake_common.so",
    ):
        matches = {path for path in libraries if path.name == name}
        assert matches == {package / name}, (name, matches)

    entry_points = {
        point.name: point.value
        for point in metadata.distribution("mooncake-transfer-engine").entry_points
        if point.group == "console_scripts"
    }
    assert entry_points["mooncake_p2p_master"] == "mooncake._launcher:store_p2p_master"
    assert entry_points["mooncake_p2p_client"] == "mooncake._launcher:store_p2p_client"
    print(f"Store-P2P and engine loaded from {package}")


if __name__ == "__main__":
    check_installed_wheel(sys.argv[1])
