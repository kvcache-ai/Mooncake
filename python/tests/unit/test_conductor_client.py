from __future__ import annotations

import sys
from importlib import import_module
from pathlib import Path
from types import ModuleType

import pytest

PACKAGE_ROOT = Path(__file__).resolve().parents[2] / "mooncake"


class FakeRaw:
    """Stands in for ``mooncake._conductor.ConductorClient`` (the Task 9
    pybind class); records close() so the context-manager test can observe it.
    """

    def __init__(self) -> None:
        self.closed = False
        self.registered: list[dict] = []

    def setup(self, addr, connect_timeout_ms=1000, request_timeout_ms=3000):
        return 0

    def close(self):
        self.closed = True
        return 0

    def health_check(self):
        return 0

    def query(self, **kw):
        return {"ret": 0, "hits": {"i1": {"longest_matched": 4}}}

    def register(self, config):
        self.registered.append(config)
        return 0

    def list_services(self):
        return {
            "ret": 0,
            "count": len(self.registered),
            "services": [
                {
                    "InstanceID": cfg.get("instance_id", ""),
                    "Type": cfg.get("publisher_type", "vLLM"),
                }
                for cfg in self.registered
            ],
        }


@pytest.fixture
def conductor_module(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    """Import ``mooncake.conductor`` from source against a fake ``_conductor``.

    Same pattern as test_cli_modules.py: a stub ``mooncake`` package backed by
    ``python/mooncake`` is injected into ``sys.modules`` so importing does not
    run the real ``__init__.py`` (which imports ``mooncake.buffer_pool``, absent
    in the source tree). The fake ``mooncake._conductor`` is injected before the
    import so ``from mooncake import _conductor`` inside conductor.py binds it.
    """
    pkg = ModuleType("mooncake")
    pkg.__path__ = [str(PACKAGE_ROOT)]
    pkg.__package__ = "mooncake"
    monkeypatch.setitem(sys.modules, "mooncake", pkg)

    fake = ModuleType("mooncake._conductor")
    fake.ConductorClient = FakeRaw
    monkeypatch.setitem(sys.modules, "mooncake._conductor", fake)

    # Re-import per test so the module under test binds this test's fake even
    # if a previous test (or an installed package) already cached it.
    monkeypatch.delitem(sys.modules, "mooncake.conductor", raising=False)
    import mooncake.conductor

    return mooncake.conductor


def test_query_returns_hits_on_success(conductor_module: ModuleType) -> None:
    ConductorClient = conductor_module.ConductorClient
    c = ConductorClient()
    assert c.setup("127.0.0.1:13334") == 0
    result = c.query(model_name="m", block_size=16, token_ids=[1, 2])
    assert result["ret"] == 0
    assert result["hits"]["i1"]["longest_matched"] == 4


def test_context_manager_closes(conductor_module: ModuleType) -> None:
    ConductorClient = conductor_module.ConductorClient
    with ConductorClient() as c:
        c.setup("127.0.0.1:13334")
    assert c._raw.closed


def test_register_and_list_memcache_publisher(conductor_module: ModuleType) -> None:
    ConductorClient = conductor_module.ConductorClient
    with ConductorClient() as c:
        assert c.setup("127.0.0.1:13334") == 0
        cfg = {
            "instance_id": "memcache-pool",
            "endpoint": "tcp://127.0.0.1:7558",
            "publisher_type": "MemCache",
            "model_name": "qwen2.5",
            "block_size": 16,
            "dp_rank": 0,
            "hash_profile": {
                "strategy": "vllm_v1",
                "algorithm": "sha256_cbor",
                "python_hash_seed": "0",
                "index_projection": "low64_be",
            },
        }
        assert c.register(cfg) == 0
        listed = c.list_services()
        assert listed["ret"] == 0
        assert listed["count"] == 1
        assert listed["services"][0]["Type"] == "MemCache"


@pytest.fixture
def package_without_native(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    pkg = ModuleType("mooncake")
    pkg.__path__ = [str(PACKAGE_ROOT), str(tmp_path)]
    pkg.__package__ = "mooncake"
    monkeypatch.setitem(sys.modules, "mooncake", pkg)
    monkeypatch.delitem(sys.modules, "mooncake._conductor", raising=False)
    monkeypatch.delitem(sys.modules, "mooncake.conductor", raising=False)
    return tmp_path


def test_missing_native_extension_has_actionable_error(package_without_native) -> None:
    with pytest.raises(ImportError, match="does not include Conductor support") as info:
        import_module("mooncake.conductor")
    assert "WITH_CONDUCTOR=ON" in str(info.value)
    assert isinstance(info.value.__cause__, ModuleNotFoundError)
    assert info.value.__cause__.name == "mooncake._conductor"


@pytest.mark.parametrize(
    "native_source, error_type, message",
    [
        (
            'raise ImportError("libasio.so: cannot open shared object file")',
            ImportError,
            "libasio.so: cannot open shared object file",
        ),
        (
            'raise ModuleNotFoundError("native dependency missing", name="dependency")',
            ModuleNotFoundError,
            "native dependency missing",
        ),
    ],
)
def test_native_loading_errors_are_preserved(
    package_without_native: Path, native_source: str, error_type: type, message: str
) -> None:
    (package_without_native / "_conductor.py").write_text(native_source)
    with pytest.raises(error_type) as info:
        import_module("mooncake.conductor")
    assert str(info.value) == message
