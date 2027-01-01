from __future__ import annotations

import asyncio
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
import importlib
from pathlib import Path
import sys
import threading
from types import ModuleType

import pytest


REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PYTHON_ROOT = REPOSITORY_ROOT / "python"
CANONICAL_MODULE = PYTHON_ROOT / "mooncake" / "async_store.py"
_MISSING = object()


class MockMooncakeDistributedStore:
    def __init__(self) -> None:
        self.calls: list[tuple[str, bytes, int, int]] = []
        self.non_callable = 42

    def put(self, key: str, value: bytes, *, ttl: int = 0) -> tuple[str, int]:
        self.calls.append((key, value, ttl, threading.get_ident()))
        return key, ttl


@pytest.fixture()
def async_store_module() -> Iterator[ModuleType]:
    module_names = (
        "mooncake",
        "mooncake.async_store",
        "mooncake.store",
    )
    saved_modules = {name: sys.modules.get(name, _MISSING) for name in module_names}
    for name in module_names:
        sys.modules.pop(name, None)

    package = ModuleType("mooncake")
    package.__path__ = [str(PYTHON_ROOT / "mooncake")]
    store = ModuleType("mooncake.store")
    store.MooncakeDistributedStore = MockMooncakeDistributedStore
    sys.modules["mooncake"] = package
    sys.modules["mooncake.store"] = store

    try:
        yield importlib.import_module("mooncake.async_store")
    finally:
        for name in module_names:
            sys.modules.pop(name, None)
            saved = saved_modules[name]
            if saved is not _MISSING:
                sys.modules[name] = saved


def test_source_tree_import_uses_canonical_module(
    async_store_module: ModuleType,
) -> None:
    assert Path(async_store_module.__file__).resolve() == CANONICAL_MODULE
    assert (
        async_store_module.MooncakeDistributedStoreAsync.__module__
        == "mooncake.async_store"
    )


def test_async_wrapper_forwards_arguments_and_is_cached(
    async_store_module: ModuleType,
) -> None:
    store = async_store_module.MooncakeDistributedStoreAsync()
    calling_thread = threading.get_ident()

    async_put = store.async_put
    assert async_put is store.async_put
    assert async_put.__name__ == "put"
    assert asyncio.run(async_put("key", b"value", ttl=7)) == ("key", 7)
    assert store.calls[0][:3] == ("key", b"value", 7)
    assert store.calls[0][3] != calling_thread


def test_async_wrapper_rejects_invalid_attributes(
    async_store_module: ModuleType,
) -> None:
    store = async_store_module.MooncakeDistributedStoreAsync()

    with pytest.raises(AttributeError, match="has no attribute 'missing'"):
        getattr(store, "missing")
    with pytest.raises(AttributeError, match="nor 'missing'"):
        getattr(store, "async_missing")
    with pytest.raises(AttributeError, match="'non_callable' is not callable"):
        getattr(store, "async_non_callable")


@pytest.mark.parametrize(
    "method, fail",
    [
        ("get_into", False),
        ("get_into", True),
        ("get_into_ranges_from_snapshot", False),
        ("batch_get_tensor_into_cuda", False),
        ("get_tensor_with_tp_into", False),
        ("get_tensor", False),
        ("put_tensor_from", False),
        ("batch_put_tensor_with_tp_from", False),
        ("batch_piece_put", False),
        ("upsert_from", False),
        ("batch_upsert_tensor_from", False),
    ],
)
def test_cancel_waits_for_running_buffer_call(async_store_module, method, fail):
    async def run():
        loop = asyncio.get_running_loop()
        started = asyncio.Event()
        release = threading.Event()
        finished = threading.Event()

        def transfer(*args, **kwargs):
            loop.call_soon_threadsafe(started.set)
            assert release.wait(5)
            finished.set()
            if fail:
                raise RuntimeError("transfer failed")
            return 3

        store = async_store_module.MooncakeDistributedStoreAsync()
        setattr(store, method, transfer)
        call = getattr(store, "async_" + method)
        kwargs = {"tensor": object()} if method == "get_tensor" else {}
        task = asyncio.create_task(call("key", **kwargs))
        try:
            await asyncio.wait_for(started.wait(), 5)
            for _ in range(2):
                task.cancel()
                await asyncio.sleep(0)
                assert not task.done()
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError) as exc:
            await task
        if fail:
            assert isinstance(exc.value.__cause__, RuntimeError)
        assert finished.is_set()

    asyncio.run(run())


def test_cancel_skips_queued_buffer_write(async_store_module):
    async def run():
        loop = asyncio.get_running_loop()
        loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
        release = threading.Event()
        blocker = loop.run_in_executor(None, release.wait, 5)
        store = async_store_module.MooncakeDistributedStoreAsync()
        store.put_from = lambda key, buffer, size: store.put(key, buffer[:size])
        task = asyncio.create_task(store.async_put_from("key", b"value", 5))
        try:
            await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert not blocker.done()
        finally:
            release.set()
        await loop.run_in_executor(None, lambda: None)
        assert store.calls == []

    asyncio.run(run())
