from __future__ import annotations

import asyncio
import importlib.util
import logging
import math
import sys
import time
import types
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import pytest

_MODULE_PATH = (
    Path(__file__).resolve().parents[1] / "mooncake" / "mooncake_connector_v1.py"
)


def _make_vllm_stubs() -> dict[str, types.ModuleType]:
    class _Base:
        def __init__(self, *args, **kwargs):
            pass

    class _SupportsHMA:
        pass

    class _RequestStatus:
        FINISHED_LENGTH_CAPPED = "finished_length_capped"

    vllm_pkg = types.ModuleType("vllm")
    vllm_pkg.__path__ = []  # type: ignore[attr-defined]
    mods: dict[str, types.ModuleType] = {"vllm": vllm_pkg}

    def add_mod(name: str, **attrs: object) -> types.ModuleType:
        mod = types.ModuleType(name)
        mod.__path__ = []  # type: ignore[attr-defined]
        for k, v in attrs.items():
            setattr(mod, k, v)
        mods[name] = mod
        return mod

    add_mod("vllm.attention")
    add_mod("vllm.attention.selector", get_attn_backend=lambda *a, **kw: None)
    add_mod("vllm.config", VllmConfig=object)
    add_mod("vllm.distributed")
    add_mod("vllm.distributed.kv_transfer")
    add_mod("vllm.distributed.kv_transfer.kv_connector")
    add_mod("vllm.distributed.kv_transfer.kv_connector.v1")
    add_mod(
        "vllm.distributed.kv_transfer.kv_connector.v1.base",
        KVConnectorBase_V1=_Base,
        KVConnectorMetadata=_Base,
        KVConnectorRole=object,
        SupportsHMA=_SupportsHMA,
    )
    add_mod(
        "vllm.distributed.parallel_state",
        get_tensor_model_parallel_rank=lambda: 0,
        get_tp_group=lambda: None,
    )
    add_mod("vllm.forward_context", ForwardContext=object)
    add_mod("vllm.logger", init_logger=logging.getLogger)
    add_mod(
        "vllm.utils",
        get_ip=lambda: "127.0.0.1",
        make_zmq_path=lambda proto, host, port: f"{proto}://{host}:{port}",
        make_zmq_socket=lambda *a, **kw: None,
    )
    add_mod("vllm.v1")
    add_mod("vllm.v1.attention")
    add_mod("vllm.v1.attention.backends")
    add_mod(
        "vllm.v1.attention.backends.utils",
        get_kv_cache_layout=lambda: "NHD",
    )
    add_mod("vllm.v1.core")
    add_mod("vllm.v1.core.sched")
    add_mod("vllm.v1.core.sched.output", SchedulerOutput=object)
    add_mod("vllm.v1.request", RequestStatus=_RequestStatus)
    return mods


def _load_connector_module():
    stubs: dict[str, types.ModuleType] = {}
    if importlib.util.find_spec("vllm") is None:
        stubs.update(_make_vllm_stubs())

    if importlib.util.find_spec("zmq") is not None:
        import zmq
        import zmq.asyncio  # noqa: F401 - populates zmq.asyncio attribute
    else:
        zmq_mod = types.ModuleType("zmq")
        zmq_async = types.ModuleType("zmq.asyncio")
        zmq_async.Socket = object  # type: ignore[attr-defined]
        zmq_async.Context = object  # type: ignore[attr-defined]
        zmq_mod.asyncio = zmq_async  # type: ignore[attr-defined]
        stubs["zmq"] = zmq_mod
        stubs["zmq.asyncio"] = zmq_async

    if importlib.util.find_spec("msgspec") is None:
        msgspec_mod = types.ModuleType("msgspec")

        class _Struct:
            def __init_subclass__(cls, **kwargs: object) -> None:
                # Accept msgspec's class options without emulating serialization.
                super().__init_subclass__()

            def __init__(self, **kwargs: object) -> None:
                for k, v in kwargs.items():
                    setattr(self, k, v)

        msgspec_mod.Struct = _Struct  # type: ignore[attr-defined]
        msgspec_msgpack = types.ModuleType("msgspec.msgpack")
        msgspec_msgpack.Encoder = object  # type: ignore[attr-defined]
        msgspec_msgpack.Decoder = object  # type: ignore[attr-defined]
        msgspec_mod.msgpack = msgspec_msgpack  # type: ignore[attr-defined]
        stubs["msgspec"] = msgspec_mod
        stubs["msgspec.msgpack"] = msgspec_msgpack

    if importlib.util.find_spec("torch") is None:
        torch_mod = types.ModuleType("torch")
        torch_mod.Tensor = object  # type: ignore[attr-defined]
        stubs["torch"] = torch_mod

    if not stubs:
        import mooncake.mooncake_connector_v1 as mod

        return mod

    spec = importlib.util.spec_from_file_location(
        "_mooncake_connector_v1_under_test", _MODULE_PATH
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    with patch.dict(sys.modules, stubs):
        spec.loader.exec_module(mod)
    return mod


mc = _load_connector_module()


def _make_worker() -> object:
    worker = mc.MooncakeConnectorWorker.__new__(mc.MooncakeConnectorWorker)
    worker.kv_role = "kv_producer"
    worker.async_zmq_ctx = types.SimpleNamespace(term=lambda: None)
    worker.reqs_need_send = {}
    worker.finished_sending_reqs = set()
    worker.kv_caches_base_addr = [0x1000]
    worker.block_len = 64
    worker.sender_loop = asyncio.new_event_loop()
    worker._sender_executor = ThreadPoolExecutor(max_workers=1)
    return worker


def test_record_send_reqs_creates_meta_when_nonempty_blocks_arrive_first() -> None:
    """Same-step allocate + finish skips the empty pre-alloc metadata batch."""
    worker = _make_worker()
    loop = worker.sender_loop
    try:

        async def _run() -> None:
            meta = mc.MooncakeConnectorMetadata()
            meta.reqs_to_send["req-same-step"] = [1, 2, 3]
            meta.reqs_to_send["req-waiting-alloc"] = []

            await worker.record_send_reqs(meta)

        loop.run_until_complete(_run())

        created = worker.reqs_need_send["req-same-step"]
        assert created.local_block_ids == [1, 2, 3]
        assert created.ready.is_set()
        assert math.isfinite(created.expire_time)

        waiting = worker.reqs_need_send["req-waiting-alloc"]
        assert waiting.local_block_ids == []
        assert not waiting.ready.is_set()
        assert waiting.expire_time == float("inf")
    finally:
        worker._sender_executor.shutdown(wait=True)
        loop.close()


def test_record_send_reqs_updates_existing_waiting_entry() -> None:
    """Two-step lifecycle: empty alloc entry followed by finished block IDs."""
    worker = _make_worker()
    loop = worker.sender_loop
    try:

        async def _run() -> None:
            first = mc.MooncakeConnectorMetadata()
            first.reqs_to_send["req-1"] = []
            await worker.record_send_reqs(first)
            assert not worker.reqs_need_send["req-1"].ready.is_set()

            second = mc.MooncakeConnectorMetadata()
            second.reqs_to_send["req-1"] = [4, 5]
            await worker.record_send_reqs(second)

        loop.run_until_complete(_run())

        updated = worker.reqs_need_send["req-1"]
        assert updated.local_block_ids == [4, 5]
        assert updated.ready.is_set()
        assert math.isfinite(updated.expire_time)
    finally:
        worker._sender_executor.shutdown(wait=True)
        loop.close()


def test_send_kv_to_decode_restores_finite_expiration_on_transfer_failure() -> None:
    """Failed batch write must not leave producer blocks pinned with inf TTL."""
    worker = _make_worker()
    loop = worker.sender_loop
    worker._send_blocks = lambda *args, **kwargs: -1
    try:

        async def _run() -> tuple[float, set[str]]:
            ready = asyncio.Event()
            ready.set()
            worker.reqs_need_send["req-fail"] = mc.SendBlockMeta(
                local_block_ids=[0, 1],
                ready=ready,
                expire_time=10.0,
            )
            agent_meta = mc.MooncakeAgentMetadata(
                remote_hostname="127.0.0.1",
                remote_port=5000,
                request_ids=["req-fail"],
                kv_caches_base_addr=[0x2000],
                block_ids=[[0, 1]],
            )
            with pytest.raises(RuntimeError, match="batch_transfer_sync_write"):
                await worker.send_kv_to_decode(agent_meta)

            restored_expire = worker.reqs_need_send["req-fail"].expire_time
            assert math.isfinite(restored_expire)
            finished = await worker.fetch_finished_sending_reqs()
            return restored_expire, finished

        _expire, finished = loop.run_until_complete(_run())
        assert finished == {"req-fail"}
        assert "req-fail" not in worker.reqs_need_send
    finally:
        worker._sender_executor.shutdown(wait=True)
        loop.close()


def test_send_kv_to_decode_restores_fallback_expiration_when_started_waiting(
) -> None:
    """Waiting-entry inf deadline falls back to a fresh TTL if send fails."""
    worker = _make_worker()
    loop = worker.sender_loop
    worker._send_blocks = lambda *args, **kwargs: -1
    try:

        async def _run() -> tuple[float, float, float, set[str]]:
            worker.reqs_need_send["req-waiting-fail"] = mc.SendBlockMeta(
                local_block_ids=[],
                ready=asyncio.Event(),
                expire_time=float("inf"),
            )
            agent_meta = mc.MooncakeAgentMetadata(
                remote_hostname="127.0.0.1",
                remote_port=5000,
                request_ids=["req-waiting-fail"],
                kv_caches_base_addr=[0x2000],
                block_ids=[[0, 1]],
            )

            async def _finish_waiting_entry() -> None:
                await asyncio.sleep(0)
                meta = mc.MooncakeConnectorMetadata()
                meta.reqs_to_send["req-waiting-fail"] = [0, 1]
                await worker.record_send_reqs(meta)

            updater = asyncio.create_task(_finish_waiting_entry())
            before = time.perf_counter()
            with pytest.raises(RuntimeError, match="batch_transfer_sync_write"):
                await worker.send_kv_to_decode(agent_meta)
            after = time.perf_counter()
            await updater

            restored_expire = worker.reqs_need_send["req-waiting-fail"].expire_time
            finished = await worker.fetch_finished_sending_reqs()
            return before, after, restored_expire, finished

        before, after, restored_expire, finished = loop.run_until_complete(_run())
        assert math.isfinite(restored_expire)
        timeout = mc.VLLM_MOONCAKE_ABORT_REQUEST_TIMEOUT
        assert before + timeout - 1.0 <= restored_expire <= after + timeout + 1.0
        assert finished == set()
        assert "req-waiting-fail" in worker.reqs_need_send
    finally:
        worker._sender_executor.shutdown(wait=True)
        loop.close()


def test_send_kv_to_decode_succeeds_and_frees_request() -> None:
    """Happy path removes sent request IDs and records them as finished."""
    worker = _make_worker()
    loop = worker.sender_loop
    worker._send_blocks = lambda *args, **kwargs: 0
    try:

        async def _run() -> set[str]:
            ready = asyncio.Event()
            ready.set()
            worker.reqs_need_send["req-pass"] = mc.SendBlockMeta(
                local_block_ids=[0, 1],
                ready=ready,
                expire_time=100.0,
            )
            agent_meta = mc.MooncakeAgentMetadata(
                remote_hostname="127.0.0.1",
                remote_port=5000,
                request_ids=["req-pass"],
                kv_caches_base_addr=[0x2000],
                block_ids=[[0, 1]],
            )
            await worker.send_kv_to_decode(agent_meta)
            assert "req-pass" not in worker.reqs_need_send
            return await worker.fetch_finished_sending_reqs()

        finished = loop.run_until_complete(_run())
        assert finished == {"req-pass"}
    finally:
        worker._sender_executor.shutdown(wait=True)
        loop.close()
