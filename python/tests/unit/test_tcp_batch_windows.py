"""Exercise the installed Python API against a real loopback TCP peer."""

import ctypes
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

engine_module = pytest.importorskip("mooncake.engine")


@pytest.fixture
def tcp_engine(monkeypatch):
    for name, value in {
        "MC_USE_TENT": "0",
        "MC_USE_TEV1": "0",
        "MC_FORCE_TCP": "1",
        "MC_TCP_PROTO": "2",
        "MC_TCP_WINDOWED_SUBMIT": "1",
        "MC_TCP_LANES_PER_PEER": "1",
        "MC_TCP_MAX_QUEUED_TRANSFERS_PER_PEER": "2",
        "MC_TCP_MAX_QUEUED_BYTES_PER_PEER": "128",
    }.items():
        monkeypatch.setenv(name, value)
    engine = engine_module.TransferEngine()
    assert engine.initialize("127.0.0.1:0", "P2PHANDSHAKE", "tcp", "") == 0
    yield engine, f"127.0.0.1:{engine.get_rpc_port()}"


def register(engine, *buffers):
    for buffer in buffers:
        assert engine.register_memory(ctypes.addressof(buffer), len(buffer)) == 0


def unregister(engine, *buffers):
    for buffer in buffers:
        assert engine.unregister_memory(ctypes.addressof(buffer)) == 0


def test_concurrent_batches_split_descriptors_and_read_back(tcp_engine):
    engine, peer = tcp_engine
    callers, descriptors, length = 4, 8, 256
    region = descriptors * length
    source = ctypes.create_string_buffer(
        bytes(i % 251 for i in range(callers * region)), callers * region
    )
    destination = ctypes.create_string_buffer(callers * region)
    readback = ctypes.create_string_buffer(callers * region)
    register(engine, source, destination, readback)
    try:

        def send(caller):
            offsets = [caller * region + i * length for i in range(descriptors)]
            return engine.batch_transfer_sync_write(
                peer,
                [ctypes.addressof(source) + i for i in offsets],
                [ctypes.addressof(destination) + i for i in offsets],
                [length] * descriptors,
            )

        with ThreadPoolExecutor(max_workers=callers) as pool:
            assert list(pool.map(send, range(callers))) == [0] * callers
        assert bytes(destination) == bytes(source)
        assert (
            engine.batch_transfer_sync_read(
                peer,
                [ctypes.addressof(readback)],
                [ctypes.addressof(destination)],
                [len(destination)],
            )
            == 0
        )
        assert bytes(readback) == bytes(source)
    finally:
        unregister(engine, source, destination, readback)


@pytest.mark.parametrize("valid", [True, False])
def test_logical_batch_notifies_once_after_all_windows(tcp_engine, valid):
    engine, peer = tcp_engine
    source = ctypes.create_string_buffer(b"x" * 1024, 1024)
    destination = ctypes.create_string_buffer(1024)
    register(engine, source, destination)
    try:
        notify = engine_module.TransferNotify("request", "complete")
        result = engine.batch_transfer_sync(
            peer,
            [ctypes.addressof(source)],
            [ctypes.addressof(destination) if valid else 1],
            [len(source)],
            engine_module.TransferOpcode.Write,
            notify,
        )
        assert result == (0 if valid else -1)
        notifies = []
        deadline = time.monotonic() + (2 if valid else 0.05)
        while time.monotonic() < deadline and not notifies:
            notifies.extend(engine.get_notifies())
            time.sleep(0.001)
        assert [(n.name, n.msg) for n in notifies] == (
            [("request", "complete")] if valid else []
        )
        if valid:
            assert bytes(destination) == bytes(source)
        assert engine.get_notifies() == []
    finally:
        unregister(engine, source, destination)
