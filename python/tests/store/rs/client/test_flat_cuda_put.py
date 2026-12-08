"""Write registered CUDA source ranges to DRAM through the public Store API."""

import os
import socket
import time
import uuid
from contextlib import ExitStack, contextmanager

import pytest


@contextmanager
def cuda_stores():
    url = os.getenv("MC_TEST_REDIS_URL")
    if not url:
        pytest.skip("set MC_TEST_REDIS_URL to an isolated Redis instance")
    torch = pytest.importorskip("torch")
    pytest.importorskip("mooncake._store_rs")
    if not torch.cuda.is_available():
        pytest.skip("requires CUDA source buffers")
    from mooncake.store.rs.store import MooncakeDistributedStore

    backend = os.getenv("MC_STORE_RS_TRANSPORT_BACKEND", "classic_te")
    scope = "whole-put-" + uuid.uuid4().hex
    with ExitStack() as cleanup:

        def client(role, storage_bytes):
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]
            store = MooncakeDistributedStore()
            assert (
                store.setup(
                    f"127.0.0.1:{port}",
                    url if backend == "tent" else "P2PHANDSHAKE",
                    storage_bytes,
                    8 << 20,
                    os.getenv("MOONCAKE_PROTOCOL", "tcp"),
                    os.getenv("MC_STORE_RS_RDMA_DEVICES", ""),
                    url,
                    stable_id=role,
                    keyspace=scope,
                    local_segment_name=f"{role}-segment",
                    transport_backend=backend,
                    routed_writes=not storage_bytes,
                    labels={
                        "storage": str(bool(storage_bytes)).lower(),
                        "route": str(bool(storage_bytes)).lower(),
                    },
                )
                == 0
            )
            cleanup.callback(store.close)
            return store

        owner = client("owner", 32 << 20)
        assert owner.put("ready", b"yes") == 0
        writer = client("writer", 0)
        deadline = time.monotonic() + 15
        while writer.batch_is_exist(["ready"]) != [1]:
            assert time.monotonic() < deadline, "storage owner did not become visible"
            time.sleep(0.1)

        yield torch, owner, writer, client, cleanup


@pytest.mark.parametrize("fanout", ["1", "2"])
def test_flat_cuda_put_to_remote_owner(monkeypatch, fanout):
    monkeypatch.setenv("MC_STORE_RS_PY_BATCH_PUT_FROM_FANOUT", fanout)
    with cuda_stores() as (torch, owner, writer, client, cleanup):
        from mooncake.store.rs.store import ReplicateConfig

        data = aligned_cuda_pool(torch, 32)
        ptr = data.data_ptr()
        assert writer.register_buffer(ptr, data.numel()) == 0
        cleanup.callback(writer.unregister_buffer, ptr)
        producer = torch.cuda.Stream()
        producer.wait_stream(torch.cuda.current_stream())
        with torch.cuda.stream(producer):
            data.copy_(torch.arange(data.numel(), dtype=torch.uint8, device="cuda"))

        results = writer.batch_put_from(
            ["page-a", "bad-page", "page-b"],
            [ptr + 2, ptr + 31, ptr + 16],
            [5, 2, 3],
            ReplicateConfig(),
        )
        assert results[0] == results[2] == 0 and results[1] < 0
        assert owner.batch_is_exist(["page-a", "bad-page", "page-b"]) == [1, 0, 1]
        assert owner.get("page-a") == bytes(range(2, 7))
        assert owner.get("page-b") == bytes(range(16, 19))
        assert writer.query_route("page-a")["replicas"][0]["owner"].startswith("owner:")
        assert writer.batch_put_from(["repeat", "repeat"], [ptr, ptr + 7], [1, 1]) == [
            0,
            0,
        ]
        # Parallel shards may race to create the key. A later call preserves the winner.
        first = owner.get("repeat")
        assert first in (bytes([0]), bytes([7]))
        if fanout == "1":
            assert first == bytes([0])
        assert writer.batch_put_from(["repeat"], [ptr + 15], [1]) == [0]
        assert owner.get("repeat") == first

        # The owner itself places the CUDA source into its final local DRAM replica.
        local = aligned_cuda_pool(torch, data.numel())
        local.copy_(data)
        local_ptr = local.data_ptr()
        assert owner.register_buffer(local_ptr, local.numel()) == 0
        cleanup.callback(owner.unregister_buffer, local_ptr)
        assert owner.batch_put_from(["local-page"], [local_ptr + 9], [4]) == [0]
        assert owner.get("local-page") == bytes(range(9, 13))

        peer = client("peer", 32 << 20)
        assert peer.put("peer-ready", b"yes") == 0
        deadline = time.monotonic() + 15
        while owner.batch_is_exist(["peer-ready"]) != [1]:
            assert time.monotonic() < deadline, "second owner did not become visible"
            time.sleep(0.1)
        status = owner.batch_put_from(
            ["mixed-page"], [local_ptr + 3], [9], ReplicateConfig(replica_num=2)
        )
        assert status == [0]
        replicas = owner.query_route("mixed-page")["replicas"]
        assert {r["owner"].split(":")[0] for r in replicas} == {"owner", "peer"}
        assert owner.get("mixed-page") == peer.get("mixed-page") == bytes(range(3, 12))

        unaligned = aligned_cuda_pool(torch, 8192)[4096:4128]
        unaligned.copy_(local)
        addr = unaligned.data_ptr()
        assert owner.register_buffer(addr, unaligned.numel()) == 0
        cleanup.callback(owner.unregister_buffer, addr)
        assert owner.batch_put_from(
            ["mixed-unaligned"], [addr], [4], ReplicateConfig(replica_num=2)
        ) == [-1]
        assert not owner.is_exist("mixed-unaligned")
        assert not peer.is_exist("mixed-unaligned")


def aligned_cuda_pool(torch, size):
    alignment = 2 << 20
    allocation = torch.empty(size + alignment, dtype=torch.uint8, device="cuda")
    offset = -allocation.data_ptr() % alignment
    return allocation.narrow(0, offset, size)
