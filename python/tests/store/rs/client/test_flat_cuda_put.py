"""Write registered CUDA source ranges to DRAM through the public Store API."""

import ctypes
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


def test_multi_buffer_put_assembles_each_page_in_caller_order():
    with cuda_stores() as (torch, owner, writer, _, cleanup):
        from mooncake.store.rs.store import ReplicateConfig

        data = aligned_cuda_pool(torch, 32)
        data.copy_(torch.arange(32, dtype=torch.uint8, device="cuda"))
        ptr = data.data_ptr()
        assert writer.register_buffer(ptr, data.numel()) == 0
        cleanup.callback(writer.unregister_buffer, ptr)
        header = ctypes.create_string_buffer(b"KV")
        assert writer.put_from("scalar-cuda", ptr + 4, 2) == 0
        assert owner.get("scalar-cuda") == bytes([4, 5])
        unregistered = torch.zeros(2, dtype=torch.uint8, device="cuda")
        statuses = writer.batch_put_from_multi_buffers(
            ["three", "host", "mixed"],
            [
                [ptr + 21, ptr + 4, ptr],
                [ctypes.addressof(header)],
                [ptr + 3, ctypes.addressof(header), 0, ptr + 3],
            ],
            [[3, 7, 2], [2], [2, 2, 0, 2]],
            ReplicateConfig(),
        )
        assert statuses == [0, 0, 0]
        for key, address in [
            ("out-of-range", ptr + 31),
            ("unregistered", unregistered.data_ptr()),
        ]:
            # A host prefix can already be published before the CUDA row fails.
            keys = [f"prefix-{key}", key, f"suffix-{key}"]
            assert (
                writer.batch_put_from_multi_buffers(
                    keys,
                    [[ctypes.addressof(header)], [address], [ptr]],
                    [[2], [2], [1]],
                )
                == [-1] * 3
            )
            assert owner.get(keys[0]) == b"KV"
            assert owner.batch_is_exist(keys[1:]) == [0, 0]
        assert owner.get("host") == b"KV"
        data.zero_()
        assert owner.get("three") == bytes([21, 22, 23, 4, 5, 6, 7, 8, 9, 10, 0, 1])
        assert owner.get("mixed") == bytes([3, 4]) + b"KV" + bytes([3, 4])
        assert owner.batch_is_exist(["out-of-range", "unregistered"]) == [0, 0]
        hp = ctypes.addressof(header)
        assert writer.register_buffer(hp, ctypes.sizeof(header)) == 0
        try:
            assert writer.put_from("scalar-host", hp, 2) == 0
            assert owner.get("scalar-host") == b"KV"
        finally:
            writer.unregister_buffer(hp)


def test_bytes_and_raw_multi_buffer_put_share_ordered_host_gather():
    with cuda_stores() as (_, owner, writer, _, _cleanup):
        assert (
            writer.batch_put_from_multi_buffers([("bytes", [b"ab", b"", b"cde"])]) == 0
        )
        data = ctypes.create_string_buffer(b"cdeab")
        p = ctypes.addressof(data)
        assert writer.batch_put_from_multi_buffers(
            ["bad-shape", "raw"], [[p], [p + 3, 0, p]], [[], [2, 0, 3]]
        ) == [-1, -1]
        assert owner.batch_is_exist(["bad-shape", "raw"]) == [0, 0]
        assert writer.batch_put_from_multi_buffers(
            ["raw"], [[p + 3, 0, p]], [[2, 0, 3]]
        ) == [0]
        assert writer.batch_put_from_multi_buffers([("bytes", [b"new"])]) == 0
        assert writer.batch_put_from_multi_buffers(
            ["raw", "raw"], [[p], [p + 1]], [[1], [1]]
        ) == [0, 0]
        assert owner.get("bytes") == b"new"
        assert owner.get("raw") == b"d"


def test_batched_scatter_preserves_order_and_reports_group_failure():
    with cuda_stores() as (torch, owner, writer, client_factory, cleanup):
        pool = aligned_cuda_pool(torch, 251)
        pool.copy_(torch.arange(251, device="cuda", dtype=torch.uint8))
        base = pool.data_ptr()
        assert writer.register_buffer(base, pool.numel()) == 0
        cleanup.callback(writer.unregister_buffer, base)

        keys = [f"regular-{i}" for i in range(16)]
        offsets = [(i * 3, 120 + i * 7) for i in range(16)]
        spans = [[base + a, base + b] for a, b in offsets]
        sizes = [[2, 4]] * len(keys)
        assert writer.batch_put_from_multi_buffers(keys, spans, sizes) == [0] * 16

        # Irregular pitch and a duplicate across the group boundary.
        mixed = [f"other-{i}" for i in range(16)]
        mixed[-1] = mixed[0]
        spans[3], spans[4] = spans[4], spans[3]
        invalid = list(spans)
        invalid[6] = [base, base + pool.numel() - 1]
        assert writer.batch_put_from_multi_buffers(mixed, invalid, sizes) == [-1] * 16
        assert owner.batch_is_exist(mixed) == [0] * 16
        status = writer.batch_put_from_multi_buffers(mixed, spans, sizes)
        assert status == [0] * 16
        pool.zero_()
        for i, (a, b) in enumerate(offsets):
            expected = bytes([a, a + 1, b, b + 1, b + 2, b + 3])
            assert owner.get(keys[i]) == expected
            if i != 0:
                j = {3: 4, 4: 3}.get(i, i)
                assert owner.get(mixed[j]) == expected

        pool.copy_(torch.arange(pool.numel(), dtype=torch.uint8, device="cuda"))
        assert writer.batch_put_from_multi_buffers(
            [mixed[0], mixed[0]], [spans[1], spans[2]], [sizes[1], sizes[2]]
        ) == [0, 0]
        assert owner.get(mixed[0]) == owner.get(keys[2])

        from mooncake.store.rs.store import ReplicateConfig

        peer = client_factory("scatter-peer", 32 << 20)
        assert peer.put("scatter-peer-ready", b"ok") == 0
        deadline = time.monotonic() + 15
        while owner.batch_is_exist(["scatter-peer-ready"]) != [1]:
            assert time.monotonic() < deadline
            time.sleep(0.1)
        assert owner.register_buffer(base, pool.numel()) == 0
        cleanup.callback(owner.unregister_buffer, base)
        both = [f"both-{i}" for i in range(8)]
        assert (
            owner.batch_put_from_multi_buffers(
                both,
                [[base + a, base + b] for a, b in offsets[:8]],
                sizes[:8],
                ReplicateConfig(replica_num=2),
            )
            == [0] * 8
        )
        pool.zero_()
        for key, (a, b) in zip(both, offsets):
            assert len(owner.query_route(key)["replicas"]) == 2
            assert (
                owner.get(key)
                == peer.get(key)
                == bytes([a, a + 1, b, b + 1, b + 2, b + 3])
            )


def test_scatter_rejects_unaligned_remote_pool_but_allows_local_copy():
    with cuda_stores() as (torch, owner, writer, _, cleanup):
        pool = aligned_cuda_pool(torch, 8192)
        pool.fill_(91)
        base = pool.data_ptr()
        for client in (owner, writer):
            assert client.register_buffer(base + 4096, 32) == 0
            cleanup.callback(client.unregister_buffer, base + 4096)
        assert writer.register_buffer(base, 32) == 0
        cleanup.callback(writer.unregister_buffer, base)
        keys = ["aligned", "unaligned", "aligned-again"]
        spans = [[base + 2], [base + 4097], [base + 7]]
        codes = writer.batch_put_from_multi_buffers(keys, spans, [[2], [2], [2]])
        assert codes == [-1] * 3
        assert owner.batch_is_exist(keys) == [0] * 3
        assert writer.batch_put_from_multi_buffers(["aligned"], [spans[0]], [[2]]) == [
            0
        ]
        assert owner.get("aligned") == bytes([91]) * 2
        assert owner.batch_put_from_multi_buffers(
            ["local"], [[base + 4097]], [[3]]
        ) == [0]
        assert owner.get("local") == bytes([91]) * 3
        codes = writer.batch_put_from(
            ["flat-aligned", "flat-unaligned", "flat-aligned-again"],
            [base + 2, base + 4097, base + 7],
            [2, 2, 2],
        )
        assert codes[0] == codes[2] == 0 and codes[1] < 0
        assert not owner.is_exist("flat-unaligned")
        assert (
            owner.get("flat-aligned")
            == owner.get("flat-aligned-again")
            == bytes([91]) * 2
        )
        assert owner.batch_put_from(["flat-local"], [base + 4097], [3]) == [0]
        assert owner.get("flat-local") == bytes([91]) * 3


def test_scatter_remote_page_larger_than_writer_scratch():
    with cuda_stores() as (torch, owner, writer, _, cleanup):
        size = 9 << 20  # The writer has 8 MiB of scratch.
        pool = aligned_cuda_pool(torch, size)
        ptr = pool.data_ptr()
        assert writer.register_buffer(ptr, size) == 0
        cleanup.callback(writer.unregister_buffer, ptr)
        half = size // 2
        pool[:half].fill_(13)
        pool[half:].fill_(27)
        assert writer.batch_put_from_multi_buffers(
            ["large"], [[ptr + half, ptr]], [[half, half]]
        ) == [0]
        pool.zero_()
        assert owner.get("large") == bytes([27]) * half + bytes([13]) * half
