"""Single-buffer PUT from registered CUDA memory to local and remote DRAM replicas."""

import ctypes
import os
import socket
import time
import uuid

import pytest


@pytest.mark.parametrize(
    "backend",
    [os.environ["MC_STORE_RS_TRANSPORT_BACKEND"]]
    if os.getenv("MC_STORE_RS_TRANSPORT_BACKEND")
    else ["classic_te", "tent"],
)
@pytest.mark.parametrize("remote", [False, True], ids=["local", "remote"])
def test_registered_cuda_put(backend, remote, caplog):
    url = os.getenv("MC_TEST_REDIS_URL")
    if not url:
        pytest.skip("requires an isolated Redis instance")
    torch = pytest.importorskip("torch")
    pytest.importorskip("mooncake._store_rs")
    if not torch.cuda.is_available():
        pytest.skip("requires CUDA")
    from mooncake.store.rs.store import MooncakeDistributedStore, metrics_text

    def missing_checksums():
        prefix = 'mooncake_store_put_missing_checksum_total{tenant="default"} '
        lines = metrics_text().splitlines()
        sample = next(line for line in lines if line.startswith(prefix))
        return int(sample.split()[-1])

    keyspace = "cuda-put-" + uuid.uuid4().hex

    def client(name, storage_bytes):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            address = f"127.0.0.1:{sock.getsockname()[1]}"
        client = MooncakeDistributedStore()
        assert (
            client.setup(
                address,
                url if backend == "tent" else "P2PHANDSHAKE",
                storage_bytes,
                8 << 20,
                os.getenv("MOONCAKE_PROTOCOL", "tcp"),
                os.getenv("MC_STORE_RS_RDMA_DEVICES", ""),
                url,
                stable_id=name,
                keyspace=keyspace,
                transport_backend=backend,
                routed_writes=not storage_bytes,
            )
            == 0
        )
        return client

    owner = store = client("owner", 32 << 20)
    try:
        if remote:
            assert owner.put("ready", b"yes") == 0
            store = client("writer", 0)
            deadline = time.monotonic() + 15
            while store.batch_is_exist(["ready"]) != [1]:
                assert time.monotonic() < deadline
                time.sleep(0.1)

        host = ctypes.create_string_buffer(b"host")
        hp = ctypes.addressof(host)
        assert store.register_buffer(hp, len(host)) == 0
        # The whole allocation is larger than the writer's 8 MiB scratch.
        size = 9 << 20
        pool = torch.empty(size, dtype=torch.uint8, device="cuda")
        ptr = pool.data_ptr()
        if os.getenv("MC_TEST_STORE_RS_CPU_ONLY") == "1":
            assert store.register_buffer(ptr, size) < 0
            assert "USE_CUDA=ON" in caplog.text
            assert store.batch_put_from(["cpu", "gpu"], [hp, ptr], [4, 4]) == [0, -1]
            assert owner.get("cpu") == b"host"
            assert not owner.is_exist("gpu")
            assert store.unregister_buffer(hp) == 0
            return
        assert store.register_buffer(ptr, size) == 0
        stream = torch.cuda.Stream()
        stream.wait_stream(torch.cuda.current_stream())
        with torch.cuda.stream(stream):
            pool.fill_(37)
            pool[:32].copy_(torch.arange(32, device="cuda", dtype=torch.uint8))
        stream.synchronize()
        before = missing_checksums()
        assert store.put_from("one", ptr + 3, 5) == 0
        assert missing_checksums() - before == (1 if remote else 0)
        assert store.batch_put_from(
            ["cpu", "past-end", "gpu", "large"],
            [hp, ptr + size - 1, ptr + 26, ptr],
            [4, 2, 6, size],
        ) == [0, -1, 0, 0]
        # Count only the three published keys, including the registered host source.
        assert missing_checksums() - before == (4 if remote else 0)
        # Only the first occurrence of a new key can publish.
        assert store.batch_put_from(
            ["gpu", "new", "new"], [ptr, ptr + 8, ptr + 12], [6, 4, 4]
        ) == [-1, 0, -1]
        assert missing_checksums() - before == (5 if remote else 0)
        assert store.unregister_buffer(ptr) == 0
        assert store.unregister_buffer(hp) == 0
        pool.zero_()
        assert owner.get("one") == bytes(range(3, 8))
        assert owner.get("gpu") == bytes(range(26, 32))
        assert owner.get("new") == bytes(range(8, 12))
        assert owner.get("large") == bytes(range(32)) + bytes([37]) * (size - 32)
        assert owner.get("cpu") == b"host"
        assert not owner.is_exist("past-end")
        assert store.query_route("gpu")["replicas"][0]["owner"].startswith("owner:")
        assert store.batch_put_from(["removed"], [ptr], [1]) == [-1]
        shifted = ptr + 4096
        assert store.register_buffer(shifted, 65536) == 0
        pool[4096:4100].fill_(91)
        torch.cuda.current_stream().synchronize()
        assert store.put_from("shifted", shifted, 4) == 0
        assert owner.get("shifted") == bytes([91]) * 4
        assert store.unregister_buffer(shifted) == 0
    finally:
        if store is not owner:
            store.close()
        owner.close()
