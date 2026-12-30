"""CPU contracts and opt-in multi-process MemFabric Host smoke test."""

import os
import sys
from contextlib import nullcontext
from unittest.mock import Mock

import numpy as np
import pytest

from mooncake.engram import EngramStore, EngramStoreConfig

try:
    from mooncake._engram.remote.memfabric_gva.layout import ShardLayout
except ModuleNotFoundError as exc:
    if exc.name != "mooncake._engram":
        raise
    # In a source checkout the wheel's private package is still named engram.
    import engram
    from engram.remote.memfabric_gva.layout import ShardLayout

    @pytest.fixture(autouse=True)
    def source_package(monkeypatch):
        monkeypatch.setitem(sys.modules, "mooncake._engram", engram)


def specs(rows=11, width=264):
    return {"a": {"num_rows": rows, "row_bytes": width}}


def config(rank, world, url):
    return EngramStoreConfig(
        backend="memfabric_gva",
        assignment="manual",
        group_id="host-smoke",
        group_size=world,
        shard_id=rank,
        node_id=f"host-{rank}",
        model_key="host-test",
        caller_id=0,
        num_callers=1,
        max_lookup_rows=64,
        timeout=45,
        backend_options={"store_url": url, "contribute": rank != 1},
    )


def test_host_config(monkeypatch):
    from dataclasses import replace

    cfg = config(1, 3, "tcp://localhost:18000")
    from mooncake._engram.remote import control

    join = Mock()
    monkeypatch.setattr(control, "Assignment", join)
    assert not cfg.backend_options["contribute"]
    for changes in (
        dict(contribute=1),
        dict(contribute=None),
        dict(unsupported=True),
        dict(store_url="tcp://host"),
    ):
        bad = replace(cfg, backend_options=cfg.backend_options | changes)
        with pytest.raises(ValueError):
            EngramStore(tables=specs(), namespace="test", config=bad)
    join.assert_not_called()


def test_pool_identity(monkeypatch):
    from mooncake._engram.remote import control

    join = Mock()
    monkeypatch.setattr(control, "Assignment", join)
    keys = []
    for rank, port in [(0, 18000), (1, 18000), (1, 18001)]:
        cfg = config(rank, 3, f"tcp://host:{port}")
        with EngramStore(tables=specs(), namespace="test", config=cfg):
            keys.append(join.call_args.args[0].model_key)
    assert keys[0] == keys[1] != keys[2]


def host_group(monkeypatch, rank, *, cpu_tensors=False):
    """Simulate three group members, including a reader at native rank 1."""
    from mooncake._engram.remote import control

    assignment = Mock(group_size=3, shard_id=(rank + 1) % 3)
    monkeypatch.setattr(control, "Assignment", Mock(return_value=assignment))
    exchange = assignment.rendezvous.return_value

    def member(key):
        # Master shard IDs and native ranks need not be in the same order.
        peer = (int(key.split("/")[-1]) - 1) % 3
        identity = exchange.publish.call_args.args[1][0]
        return identity, peer, peer != 1

    exchange.wait.side_effect = member
    sdk = Mock()
    pool = sdk.offload.Offload.return_value
    pool.join.return_value = (rank, [0, 2])
    pool.initialize.return_value = pool.synchronize.return_value = None
    pool.uninitialize.return_value = None
    pool.register_entry_table.return_value = pool.register_memory.return_value = None
    if not cpu_tensors:
        torch = Mock()
        torch.npu.is_current_stream_capturing.return_value = False
        torch.npu.get_device_name.return_value = "Ascend950DT"
        monkeypatch.setitem(sys.modules, "torch", torch)
    monkeypatch.setitem(sys.modules, "torch_npu", Mock())
    monkeypatch.setitem(sys.modules, "memfabric_hybrid", sdk)
    return assignment, sdk.offload, pool


@pytest.mark.parametrize("rank,bounds", [(0, (0, 6)), (1, (0, 0)), (2, (6, 11))])
def test_host_dispatch(monkeypatch, rank, bounds):
    from mooncake._engram.remote import control
    from mooncake._engram.remote.memfabric_gva.backend import MemFabricBackend

    assignment, offload, pool = host_group(monkeypatch, rank)
    storage = np.zeros((7, 264), dtype=np.uint8)

    def allocate(backend, soc):
        if backend.options.contribute:
            backend.storage = storage
        backend.views["a"] = storage

    monkeypatch.setattr(MemFabricBackend, "_allocate", allocate)
    cfg = config(rank, 3, "tcp://host:18000")
    store = EngramStore(tables=specs(), namespace="example", config=cfg)
    control.Assignment.assert_called_once()
    assert store.shard_id == assignment.shard_id
    assert store.get_table_spec("a") == specs()["a"]
    pool.join.assert_not_called()
    with pytest.raises(RuntimeError, match="populate_and_sync"):
        store.lookup(["a"], [[3]], None)
    with pytest.raises(ValueError, match="contribute"):
        store.populate_and_sync({}, table_owners={"a": 0})
    assert store.local_row_range("a") == bounds
    native = offload.OffloadConfig.return_value
    pool.join.assert_called_once_with(native, rank != 1, 45)
    assert native.world_size == 3
    assert native.executor == offload.Executor.AICPU
    assert (native.alloc_size > 0) == (rank != 1)
    with pytest.raises(RuntimeError, match="populate_and_sync"):
        store.lookup(["a"], [[3]], None)
    rows = (
        {"a": np.ones((bounds[1] - bounds[0], 264), dtype=np.uint8)}
        if rank != 1
        else {}
    )
    views = store.populate_and_sync(rows, table_owners=None)
    pool.synchronize.assert_called_once_with("publish", "")
    pool.join.assert_called_once()
    assert storage.sum() == (bounds[1] - bounds[0]) * 264
    assert views["a"] is storage
    with pytest.raises(RuntimeError, match="fresh pool"):
        store.populate_and_sync(rows, table_owners=None)
    with pytest.raises(TypeError):
        views["a"] = object()
    lookup = Mock()
    monkeypatch.setattr(MemFabricBackend, "lookup", lookup)
    store.lookup(["a"], [[3]], None, stream=42)
    lookup.assert_called_once_with(("a",), [[3]], None, 42, (0,))
    pool.synchronize.side_effect = [RuntimeError("peer"), None]
    with pytest.raises(RuntimeError, match="peer"):
        store.close()
    assignment.close.assert_not_called()
    pool.uninitialize.assert_not_called()
    assert views
    store.close()
    assert not views
    pool.uninitialize.assert_called_once()
    assignment.close.assert_called_once()
    with pytest.raises(RuntimeError, match="closed"):
        store.local_row_range("a")


def test_mismatched_group_releases_joined_pool(monkeypatch):
    assignment, _, pool = host_group(monkeypatch, 0)
    exchange = assignment.rendezvous.return_value
    exchange.wait.side_effect = lambda key: ("different-layout", 0, True)
    cfg = config(0, 3, "tcp://host:18000")
    with EngramStore(tables=specs(), namespace="example", config=cfg) as store:
        with pytest.raises(ValueError, match="group or contributor mismatch"):
            store.local_row_range("a")
        pool.initialize.assert_not_called()
        pool.uninitialize.assert_called_once()
    pool.uninitialize.assert_called_once()
    assignment.close.assert_called_once()


def test_reader_lookup_across_tables(monkeypatch):
    """Run the backend on CPU tensors with a simulated NPU queue and gather."""
    torch = pytest.importorskip("torch")
    _, _, pool = host_group(monkeypatch, 1, cpu_tensors=True)
    device = torch.device("cpu")
    npu = Mock()
    npu.is_current_stream_capturing.return_value = False
    npu.get_device_name.return_value = "Ascend950DT"
    npu.current_stream.return_value.npu_stream = 42
    npu.stream.return_value = nullcontext()
    monkeypatch.setattr(torch, "npu", npu, raising=False)
    monkeypatch.setattr(torch, "device", lambda *args: device)

    def gather(dst, ids, count, target):
        assert target == device
        assert count.item() == ids.numel()
        dst.copy_(ids[:, None].expand_as(dst))

    pool.entry_gather.side_effect = gather
    tables = dict(specs(5, 8), b={"num_rows": 2, "row_bytes": 8})
    cfg = config(1, 3, "tcp://host:18000")
    with EngramStore(tables=tables, namespace="example", config=cfg) as store:
        # Reader publishes directly, without first asking for local row ranges.
        views = store.populate_and_sync({}, table_owners=None)
        assert not views
        pool.malloc.assert_not_called()
        pool.register_entry_table.assert_called_once_with(8, 5)
        ids = torch.tensor([[12, 1], [13, 0], [14, -1]], dtype=torch.int32)
        out = torch.full((2, 3, 8), 99, dtype=torch.uint8).transpose(0, 1)
        store.lookup(["a", "b"], ids, out, stream=42, offsets=[10, 0])
        # Per rank: zero row, three rows of a, one row of b. Rank 1 is a hole.
        expected = torch.tensor([[3, 14], [11, 4], [12, 99]], dtype=torch.uint8)
        assert torch.equal(out, expected[:, :, None].expand_as(out))
        pool.entry_gather.assert_called_once()


@pytest.mark.parametrize("owners", [[], [1, 1], [-1], [3]])
def test_invalid_contributors(owners):
    with pytest.raises(ValueError):
        ShardLayout(specs(), owners, 3)


def test_ranges_and_capacity():
    layout = ShardLayout(specs(), [2, 0], 3)
    assert layout.shape == (7, 264)  # Six rows plus the reserved mask entry.
    assert layout.nbytes == 7 * 264
    assert layout.reserve == 1 << 30
    assert layout.shards["a"].bounds(None) == (0, 0)
    assert layout.shards["a"].bounds(0) == (0, 6)
    assert layout.shards["a"].bounds(1) == (6, 11)
    assert ShardLayout(specs(1), [0, 2], 3).shards["a"].bounds(1) == (1, 1)
    assert ShardLayout(specs(0), [0], 1).slot == 1
    for bad in (specs(1 << 32), specs(width=65537)):
        with pytest.raises(ValueError):
            ShardLayout(bad, [2, 0], 3)


def test_mapped_addresses_match_encoded_rows():
    """Simulate a mapped reader with reordered, non-contiguous owners."""
    layout = ShardLayout(specs(5, 8), [2, 0], 3)
    stride = 64
    pool = np.zeros((3, stride), dtype=np.uint8)
    rows = np.arange(40, dtype=np.uint8).reshape(5, 8)
    for owner_index, rank in enumerate(layout.owners):
        lo, hi = layout.shards["a"].bounds(owner_index)
        pool[rank, 8 : 8 + (hi - lo) * 8] = rows[lo:hi].ravel()
    base = pool.ctypes.data
    bases = layout.mapped_bases("a", base, stride)
    for index in range(5):
        owner, local = divmod(index, layout.shards["a"].per_owner)
        offset = bases[owner] - base + local * 8
        actual = pool.ravel()[offset : offset + 8]
        np.testing.assert_array_equal(actual, rows[index])
    with pytest.raises(ValueError):
        layout.mapped_bases("a", base, 1)


def test_encode_cross_owner():
    torch = pytest.importorskip("torch")
    tables = dict(specs(), b={"num_rows": 2, "row_bytes": 264})
    layout = ShardLayout(tables, [2, 0], 3)
    meta = torch.tensor(layout.metadata(["a", "b"], [10, 0]))
    owners = torch.tensor(layout.owners)
    ids = torch.tensor([[15, 1], [16, 0], [20, -1]])
    entries, mask = layout.encode(ids, meta, owners)
    assert entries.tolist() == [[22, 7], [1, 23], [5, 16]]
    assert mask.tolist() == [[False, False], [False, False], [False, True]]
    with pytest.raises(RuntimeError, match="out of bounds"):
        layout.encode(ids + 1, meta, owners)


def test_mapped_int8_decode_matches_gather():
    torch = pytest.importorskip("torch")
    layout = ShardLayout(specs(5, 36), [2, 0], 3)
    pool = np.zeros((3 * layout.slot, 36), dtype=np.uint8)
    codes = np.arange(-80, 80, dtype=np.int8).reshape(5, 32)
    scales = np.array([1, 0.5, 2, 4, 0.125], dtype=np.float32)
    for i, rank in enumerate(layout.owners):
        lo, hi = layout.shards["a"].bounds(i)
        start = rank * layout.slot + 1
        pool[start : start + hi - lo, :32] = codes[lo:hi].view(np.uint8)
        pool[start : start + hi - lo, 32:] = scales[lo:hi, None].view(np.uint8)
    ids = torch.tensor([[4], [0], [2], [3]])
    entries, _ = layout.encode(
        ids, torch.tensor(layout.metadata(["a"], [0])), torch.tensor(layout.owners)
    )
    gathered = pool[entries.numpy().ravel()]
    expected = gathered[:, :32].view(np.int8) * gathered[:, 32:].view(np.float32)
    bases = layout.mapped_bases("a", pool.ctypes.data, layout.slot * 36)
    for i, idx in enumerate(ids.flatten().tolist()):
        owner, row = divmod(idx, layout.shards["a"].per_owner)
        offset = bases[owner] - pool.ctypes.data + row * 36
        code = np.frombuffer(pool, np.int8, 32, offset)
        scale = np.frombuffer(pool, np.float32, 1, offset + 32)
        np.testing.assert_array_equal(code * scale, expected[i])
        np.testing.assert_array_equal(expected[i], codes[idx] * scales[idx])


@pytest.mark.skipif(
    not os.getenv("MOONCAKE_HOST_URL"), reason="requires Ascend Host pool"
)
def test_host_smoke():
    import torch
    import torch_npu  # noqa: F401

    rank = int(os.environ["RANK"])
    world = int(os.environ["WORLD_SIZE"])
    torch.npu.set_device(int(os.environ["LOCAL_RANK"]))
    cfg = config(rank, world, os.environ["MOONCAKE_HOST_URL"])
    store = EngramStore(tables=specs(), namespace="host-lookup", config=cfg)
    with store:
        start, end = store.local_row_range("a")
        assert cfg.backend_options["contribute"] or (start, end) == (0, 0)
        rows = np.arange(11 * 264, dtype=np.uint8).reshape(11, 264)
        store.populate_and_sync(
            {"a": rows[start:end]} if start < end else {}, table_owners=None
        )
        stream = torch.npu.current_stream()
        for dtype in (torch.int32, torch.int64):
            ids = torch.tensor(
                [[15, 16], [20, -1], [10, 12]], dtype=dtype, device="npu"
            )
            output = torch.full(
                (2, 3, 264), 99, dtype=torch.uint8, device="npu"
            ).transpose(0, 1)
            store.lookup(
                ["a", "a"], ids, output, offsets=[10, 10], stream=stream.npu_stream
            )
            stream.synchronize()
            result = output.cpu().numpy()
            np.testing.assert_array_equal(result[0], rows[[5, 6]])
            np.testing.assert_array_equal(result[1, 0], rows[10])
            assert (result[1, 1] == 99).all()
            np.testing.assert_array_equal(result[2], rows[[0, 2]])
        if os.getenv("MOONCAKE_HOST_GRAPH"):
            graph = torch.npu.NPUGraph()
            with torch.npu.graph(graph):
                store.lookup(
                    ["a", "a"],
                    ids,
                    output,
                    offsets=[10, 10],
                    stream=torch.npu.current_stream().npu_stream,
                )
            for index in (10, 0, 6):
                ids.fill_(index + 10)
                graph.replay()
                stream.synchronize()
                np.testing.assert_array_equal(
                    output.cpu().numpy(), np.broadcast_to(rows[index], output.shape)
                )
            graph.reset()
