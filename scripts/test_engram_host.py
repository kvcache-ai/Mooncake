"""CPU contracts and opt-in multi-process MemFabric Host smoke test."""

import os
import sys
from unittest.mock import Mock

import numpy as np
import pytest

from mooncake.engram import EngramStore, EngramStoreConfig

try:
    from mooncake._engram.remote.memfabric_gva.host_layout import HostLayout
except ModuleNotFoundError as exc:
    if exc.name != "mooncake._engram":
        raise
    # In a source checkout the wheel's private package is still named engram.
    import engram
    from engram.remote.memfabric_gva.host_layout import HostLayout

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


@pytest.mark.parametrize("rank,bounds", [(0, (0, 6)), (1, (0, 0)), (2, (6, 11))])
def test_host_dispatch(monkeypatch, rank, bounds):
    from mooncake._engram.remote import control
    from mooncake._engram.remote.memfabric_gva import host

    assignment = Mock(group_size=3, shard_id=rank)
    join = Mock(return_value=assignment)
    monkeypatch.setattr(control, "Assignment", join)
    pool = Mock(ready=False, views={"a": object()})
    pool.local_range.return_value = bounds
    create = Mock(return_value=pool)
    monkeypatch.setattr(host, "HostBackend", create)
    cfg = config(rank, 3, "tcp://host:18000")
    store = EngramStore(tables=specs(), namespace="example", config=cfg)
    join.assert_called_once()
    assert store.get_table_spec("a") == specs()["a"]
    create.assert_not_called()
    with pytest.raises(RuntimeError, match="populate_and_sync"):
        store.lookup(["a"], [[3]], None)
    with pytest.raises(ValueError, match="contribute"):
        store.populate_and_sync({}, table_owners={"a": 0})
    assert store.local_row_range("a") == bounds
    assert create.call_args.args[-1].contribute == (rank != 1)
    rows = (
        {"a": np.zeros((bounds[1] - bounds[0], 264), dtype=np.uint8)}
        if rank != 1
        else {}
    )
    views = store.populate_and_sync(rows, table_owners=None)
    pool.populate.assert_called_once_with(rows)
    create.assert_called_once()
    assert views["a"] is pool.views["a"]
    with pytest.raises(TypeError):
        views["a"] = object()
    store.lookup(["a"], [[3]], None, stream=42)
    pool.lookup.assert_called_once_with(("a",), [[3]], None, 42, (0,))
    pool.close.side_effect = [RuntimeError("peer"), None]
    with pytest.raises(RuntimeError, match="peer"):
        store.close()
    assignment.close.assert_not_called()
    store.close()
    assignment.close.assert_called_once()
    with pytest.raises(RuntimeError, match="closed"):
        store.local_row_range("a")


@pytest.mark.parametrize("owners", [[], [1, 1], [-1], [3]])
def test_invalid_contributors(owners):
    with pytest.raises(ValueError):
        HostLayout(specs(), 3, owners)


def test_ranges_and_capacity():
    layout = HostLayout(specs(), 3, [2, 0])
    assert layout.shards["a"].bounds(None) == (0, 0)
    assert layout.shards["a"].bounds(0) == (0, 6)
    assert layout.shards["a"].bounds(1) == (6, 11)
    assert HostLayout(specs(1), 3, [0, 2]).shards["a"].bounds(1) == (1, 1)
    assert HostLayout(specs(0), 1, [0]).slot == 1
    for bad in (specs(1 << 32), specs(width=65537)):
        with pytest.raises(ValueError):
            HostLayout(bad, 3, [2, 0])


def test_mapped_addresses_match_encoded_rows():
    """Simulate a mapped reader with reordered, non-contiguous owners."""
    layout = HostLayout(specs(5, 8), 3, [2, 0])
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
    layout = HostLayout(tables, 3, [2, 0])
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
    layout = HostLayout(specs(5, 36), 3, [2, 0])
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
