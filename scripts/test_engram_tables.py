"""Table API contracts; CUDA tests require a USE_CUDA build on NVIDIA hardware."""

import errno
import gc
import os
import sys
from dataclasses import FrozenInstanceError, replace
from pathlib import Path
from types import ModuleType, SimpleNamespace

import numpy as np
import pytest

from mooncake.engram import EngramStore, EngramStoreConfig


def test_reserved_store_client_is_unsupported():
    with pytest.raises(
        NotImplementedError, match="Remote EngramStore is not supported"
    ):
        EngramStore(
            tables={"a": {"num_rows": 11, "row_bytes": 17}},
            namespace="test/v1",
            store_client=object(),
        )


@pytest.mark.parametrize("persistent", [False, True])
def test_local_config_roundtrip_and_immutability(tmp_path, persistent):
    config = EngramStoreConfig(local_dir=tmp_path, persistent=persistent)
    rows = np.arange(24, dtype=np.uint8).reshape(3, 8)
    with EngramStore(
        tables={"h": {"num_rows": 3, "row_bytes": 8}},
        namespace="configured-table",
        config=config,
    ) as store:
        store.populate("h", rows)
        output = np.full((2, 1, 8), 255, np.uint8)
        store.lookup(["h"], np.array([[2], [-1]], np.int64), output)
        np.testing.assert_array_equal(output[0, 0], rows[2])
        assert np.all(output[1] == 255)
        assert store.group_id is store.shard_id is store.group_size is None
    if not persistent:
        assert list(tmp_path.iterdir()) == []
    with pytest.raises(FrozenInstanceError):
        config.backend = "other"


def remote_config(**changes):
    options = dict(
        backend="deepep_rdma",
        assignment="auto",
        group_size=2,
        node_id="node",
        model_key="checkpoint",
        caller_id=0,
        num_callers=4,
        max_lookup_rows=4096,
    )
    return EngramStoreConfig(**(options | changes))


@pytest.mark.parametrize(
    "changes",
    [
        {"caller_id": -1},
        {"caller_id": 4},
        {"num_callers": True},
        {"group_size": 0},
        {"group_size": True},
        {"max_lookup_rows": 0},
        {"assignment": "guess"},
        {"shard_id": 0},
        {"group_id": "manual"},
        {"node_id": ""},
        {"model_key": ""},
        {"timeout": float("nan")},
        {"timeout": -1},
        {"backend": "unknown"},
        {"local_dir": "/tmp"},
    ],
)
def test_invalid_remote_config_is_rejected_without_native_build(changes):
    with pytest.raises(ValueError):
        remote_config(**changes)


def test_auto_and_manual_config_have_distinct_placement_contracts():
    automatic = remote_config()
    assert automatic.group_id is automatic.shard_id is None
    manual = replace(automatic, assignment="manual", group_id="group", shard_id=1)
    assert manual.shard_id == 1 and manual.group_size == 2
    with pytest.raises(ValueError):
        replace(manual, shard_id=2)
    with pytest.raises(ValueError):
        replace(manual, group_id=None)


@pytest.fixture
def remote_package(monkeypatch):
    """Use the wheel package or its source tree equivalent for dispatch tests."""
    try:
        __import__("mooncake._engram")
    except ModuleNotFoundError as exc:
        if exc.name != "mooncake._engram":
            raise
        monkeypatch.syspath_prepend(
            str(Path(__file__).resolve().parents[1] / "mooncake-store" / "src")
        )
        import engram

        monkeypatch.setitem(sys.modules, "mooncake._engram", engram)


def test_memfabric_gva_config_and_bm_layout(monkeypatch, remote_package):
    monkeypatch.syspath_prepend(
        str(Path(__file__).resolve().parents[1] / "mooncake-store" / "src")
    )
    from engram.remote.memfabric_gva.layout import BmLayout
    from engram.remote.memfabric_gva import jit

    config = remote_config(
        backend="memfabric_gva",
        backend_options=dict(
            store_url="tcp://host:8570", bm_id=3, bm_direct_access=True
        ),
    )
    assert config.backend_options["bm_id"] == 3
    for change in (
        {"bm_id": 64},
        {"bm_id": True},
        {"store_url": ""},
        {"bm_direct_access": False},
        {"contribute": True},
    ):
        with pytest.raises(ValueError):
            replace(config, backend_options=config.backend_options | change)
    with pytest.raises(ValueError):
        replace(remote_config(), backend_options=config.backend_options)

    def get_soc_name():
        return soc_name

    monkeypatch.setattr(
        jit.ctypes, "CDLL", lambda _: SimpleNamespace(aclrtGetSocName=get_soc_name)
    )
    for soc_name, target_arch in (
        (b"Ascend910_93", "dav-c220"),
        (b"Ascend910_95", "dav-c310"),
        (b"Ascend950", "dav-c310"),
    ):
        assert jit.detect_architecture() == target_arch
    soc_name = b"Ascend910B"
    with pytest.raises(RuntimeError, match="Unsupported"):
        jit.detect_architecture()

    tables = {name: {"num_rows": 3, "row_bytes": 264} for name in "abc"}
    layout = BmLayout(tables, {"a": 0, "b": 0, "c": 1}, 2, 2)
    assert layout.world == 4
    assert [layout.rank[name] for name in "abc"] == [0, 1, 2]
    assert layout.local_sizes == [2 << 20] * 4
    assert layout.stride == 1 << 30
    assert layout.offset == {"a": 0, "b": 0, "c": 0}
    assert layout.identity == BmLayout(tables, {"c": 1, "a": 0, "b": 0}, 2, 2).identity
    uneven = BmLayout(
        {
            "a": {"num_rows": 2000, "row_bytes": 264},
            "b": {"num_rows": 1, "row_bytes": 264},
            "c": {"num_rows": 1000, "row_bytes": 264},
        },
        {"a": 0, "b": 0, "c": 0},
        1,
        2,
    )
    assert uneven.rank == {"a": 0, "b": 1, "c": 1}
    with pytest.raises(ValueError, match="at most 1024"):
        BmLayout(tables, {"a": 0, "b": 0, "c": 1}, 64, 17)
    with pytest.raises(ValueError, match="8192"):
        BmLayout({"a": {"num_rows": 1, "row_bytes": 8193}}, {"a": 0}, 1, 1)
    large = BmLayout(
        {"a": {"num_rows": (5 << 30) // 264, "row_bytes": 264}},
        {"a": 0},
        1,
        2,
    )
    assert large.local_sizes == [5 << 30, 2 << 20]
    assert large.stride == 5 << 30
    assert not large.enable_56bits_gva


def test_memfabric_bm_runtime_uses_explicit_rank_and_releases(monkeypatch):
    monkeypatch.syspath_prepend(
        str(Path(__file__).resolve().parents[1] / "mooncake-store" / "src")
    )
    from engram.remote.memfabric_gva import runtime

    calls = []
    bm = ModuleType("memfabric_hybrid.bm")
    bm.BmConfig = lambda: SimpleNamespace()
    bm.initialize = (
        lambda url, world, device, config: calls.append(
            (url, world, device, config.rank_id, config.auto_ranking)
        )
        or 0
    )
    bm.bm_rank_id = lambda: 2
    bm.uninitialize = lambda: calls.append("bm-uninitialize")
    mf = ModuleType("memfabric_hybrid")
    mf.initialize = lambda: calls.append("mf-initialize") or 0
    mf.uninitialize = lambda: calls.append("mf-uninitialize")
    mf.bm = bm
    monkeypatch.setitem(sys.modules, "memfabric_hybrid", mf)
    monkeypatch.setitem(sys.modules, "memfabric_hybrid.bm", bm)

    assert runtime.acquire("tcp://host:8570", 4, 2, 0, 7, False, 30) is bm
    assert calls[:2] == ["mf-initialize", ("tcp://host:8570", 4, 0, 2, False)]
    with pytest.raises(RuntimeError, match="already in use"):
        runtime.acquire("tcp://host:8570", 4, 2, 0, 7, False, 30)
    runtime.release(7)
    assert calls[-2:] == ["bm-uninitialize", "mf-uninitialize"]


def test_memfabric_explicit_bm_dispatch(monkeypatch, remote_package):
    from unittest.mock import Mock
    from mooncake._engram.remote import control
    from mooncake._engram.remote.memfabric_gva import backend

    assignment = Mock(group_size=2, shard_id=0)
    monkeypatch.setattr(control, "Assignment", Mock(return_value=assignment))
    factory = Mock()
    monkeypatch.setattr(backend, "MemFabricGvaBackend", factory)
    config = remote_config(
        backend="memfabric_gva",
        backend_options=dict(
            store_url="tcp://host:8570", bm_id=3, bm_direct_access=True
        ),
    )
    tables = {name: {"num_rows": 4, "row_bytes": 8} for name in ("a", "b")}
    with EngramStore(tables=tables, namespace="test", config=config) as store:
        with pytest.raises(NotImplementedError):
            store.local_row_range("a")
        with pytest.raises(ValueError, match="table_owners"):
            store.populate_and_sync({})
        factory.assert_not_called()
        store.populate_and_sync({"a": object()}, table_owners={"a": 0, "b": 1})
        assert factory.call_args.kwargs["config"].bm_id == 3
        assert store.mapped_rows("a") is None
    factory.return_value.close.assert_called_once()
    assignment.close.assert_called_once()


def test_deepep_publish_and_failed_close(monkeypatch, remote_package):
    from unittest.mock import Mock
    from mooncake._engram.remote import control
    from mooncake._engram.remote.deepep_rdma import backend

    assignment = Mock(group_size=2, shard_id=0, identity="session")
    monkeypatch.setattr(control, "Assignment", Mock(return_value=assignment))
    remote = SimpleNamespace(close=Mock(side_effect=RuntimeError("peer")))
    factory = Mock(return_value=remote)
    monkeypatch.setattr(backend, "DeepEPBackend", factory)
    tables = {name: {"num_rows": 4, "row_bytes": 8} for name in ("a", "b")}
    store = EngramStore(tables=tables, namespace="test", config=remote_config())
    assert store.mapped_rows("a") is None
    with pytest.raises(NotImplementedError):
        store.local_row_range("a")
    with pytest.raises(TypeError):
        store.populate_and_sync({})
    owners = {"a": 0, "b": 1}
    store.populate_and_sync({"a": object()}, table_owners=owners)
    factory.assert_called_once()
    assert factory.call_args.kwargs["owners"] == owners
    assert factory.call_args.kwargs["session_id"] == "session"
    with pytest.raises(RuntimeError, match="peer"):
        store.close()
    assignment.close.assert_called_once()
    assert store._remote is None


@pytest.mark.parametrize("nic_filter", [None, "=mlx5_0", "=mlx5_0,mlx5_1"])
def test_remote_connection_preserves_nccl_nic_configuration(monkeypatch, nic_filter):
    # Wheel assembly installs this source package as mooncake._engram.
    # CPU contracts run from the checkout without an installed native wheel.
    monkeypatch.syspath_prepend(
        str(Path(__file__).resolve().parents[1] / "mooncake-store" / "src")
    )
    from engram.remote.deepep_rdma import backend, jit, local_share

    if nic_filter is None:
        monkeypatch.delenv("NCCL_IB_HCA", raising=False)
    else:
        monkeypatch.setenv("NCCL_IB_HCA", nic_filter)
    monkeypatch.setenv("NCCL_GIN_TYPE", "previous")
    torch = ModuleType("torch")
    torch.Tensor = type("Tensor", (), {})
    torch.cuda = SimpleNamespace(
        current_device=lambda: 0, is_current_stream_capturing=lambda: False
    )
    monkeypatch.setitem(sys.modules, "torch", torch)
    records = {}
    rendezvous = SimpleNamespace(
        publish=records.__setitem__, wait=records.__getitem__, close=lambda: None
    )
    assignment = SimpleNamespace(rendezvous=lambda *args: rendezvous)

    def connect(unique_id, world, rank):
        assert (world, rank) == (1, 0)
        assert os.environ.get("NCCL_IB_HCA") == nic_filter
        assert os.environ["NCCL_GIN_TYPE"] == "3"
        raise RuntimeError("native connection failed")

    monkeypatch.setattr(
        jit,
        "load_bridge",
        lambda: SimpleNamespace(unique_id=lambda: b"test", connect=connect),
    )
    monkeypatch.setattr(
        local_share,
        "LocalShare",
        lambda *args: SimpleNamespace(storage=None, close=lambda: None),
    )
    with pytest.raises(RuntimeError, match="native connection failed"):
        backend.DeepEPBackend(
            tables={"h": {"num_rows": 1, "row_bytes": 8}},
            namespace="nic-test",
            local_tables={"h": np.zeros((1, 8), dtype=np.uint8)},
            owners={"h": 0},
            shard_id=0,
            num_shards=1,
            master_addr=None,
            session_id="test",
            caller_id=0,
            max_lookup_rows=16,
            assignment=assignment,
        )
    assert os.environ.get("NCCL_IB_HCA") == nic_filter
    assert os.environ["NCCL_GIN_TYPE"] == "previous"


def make_store(path, width=17, persistent=True):
    tables = {name: {"num_rows": 11, "row_bytes": width} for name in ("a", "b")}
    store = EngramStore(
        tables=tables, namespace="test/v1", local_dir=path, persistent=persistent
    )
    rows = np.arange(11 * width, dtype=np.uint8).reshape(11, width)
    store.populate("a", rows)
    store.populate("b", rows ^ 127)
    return store, rows, tables


def test_anonymous_tables_leave_no_files_and_do_not_share_names(tmp_path):
    store, rows, specs = make_store(tmp_path, persistent=False)
    other = EngramStore(
        tables=specs, namespace="test/v1", local_dir=tmp_path, persistent=False
    )
    other.populate("a", rows ^ 127)
    output = np.empty((1, 1, 17), np.uint8)
    store.lookup(["a"], np.array([[3]], np.int64), output)
    np.testing.assert_array_equal(output[0, 0], rows[3])
    other.lookup(["a"], np.array([[3]], np.int64), output)
    np.testing.assert_array_equal(output[0, 0], rows[3] ^ 127)
    assert list(tmp_path.iterdir()) == []
    with pytest.raises(FileExistsError):
        store.populate("a", rows)
    with pytest.raises(FileNotFoundError):
        other.lookup(["b"], np.array([[0]], np.int64), output)
    store.close()
    other.close()
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("width", [1, 17, 264, 8192])
@pytest.mark.parametrize("head_major", [False, True])
def test_host_lookup_and_reopen(tmp_path, width, head_major):
    store, rows, specs = make_store(tmp_path, width)
    ids = np.array([[0, 12], [-1, 13], [10, -1]], dtype=np.int32)
    output = np.full((2, 3, width) if head_major else (3, 2, width), 221, np.uint8)
    if head_major:
        output = output.transpose(1, 0, 2)
    store.lookup(["a", "b"], ids, output, offsets=[0, 11])
    np.testing.assert_array_equal(output[[0, 2], 0], rows[[0, 10]])
    np.testing.assert_array_equal(output[:2, 1], rows[[1, 2]] ^ 127)
    assert np.all(output[1, 0] == 221) and np.all(output[2, 1] == 221)
    rows[:] = 0
    store.close()
    with EngramStore(tables=specs, namespace="test/v1", local_dir=tmp_path) as reopened:
        reopened.lookup(["a", "a"], np.array([[1, 1]], np.int64), output[:1])
        np.testing.assert_array_equal(
            output[0, 0], np.arange(11 * width, dtype=np.uint8).reshape(11, width)[1]
        )
        np.testing.assert_array_equal(output[0, 0], output[0, 1])


def test_validation_is_before_writes(tmp_path):
    store, _, _ = make_store(tmp_path)
    output = np.full((1, 2, 17), 201, np.uint8)
    for invalid in (-2, 11):
        with pytest.raises(IndexError):
            store.lookup(["a", "b"], np.array([[0, invalid]]), output)
        assert np.all(output == 201)
    with pytest.raises(ValueError):
        store.lookup(["a", "b"], np.zeros((1, 2), np.float32), output)
    with pytest.raises(ValueError):
        store.lookup(
            ["a", "b"],
            np.zeros((1, 2), np.int64),
            np.lib.stride_tricks.as_strided(output, (1, 2, 17), (34, 0, 1)),
        )
    with pytest.raises(FileExistsError):
        store.populate("a", np.zeros((11, 17), np.uint8))
    store.close()
    with pytest.raises(RuntimeError):
        store.lookup(["a"], np.zeros((1, 1), np.int64), output[:, :1])


@pytest.mark.parametrize("failure", ["missing", "layout", "size"])
def test_later_table_open_failure_preserves_output(tmp_path, failure):
    store, _, specs = make_store(tmp_path)
    store.close()
    if failure == "layout":
        specs = dict(specs, b={"num_rows": 12, "row_bytes": 17})
    with EngramStore(tables=specs, namespace="test/v1", local_dir=tmp_path) as reader:
        if failure == "missing":
            reader.remove("b")
        elif failure == "size":
            (reader._path("b") / "rows").write_bytes(b"")
        output = np.full((2, 2, 17), 201, np.uint8)
        error = FileNotFoundError if failure == "missing" else ValueError
        with pytest.raises(error):
            reader.lookup(["a", "b"], np.array([[0, 1], [2, 3]], np.int64), output)
        assert np.all(output == 201)


@pytest.mark.parametrize("failure", ["rows", "layout.json", "directory"])
def test_remove_can_retry_after_io_failure(tmp_path, monkeypatch, failure):
    store, rows, specs = make_store(tmp_path)
    store.close()
    with EngramStore(tables=specs, namespace="test/v1", local_dir=tmp_path) as remover:
        path = remover._path("a")
        method = "rmdir" if failure == "directory" else "unlink"
        target = path if failure == "directory" else path / failure
        original = getattr(Path, method)

        def fail_remove(self, *args, **kwargs):
            if self == target:
                raise OSError(errno.EIO, "injected removal failure")
            return original(self, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(Path, method, fail_remove)
            with pytest.raises(OSError, match="injected removal failure") as error:
                remover.remove("a")
            assert error.value.errno == errno.EIO

        remover.remove("a")
        remover.remove("a")
        assert not path.exists()
        remover.populate("a", rows ^ 127)
        output = np.empty((1, 1, 17), np.uint8)
        remover.lookup(["a"], np.array([[3]], np.int64), output)
        np.testing.assert_array_equal(output[0, 0], rows[3] ^ 127)


@pytest.mark.parametrize("device", ["cpu", "cuda"])
def test_lookup_snapshots_table_name_generator(tmp_path, device):
    if device == "cuda":
        torch = pytest.importorskip("torch")
        pytest.importorskip("mooncake._engram_cuda")
        if not torch.cuda.is_available():
            pytest.skip("requires CUDA")
    store, rows, _ = make_store(tmp_path)
    ids = np.array([[0, 12, 4], [10, -1, 9]], np.int64)
    output = np.full((2, 3, 17), 201, np.uint8)
    expected = np.stack([rows[[0, 10]], rows[[1, 0]] ^ 127, rows[[4, 9]]], axis=1)
    expected[1, 1] = 201
    try:
        if device == "cuda":
            ids = torch.from_numpy(ids).cuda()
            output = torch.from_numpy(output).cuda()
            stream = torch.cuda.current_stream().cuda_stream
        else:
            stream = None
        store.lookup(
            (name for name in ("a", "b", "a")),
            ids,
            output,
            stream=stream,
            offsets=[0, 11, 0],
        )
        actual = output.cpu().numpy() if device == "cuda" else output
        np.testing.assert_array_equal(actual, expected)
    finally:
        store.close()


def test_namespace_layout_and_empty_table(tmp_path):
    store, _, specs = make_store(tmp_path)
    store.close()
    wrong = dict(specs, a={"num_rows": 11, "row_bytes": 18})
    with EngramStore(tables=wrong, namespace="test/v1", local_dir=tmp_path) as other:
        with pytest.raises(ValueError):
            other.lookup(
                ["a"], np.zeros((1, 1), np.int64), np.zeros((1, 1, 18), np.uint8)
            )
    with EngramStore(
        tables={"a": {"num_rows": 0, "row_bytes": 17}},
        namespace="other",
        local_dir=tmp_path,
    ) as empty:
        empty.populate("a", np.empty((0, 17), np.uint8))
        output = np.full((1, 1, 17), 123, np.uint8)
        empty.lookup(["a"], np.array([[-1]], np.int64), output)
        assert np.all(output == 123)
        empty.lookup(["a"], np.empty((0, 1), np.int64), output[:0])


def test_cuda_lookup_can_retry_after_current_device_mismatch(tmp_path):
    torch = pytest.importorskip("torch")
    pytest.importorskip("mooncake._engram_cuda")
    if torch.cuda.device_count() < 2:
        pytest.skip("requires two CUDA devices")
    store, rows, _ = make_store(tmp_path)
    try:
        with torch.cuda.device(1):
            ids = torch.tensor([[3]], dtype=torch.int64, device="cuda:1")
            output = torch.full((1, 1, 17), 201, dtype=torch.uint8, device="cuda:1")
        with torch.cuda.device(0):
            with pytest.raises(ValueError, match="current CUDA device must match"):
                store.lookup(
                    ["a"], ids, output, stream=torch.cuda.current_stream().cuda_stream
                )
        with torch.cuda.device(1):
            assert torch.all(output == 201).item()
            for row in (3, 8):
                ids.fill_(row)
                store.lookup(
                    ["a"], ids, output, stream=torch.cuda.current_stream().cuda_stream
                )
                np.testing.assert_array_equal(output.cpu().numpy()[0, 0], rows[row])
    finally:
        store.close()


@pytest.mark.parametrize("failure", ["ids_dtype", "missing_table"])
@pytest.mark.parametrize("persistent", [True, False])
def test_cuda_close_releases_tables_with_retained_traceback(
    tmp_path, failure, persistent
):
    torch = pytest.importorskip("torch")
    pytest.importorskip("mooncake._engram_cuda")
    if not torch.cuda.is_available():
        pytest.skip("requires CUDA")
    store, rows, specs = make_store(tmp_path, persistent=persistent)
    store.close()
    names = ["a"] if failure == "ids_dtype" else ["a", "b"]
    ids = torch.full((1, len(names)), 3, dtype=torch.int64, device="cuda")
    output = torch.full(
        (1, len(names), rows.shape[1]), 201, dtype=torch.uint8, device="cuda"
    )
    stream = torch.cuda.current_stream().cuda_stream
    failure_info = None
    try:
        with EngramStore(
            tables=specs, namespace="test/v1", local_dir=tmp_path, persistent=persistent
        ) as failed:
            if not persistent:
                failed.populate("a", rows)
            elif failure == "missing_table":
                failed.remove("b")
            invalid_ids = ids.float() if failure == "ids_dtype" else ids
            error = ValueError if failure == "ids_dtype" else FileNotFoundError
            with pytest.raises(error) as failure_info:
                failed.lookup(names, invalid_ids, output, stream=stream)
            assert torch.all(output == 201).item()

        # Logging and callers may retain the exception after closing the Store.
        assert failure_info.value.__traceback__ is not None
        with EngramStore(
            tables=specs, namespace="test/v1", local_dir=tmp_path, persistent=persistent
        ) as reopened:
            if not persistent:
                reopened.populate("a", rows)
            reopened.lookup(["a"], ids[:, :1], output[:, :1], stream=stream)
            np.testing.assert_array_equal(output.cpu().numpy()[0, 0], rows[3])
        assert failure_info.value.__traceback__ is not None
    finally:
        failure_info = None


@pytest.mark.parametrize("head_major", [False, True])
@pytest.mark.parametrize("dtype_name", ["int32", "int64"])
@pytest.mark.parametrize("persistent", [True, False])
def test_cuda_streams_and_graph_replay(tmp_path, head_major, dtype_name, persistent):
    torch = pytest.importorskip("torch")
    pytest.importorskip("mooncake._engram_cuda")
    if not torch.cuda.is_available():
        pytest.skip("requires CUDA")
    store, rows, _ = make_store(tmp_path, 264, persistent=persistent)
    ids_storage = torch.zeros((5, 4), device="cuda", dtype=getattr(torch, dtype_name))
    ids = ids_storage[:, ::2]
    ids[:, 1] = 11
    output = torch.empty(
        (2, 5, 264) if head_major else (5, 2, 264), dtype=torch.uint8, device="cuda"
    )
    if head_major:
        output = output.permute(1, 0, 2)
    prefetch = torch.cuda.Stream()
    current = torch.cuda.current_stream()
    prefetch.wait_stream(current)
    store.lookup(["a", "b"], ids, output, stream=prefetch.cuda_stream, offsets=[0, 11])
    current.wait_stream(prefetch)
    torch.cuda.synchronize()
    graph = torch.cuda.CUDAGraph()
    with torch.cuda.graph(graph, stream=prefetch):
        store.lookup(
            ["a", "b"], ids, output, stream=prefetch.cuda_stream, offsets=[0, 11]
        )
    for row in (1, 8, 3):
        ids[:, 0] = row
        ids[:, 1] = row + 11
        ids[0] = -1
        output.fill_(201)
        prefetch.wait_stream(current)
        graph.replay()
        current.wait_stream(prefetch)
        result = output.cpu().numpy()
        assert np.all(result[0] == 201)
        np.testing.assert_array_equal(result[1:, 0], np.tile(rows[row], (4, 1)))
        np.testing.assert_array_equal(result[1:, 1], np.tile(rows[row] ^ 127, (4, 1)))
    torch.cuda.synchronize()
    del graph
    gc.collect()
    store.close()
