"""Unit tests for mooncake.shared_segment argument parsing and multi-owner API."""

from __future__ import annotations

import ctypes
import importlib.util
import sys
import types
from pathlib import Path
from unittest import mock

import pytest


def test_shared_segment_binary_blob_round_trip():
    engine = pytest.importorskip("mooncake.engine")
    segment_type = engine.SharedSegment
    size = 4096
    owner, owner_blob = segment_type.create("binary-round-trip", size, 2, 0)
    peer, peer_blob = segment_type.create("binary-round-trip", size, 2, 1)
    blobs = [owner_blob, peer_blob]

    assert all(isinstance(blob, bytes) and b"\0" in blob for blob in blobs)
    assert not owner.ready()
    assert not peer.ready()
    owner.complete(blobs)
    peer.complete(blobs)

    assert owner.ready()
    assert peer.ready()
    payload = b"mooncake\0\xff"
    ctypes.memmove(owner.base_addr(), payload, len(payload))
    assert ctypes.string_at(peer.base_addr(), len(payload)) == payload


def _find_shared_segment_path() -> Path:
    for parent in Path(__file__).resolve().parents:
        candidate = parent / "mooncake-integration" / "shared_segment.py"
        if candidate.is_file():
            return candidate
    if importlib.util.find_spec("mooncake") is not None:
        spec = importlib.util.find_spec("mooncake.shared_segment")
        if spec is not None and spec.origin is not None:
            return Path(spec.origin)
    raise FileNotFoundError("Could not locate mooncake shared_segment.py")


def _load_shared_segment_module():
    """Load shared_segment.py with a stub mooncake.engine."""
    src_path = _find_shared_segment_path()

    fake_pkg = types.ModuleType("mooncake_test_pkg")
    fake_pkg.__path__ = [str(src_path.parent)]
    fake_engine = types.ModuleType("mooncake_test_pkg.engine")

    class _StubCppSegment:
        supported_result = True
        last_create_args = None

        def __init__(self, base_addr=0x100000, size=4096, owners=(0,), device_addr=0):
            self._base = base_addr
            self._size = size
            self._owners = list(owners)
            self._device = device_addr
            self.completed_blobs = None

        @classmethod
        def supported(cls, mmap=True, host_register=False):
            return cls.supported_result

        @classmethod
        def create(
            cls,
            name,
            size,
            world_size,
            rank_id,
            owner_rank=0,
            device_id=0,
            mmap=True,
            host_register=False,
            owner_ranks=None,
        ):
            cls.last_create_args = {
                "name": name,
                "size": size,
                "world_size": world_size,
                "rank_id": rank_id,
                "owner_rank": owner_rank,
                "device_id": device_id,
                "mmap": mmap,
                "host_register": host_register,
                "owner_ranks": owner_ranks,
            }
            owners = owner_ranks if owner_ranks is not None else [owner_rank]
            return cls(size=size, owners=owners), b"stub-blob"

        def complete(self, blobs):
            self.completed_blobs = list(blobs)

        def base_addr(self):
            return self._base

        def device_addr(self):
            return self._device

        def size(self):
            return self._size

        def owner_ranks(self):
            return list(self._owners)

    fake_engine.SharedSegment = _StubCppSegment
    sys.modules["mooncake_test_pkg"] = fake_pkg
    sys.modules["mooncake_test_pkg.engine"] = fake_engine

    spec = importlib.util.spec_from_file_location(
        "mooncake_test_pkg.shared_segment", src_path
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["mooncake_test_pkg.shared_segment"] = module
    spec.loader.exec_module(module)
    return module, _StubCppSegment


def _sample_blocks():
    torch = pytest.importorskip("torch")
    return {"k": {"count": 2, "shape": (4, 4), "dtype": torch.float32}}


def test_comm_group_and_tp_group_kwargs_compat():
    blocks = _sample_blocks()
    mod, stub = _load_shared_segment_module()
    group_a = object()
    group_b = object()

    with mock.patch.object(
        mod, "_raise_if_any_rank_failed"
    ) as mock_check, mock.patch.object(
        mod, "_all_gather_blob", return_value=[b"a", b"b"]
    ) as mock_gather:
        # New comm_group parameter works.
        mod.create_shared_segment(
            "seg", blocks, world_size=2, rank_id=0, comm_group=group_a
        )
        assert mock_gather.call_args[0][2] is group_a
        assert mock_check.call_args[0][3] is group_a

        # Legacy tp_group keyword accepted via **kwargs.
        mod.create_shared_segment(
            "seg", blocks, world_size=2, rank_id=0, tp_group=group_a
        )
        assert mock_gather.call_args[0][2] is group_a

        # Passing both with the same object is allowed.
        mod.create_shared_segment(
            "seg",
            blocks,
            world_size=2,
            rank_id=0,
            comm_group=group_a,
            tp_group=group_a,
        )
        assert mock_gather.call_args[0][2] is group_a

    # Conflicting comm_group and tp_group raises SharedSegmentError.
    with pytest.raises(mod.SharedSegmentError, match="deprecated alias"):
        mod.create_shared_segment(
            "seg",
            blocks,
            world_size=2,
            rank_id=0,
            comm_group=group_a,
            tp_group=group_b,
        )

    # Extra positional args or unknown kwargs raise TypeError.
    with pytest.raises(TypeError, match="positional"):
        mod.create_shared_segment("seg", blocks, 1, 0, 0, 0, None, True, False, "extra")
    with pytest.raises(TypeError, match="unexpected keyword"):
        mod.create_shared_segment("seg", blocks, world_size=1, rank_id=0, bogus_kw=123)
    assert stub.last_create_args is not None


def test_owner_ranks_and_legacy_owner_rank_compat():
    blocks = _sample_blocks()
    mod, stub = _load_shared_segment_module()

    # Default owner is (0,).
    seg = mod.create_shared_segment("seg", blocks, world_size=1, rank_id=0)
    assert seg.owner_ranks() == (0,)
    assert stub.last_create_args["owner_ranks"] == [0]
    assert stub.last_create_args["owner_rank"] == 0

    # Multi-owner list via owner_ranks.
    with mock.patch.object(mod, "_raise_if_any_rank_failed"), mock.patch.object(
        mod, "_all_gather_blob", return_value=[b"0", b"1", b"2", b"3"]
    ):
        seg = mod.create_shared_segment(
            "seg",
            blocks,
            world_size=4,
            rank_id=1,
            owner_ranks=[0, 2],
            comm_group=object(),
        )
        assert seg.owner_ranks() == (0, 2)
        assert stub.last_create_args["owner_ranks"] == [0, 2]
        assert stub.last_create_args["owner_rank"] == 0

        # Legacy owner_rank keyword works with both int and sequence.
        seg = mod.create_shared_segment(
            "seg",
            blocks,
            world_size=4,
            rank_id=1,
            owner_rank=3,
            comm_group=object(),
        )
        assert seg.owner_ranks() == (3,)
        assert stub.last_create_args["owner_ranks"] == [3]

        # Positional arg 4 accepts int or sequence.
        seg = mod.create_shared_segment("seg", blocks, 4, 1, [2, 0], 0, object())
        assert seg.owner_ranks() == (2, 0)
        assert stub.last_create_args["owner_ranks"] == [2, 0]


def test_owner_ranks_validation_errors():
    blocks = _sample_blocks()
    mod, _ = _load_shared_segment_module()

    with pytest.raises(mod.SharedSegmentError, match="not be empty"):
        mod.create_shared_segment(
            "seg", blocks, world_size=2, rank_id=0, owner_ranks=[]
        )

    with pytest.raises(mod.SharedSegmentError, match="duplicate"):
        mod.create_shared_segment(
            "seg", blocks, world_size=2, rank_id=0, owner_ranks=[0, 0]
        )

    with pytest.raises(mod.SharedSegmentError, match=r"\[0, 2\)"):
        mod.create_shared_segment(
            "seg", blocks, world_size=2, rank_id=0, owner_ranks=[0, 2]
        )

    with pytest.raises(mod.SharedSegmentError, match="deprecated alias"):
        mod.create_shared_segment(
            "seg",
            blocks,
            world_size=2,
            rank_id=0,
            owner_ranks=[0],
            owner_rank=1,
        )

    with pytest.raises(mod.SharedSegmentError, match="int or a sequence"):
        mod.create_shared_segment(
            "seg", blocks, world_size=2, rank_id=0, owner_ranks=True
        )

    with pytest.raises(mod.SharedSegmentError, match="int or a sequence"):
        mod.create_shared_segment(
            "seg", blocks, world_size=2, rank_id=0, owner_ranks="01"
        )


def _run_two_rank_collective(
    rank0_args=(),
    rank0_kwargs=None,
    rank1_args=(),
    rank1_kwargs=None,
):
    """Run create_shared_segment on two threads with a barrier-backed PG.

    Both ranks always end up with the same coordinator: ``"_COORDINATOR"`` is
    replaced by it wherever it appears, and a rank that passes no group at all
    gets it as ``comm_group``. A rank left without a group would fail locally
    and never reach the barrier, which only breaks the other rank's gather.
    """
    import threading

    rank0_kwargs = dict(rank0_kwargs or {})
    rank1_kwargs = dict(rank1_kwargs or {})
    blocks = _sample_blocks()
    mod, _ = _load_shared_segment_module()
    cpu_pg = object()
    coordinator = types.SimpleNamespace(cpu_group=cpu_pg)
    barrier = threading.Barrier(2, timeout=2.0)
    gathered_slot = [None, None]
    local_state = threading.local()

    def fake_get_world_size(group=None):
        assert group is cpu_pg
        return 2

    def fake_get_rank(group=None):
        assert group is cpu_pg
        return local_state.rank

    def fake_all_gather_object(object_list, obj, group=None):
        assert group is cpu_pg
        assert len(object_list) == 2
        gathered_slot[local_state.rank] = obj
        barrier.wait()
        object_list[:] = list(gathered_slot)

    results = [None, None]

    def worker(rank, args, kwargs):
        local_state.rank = rank
        try:
            resolved_args = tuple(
                coordinator if arg == "_COORDINATOR" else arg for arg in args
            )
            call_kwargs = {
                key: coordinator if value == "_COORDINATOR" else value
                for key, value in kwargs.items()
            }
            # comm_group is the 5th positional parameter after name and blocks.
            passes_group_positionally = len(resolved_args) >= 5
            if not passes_group_positionally and "comm_group" not in call_kwargs:
                call_kwargs["comm_group"] = coordinator
            mod.create_shared_segment("seg", blocks, *resolved_args, **call_kwargs)
        except Exception as exc:
            results[rank] = exc

    with (
        mock.patch.object(mod.dist, "is_available", return_value=True),
        mock.patch.object(mod.dist, "is_initialized", return_value=True),
        mock.patch.object(mod.dist, "get_world_size", side_effect=fake_get_world_size),
        mock.patch.object(mod.dist, "get_rank", side_effect=fake_get_rank),
        mock.patch.object(
            mod.dist, "all_gather_object", side_effect=fake_all_gather_object
        ),
    ):
        t0 = threading.Thread(target=worker, args=(0, rank0_args, rank0_kwargs))
        t1 = threading.Thread(target=worker, args=(1, rank1_args, rank1_kwargs))
        t0.start()
        t1.start()
        t0.join(timeout=3.0)
        t1.join(timeout=3.0)

    assert not t0.is_alive() and not t1.is_alive()
    return mod, coordinator, results[0], results[1]


def test_single_rank_invalid_owner_reports_to_all_ranks():
    mod, _, err0, err1 = _run_two_rank_collective(
        rank0_kwargs={"world_size": 2, "rank_id": 0, "owner_rank": 0},
        rank1_kwargs={"world_size": 2, "rank_id": 1, "owner_rank": 2},
    )
    assert isinstance(err0, mod.SharedSegmentError)
    assert isinstance(err1, mod.SharedSegmentError)
    assert "rank 1" in str(err0) and "owner rank 2" in str(err0)
    assert str(err0) == str(err1)


def test_single_rank_mismatched_world_size_uses_process_group_to_sync():
    mod, _, err0, err1 = _run_two_rank_collective(
        rank0_kwargs={"world_size": 1, "rank_id": 0, "owner_ranks": [0]},
        rank1_kwargs={"world_size": 2, "rank_id": 1, "owner_ranks": [0]},
    )
    assert isinstance(err0, mod.SharedSegmentError)
    assert isinstance(err1, mod.SharedSegmentError)
    assert "rank 0" in str(err0) and "world_size (1)" in str(err0)
    assert str(err0) == str(err1)


def test_single_rank_unexpected_kwarg_and_conflicting_group_sync():
    mod, _, err0, err1 = _run_two_rank_collective(
        rank0_kwargs={"world_size": 2, "rank_id": 0, "owner_ranks": [0]},
        rank1_kwargs={
            "world_size": 2,
            "rank_id": 1,
            "owner_ranks": [0],
            "bogus_kw": 123,
        },
    )
    assert isinstance(err0, mod.SharedSegmentError)
    assert isinstance(err1, mod.SharedSegmentError)
    assert "bogus_kw" in str(err0)
    assert str(err0) == str(err1)

    mod, _, err0, err1 = _run_two_rank_collective(
        rank0_kwargs={"world_size": 2, "rank_id": 0, "owner_ranks": [0]},
        rank1_kwargs={
            "world_size": 2,
            "rank_id": 1,
            "owner_ranks": [0],
            "tp_group": object(),
        },
    )
    assert isinstance(err0, mod.SharedSegmentError)
    assert isinstance(err1, mod.SharedSegmentError)
    assert "deprecated alias" in str(err0)
    assert str(err0) == str(err1)


def test_single_rank_extra_positional_arg_syncs():
    mod, _, err0, err1 = _run_two_rank_collective(
        rank0_kwargs={"world_size": 2, "rank_id": 0, "owner_ranks": [0]},
        rank1_args=(2, 1, [0], 0, "_COORDINATOR", True, False, "extra"),
    )
    assert isinstance(err0, mod.SharedSegmentError)
    assert isinstance(err1, mod.SharedSegmentError)
    assert "positional" in str(err0)
    assert str(err0) == str(err1)


def test_detached_host_view_keeps_segment_alive():
    import gc
    import weakref

    torch = pytest.importorskip("torch")
    mod, stub = _load_shared_segment_module()
    blocks = {"k": {"count": 2, "shape": (4, 4), "dtype": torch.float32}}

    seg = mod.create_shared_segment("seg", blocks, world_size=1, rank_id=0)
    backing = bytearray(seg.total_size())
    base = ctypes.addressof((ctypes.c_char * len(backing)).from_buffer(backing))
    seg._segment._base = base
    assert isinstance(seg._segment, stub)
    views = seg.tensors("k")
    assert views[0]._mooncake_segment is seg
    assert views[0].untyped_storage()._mooncake_segment is seg
    views[0][0, 0] = 1.5
    detached = views[0].detach()
    derived = views[0].data
    assert detached[0, 0].item() == 1.5
    assert derived.untyped_storage()._mooncake_segment is seg
    seg_ref = weakref.ref(seg)
    del views, derived, seg
    gc.collect()
    assert seg_ref() is not None
    assert detached.shape == (4, 4)
    del detached
    gc.collect()
    assert seg_ref() is None


def test_device_ptr_view_attaches_holder_to_storage(monkeypatch):
    torch = pytest.importorskip("torch")
    mod, _ = _load_shared_segment_module()
    calls = []

    class _FakeC:
        @staticmethod
        def _construct_storage_from_data_pointer(ptr, device, nbytes):
            calls.append((ptr, device, nbytes))
            return torch.UntypedStorage(nbytes)

    fake_npu = types.ModuleType("torch_npu")
    fake_npu._C = _FakeC
    monkeypatch.setitem(sys.modules, "torch_npu", fake_npu)
    real_device = torch.device
    monkeypatch.setattr(mod.torch, "device", lambda spec: real_device("cpu"))

    holder = object()
    view = mod._tensor_from_device_ptr(0x1000, 64, (4, 4), torch.float32, 0, holder)

    assert calls == [(0x1000, torch.device("cpu"), 64)]
    assert view.shape == (4, 4)
    assert view._mooncake_segment is holder
    assert view.untyped_storage()._mooncake_segment is holder
    assert view.data.untyped_storage()._mooncake_segment is holder
