from __future__ import annotations

import ctypes
import gc
import pickle
import weakref
from dataclasses import replace

import pytest

from mooncake.reshard.contracts import RuntimeBindingFragment
from mooncake.reshard.transfer_engine import (
    RegisteredTransferEngine,
    TransferCompletionUnknownError,
)
from mooncake.reshard.weight.dense_bindings import (
    DenseBindingGeometry,
    DenseBindingSnapshot,
)
from mooncake.reshard.weight.direct_targets import RegisteredDenseTargets
from model_weight_te.test_direct_targets import binding, fragment
from reshard_transfer_engine.test_registered import CopyEngine


class Owner:
    def __repr__(self):
        raise AssertionError("Owner repr must never be called")

    def __eq__(self, other):
        raise AssertionError("Owner equality must never be called")


def snapshot(view, **changes):
    values = dict(
        geometry=DenseBindingGeometry(
            (view.placement_fragment_id,),
            (view.fragment_id,),
            (view.worker_id,),
            (view.endpoint,),
        ),
        allocations=((view.storage_address, view.storage_nbytes, view.owner),),
        allocation_indices=(0,),
        addresses=(view.address,),
        nbytes=(view.nbytes,),
        devices=(view.device,),
        itemsizes=(view.itemsize,),
        local_shapes=(view.local_shape,),
        strides_bytes=(view.strides_bytes,),
        storage_offsets=(view.storage_offset_bytes,),
    )
    values.update(changes)
    return DenseBindingSnapshot(**values)


def test_public_snapshot_copy_and_no_fragment_construction(monkeypatch):
    owner = ctypes.create_string_buffer(16)
    view = binding(owner)
    source = ctypes.create_string_buffer(b"abcdef")
    transport = RegisteredTransferEngine(CopyEngine(), endpoint="local")
    targets = RegisteredDenseTargets(transport)
    count = 0
    original = RuntimeBindingFragment.__post_init__

    def counted(self):
        nonlocal count
        count += 1
        original(self)

    monkeypatch.setattr(RuntimeBindingFragment, "__post_init__", counted)
    observed = []
    for _ in range(3):
        current = snapshot(view)
        targets.begin(current)
        targets.read_dense(
            "remote",
            ctypes.addressof(source),
            6,
            [fragment()],
            1,
            validate_row=lambda i, s: observed.append((i, s.addresses[i])),
        )
        targets.end(retain_registration=True)
        assert targets._snapshot is None and not targets.bindings
    targets.release()
    assert count == 0
    assert observed == [(0, view.address)] * 3
    assert owner.raw[1:4] == b"abc" and owner.raw[6:9] == b"def"


@pytest.mark.parametrize(
    "column,value",
    [
        ("addresses", True),
        ("addresses", 0),
        ("addresses", 2**64),
        ("nbytes", False),
        ("nbytes", 0),
        ("itemsizes", True),
        ("allocation_indices", True),
        ("allocation_indices", -1),
        ("storage_offsets", True),
        ("storage_offsets", 2**64),
        ("devices", ""),
        ("devices", 7),
        ("local_shapes", (2, True)),
        ("local_shapes", (0, 3)),
        ("strides_bytes", (5, False)),
        ("strides_bytes", (0, 1)),
        ("strides_bytes", (6, 2)),
        ("strides_bytes", (16, 1)),
    ],
)
def test_strict_fields_rejected_before_registration(column, value):
    owner = ctypes.create_string_buffer(16)
    engine = CopyEngine()
    targets = RegisteredDenseTargets(RegisteredTransferEngine(engine, endpoint="local"))
    with pytest.raises((ValueError, TypeError)):
        targets.begin(snapshot(binding(owner), **{column: (value,)}))
    assert engine.registrations == [] and engine.calls == []


def test_u64_and_singleton_normalization():
    owner = object()
    base = 2**63 + 100
    view = RuntimeBindingFragment(
        "v", "r", base, 6, "w", "e", "cpu", 1, (1, 6), (0, 1), base, 6, 0, owner
    )
    current = snapshot(view, strides_bytes=((0, 1),))
    assert current.addresses == (base,)
    assert current.strides_bytes == ((6, 1),)


def test_input_columns_and_allocation_table_are_frozen():
    owner = ctypes.create_string_buffer(16)
    view = binding(owner)
    addresses, shapes = [view.address], [[2, 3]]
    allocations = [[view.storage_address, 16, owner]]
    current = snapshot(
        view, addresses=addresses, local_shapes=shapes, allocations=allocations
    )
    addresses[0] = 0
    shapes[0][0] = 9000
    allocations[0][2] = None
    assert current.addresses == (view.address,)
    assert current.local_shapes == ((2, 3),)
    assert current.allocations[0][2] is owner


def test_conflicting_owners_and_duplicate_ids_rejected():
    owner = ctypes.create_string_buffer(16)
    view = binding(owner)
    with pytest.raises(ValueError, match="Conflicting"):
        snapshot(
            view,
            allocations=(
                (view.storage_address, 16, owner),
                (view.storage_address, 16, object()),
            ),
        )
    with pytest.raises(ValueError, match="Duplicate"):
        DenseBindingGeometry(("v", "v"), ("r", "r2"), ("w", "w"), ("e", "e"))


def test_freshness_preflight_and_explicit_callback():
    owner = ctypes.create_string_buffer(18000)
    view = binding(owner, shape=(9000, 1), strides=(2, 1), offset=0)
    engine = CopyEngine()
    targets = RegisteredDenseTargets(RegisteredTransferEngine(engine, endpoint="local"))
    targets.begin(snapshot(view))

    def changed(index, current):
        raise TypeError("mutation")

    with pytest.raises(TypeError, match="mutation"):
        targets.read_dense(
            "remote",
            1024,
            9000,
            [fragment(rows=9000, columns=1, width=1)],
            1,
            validate_row=changed,
        )
    assert engine.calls == []
    with pytest.raises(TypeError, match="validate_row"):
        targets.read_dense("remote", 1024, 9000, [], 1, validate_target=lambda _: None)
    targets.end()


def test_second_batch_unknown_pins_owner_and_stays_poisoned():
    engine = CopyEngine()
    engine.unknown_call = 2
    transport = RegisteredTransferEngine(engine, endpoint="local")
    targets = RegisteredDenseTargets(transport)
    source = ctypes.create_string_buffer(9000)
    owner = ctypes.create_string_buffer(18000)
    owner_ref = weakref.ref(owner)
    current = snapshot(binding(owner, shape=(9000, 1), strides=(2, 1), offset=0))
    targets.begin(current)
    with pytest.raises(TransferCompletionUnknownError):
        targets.read_dense(
            "remote",
            ctypes.addressof(source),
            9000,
            [fragment(rows=9000, columns=1, width=1)],
            1,
        )
    del current, owner
    gc.collect()
    assert owner_ref() is not None and targets.poisoned
    with pytest.raises(RuntimeError):
        targets.release()
    assert len(engine.calls) == 2
    assert transport.executor.pending_transfer_ids()
    assert transport.drain_pending()
    assert owner_ref() is not None
    engine.ticket.status = "FAILED_DRAINED"
    assert transport.drain_pending() == ()
    assert targets.poisoned
    with pytest.raises(RuntimeError):
        targets.end()
    transport.close()
    del targets
    gc.collect()
    assert owner_ref() is None


def test_successful_end_releases_generation_owner():
    owner = ctypes.create_string_buffer(16)
    owner_ref = weakref.ref(owner)
    targets = RegisteredDenseTargets(
        RegisteredTransferEngine(CopyEngine(), endpoint="local")
    )
    current = snapshot(binding(owner))
    targets.begin(current)
    del owner, current
    targets.end()
    gc.collect()
    assert owner_ref() is None


def test_snapshot_process_local_owner_boundary():
    view = RuntimeBindingFragment(
        "v", "r", 1000, 6, "w", "e", "cpu", 1, (2, 3), (3, 1), 1000, 6, 0, Owner()
    )
    current = snapshot(view)
    with pytest.raises(TypeError, match="process-local"):
        pickle.dumps(current)
    repr(current)
    assert current != snapshot(view)
    assert pickle.loads(pickle.dumps(current.geometry)) == current.geometry
    assert pickle.loads(pickle.dumps(view)).owner is None


def test_same_address_replacement_reconciles_owner_identity():
    class Holder:
        pass

    memory = ctypes.create_string_buffer(16)
    old, new = Holder(), Holder()
    old_ref = weakref.ref(old)
    view = replace(binding(memory), owner=old)
    engine = CopyEngine()
    targets = RegisteredDenseTargets(RegisteredTransferEngine(engine, endpoint="local"))
    current = snapshot(view)
    targets.begin(current)
    targets.end(retain_registration=True)
    address = view.storage_address
    replacement = snapshot(replace(view, owner=new))
    del current, view, old
    gc.collect()
    assert old_ref() is not None
    targets.begin(replacement)
    gc.collect()
    assert old_ref() is None
    assert engine.unregistrations == [address]
    assert len(engine.registrations) == 2
    targets.end()


@pytest.mark.parametrize(
    "column,value",
    [
        ("local_shapes", range(2)),
        ("strides_bytes", range(2)),
        ("local_shapes", 3),
        ("strides_bytes", 3),
    ],
)
def test_nested_sequence_contract_is_not_widened(column, value):
    owner = ctypes.create_string_buffer(16)
    with pytest.raises(ValueError):
        snapshot(binding(owner), **{column: (value,)})


@pytest.mark.parametrize(
    "snap_override,frag_override",
    [
        ({"addresses": (True,)}, {"address": True}),
        ({"nbytes": (False,)}, {"nbytes": False}),
        ({"itemsizes": (True,)}, {"itemsize": True}),
        ({"storage_offsets": (True,)}, {"storage_offset_bytes": True}),
        ({"local_shapes": ((2, True),)}, {"local_shape": (2, True)}),
        ({"strides_bytes": ((3, False),)}, {"strides_bytes": (3, False)}),
        ({"strides_bytes": ((0, 1),)}, {"strides_bytes": (0, 1)}),
        ({"devices": ("",)}, {"device": ""}),
        ({"addresses": (123456,)}, {"address": 123456}),
        ({"nbytes": (17,)}, {"nbytes": 17}),
    ],
)
def test_snapshot_exact_value_error_parity_with_runtime_binding_fragment(
    snap_override, frag_override
):
    owner = ctypes.create_string_buffer(16)
    view = binding(owner)
    with pytest.raises(ValueError) as frag_exc:
        replace(view, **frag_override)
    with pytest.raises(ValueError) as snap_exc:
        snapshot(view, **snap_override)
    assert str(snap_exc.value) == str(frag_exc.value)


@pytest.mark.parametrize(
    "changes,expected_message",
    [
        (
            {"local_shapes": ((6,),), "strides_bytes": ((1,),)},
            "Canonical target views must be rank two",
        ),
        (
            {"local_shapes": ((1, 2, 3),), "strides_bytes": ((6, 3, 1),)},
            "Canonical target views must be rank two",
        ),
        (
            {"strides_bytes": ((6, 2),)},
            "Target innermost dimension must have unit stride",
        ),
        ({"strides_bytes": ((16, 1),)}, "Target view exceeds its allocation"),
        ({"allocation_indices": (True,)}, "Invalid allocation index"),
        ({"allocation_indices": (1,)}, "Invalid allocation index"),
    ],
)
def test_snapshot_rank2_and_index_exact_error_messages(changes, expected_message):
    owner = ctypes.create_string_buffer(16)
    with pytest.raises(ValueError) as exc:
        snapshot(binding(owner), **changes)
    assert str(exc.value) == expected_message


@pytest.mark.parametrize(
    "shape,raw_stride,itemsize,expected_stride,cap",
    [
        ((1, 1), (0, 0), 2, (2, 2), 16),
        ((1, 1), (2, 2), 2, (2, 2), 16),
        ((4, 1), (8, 0), 2, (8, 2), 32),
        ((4, 1), (8, 2), 2, (8, 2), 32),
        ((1, 6), (0, 2), 2, (12, 2), 16),
        ((1, 6), (12, 2), 2, (12, 2), 16),
    ],
)
def test_singleton_stride_normalization_tuple_and_mutable_list_freezing(
    shape, raw_stride, itemsize, expected_stride, cap
):
    owner = ctypes.create_string_buffer(cap)
    base = ctypes.addressof(owner)
    view = RuntimeBindingFragment(
        "v",
        "r",
        base,
        shape[0] * shape[1] * itemsize,
        "w",
        "e",
        "cpu",
        itemsize,
        shape,
        raw_stride,
        base,
        cap,
        0,
        owner,
    )
    assert view.strides_bytes == expected_stride
    snap_tuple = snapshot(view, local_shapes=(shape,), strides_bytes=(raw_stride,))
    assert (snap_tuple.local_shapes, snap_tuple.strides_bytes) == (
        (shape,),
        (expected_stride,),
    )

    shape_list, stride_list = [list(shape)], [list(raw_stride)]
    snap_list = snapshot(view, local_shapes=shape_list, strides_bytes=stride_list)
    shape_list[0][0] = stride_list[0][0] = 999
    assert (snap_list.local_shapes, snap_list.strides_bytes) == (
        (shape,),
        (expected_stride,),
    )
    assert type(snap_list.local_shapes[0]) is tuple
    assert type(snap_list.strides_bytes[0]) is tuple
