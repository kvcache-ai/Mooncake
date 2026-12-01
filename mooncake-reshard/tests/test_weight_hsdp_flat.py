from dataclasses import replace
import ctypes
import json
from itertools import product
from math import prod
import struct

import pytest

from global_placement_helpers import global_placement, runtime_bindings
from mooncake.reshard.weight import (
    FlatSplitAxis,
    ParallelRank,
    PlacementFragment,
    SplitAxis,
    TensorDescriptor,
    ReplicatedAxis,
    WeightPlacementManifest,
    ParallelTopology,
    bind_logical_transfer_plan,
    weight_placement_from_json,
    weight_placement_to_json,
    flat_interval_fragments,
    plan_placement_transfer,
    plan_placement_transfer_to_local_target,
    plan_weight_upload,
    plan_stored_transfer_to_target_placement,
)
from model_weight_store.helpers import (
    RuntimeInputs,
    make_weight_store,
    upload_all,
    load_all,
)


def tensor(axes, shape=(3, 5)):
    return TensorDescriptor(
        tensor_id="w",
        global_shape=shape,
        dtype="float32",
        itemsize=4,
        shard_dims=tuple(sorted(a.dim for a in axes if isinstance(a, SplitAxis))),
        layout_fingerprint="c-order-v1",
        parallel_axes=axes,
    )


def placement(t, fragments, ranks, name="source"):
    return global_placement(
        resource_id="model",
        revision="v1",
        placement_set_id=name,
        tensors=(t,),
        fragments=fragments,
        ranks=ranks,
    )


def full_target(shape=(3, 5)):
    t = tensor((), shape)
    f = PlacementFragment(
        "w", (0,) * len(shape), shape, 4 * prod(shape), ParallelRank()
    )
    return placement(t, [f], [ParallelRank()], "target")


@pytest.mark.parametrize("order", ["shard_major", "replica_major"])
def test_hsdp_public_planner_and_store(order):
    t = tensor((SplitAxis("dp", 0, replicas=2, replica_order=order),), (4, 5))
    ranks = [ParallelRank(dp=d) for d in range(4)]
    fragments = [
        PlacementFragment(
            "w",
            ((d // 2 if order == "shard_major" else d % 2) * 2, 0),
            (2, 5),
            40,
            rank,
        )
        for d, rank in enumerate(ranks)
    ]
    source = placement(t, fragments, ranks)
    target = full_target((4, 5))
    plan = plan_placement_transfer(source, target)
    assert plan.total_bytes == 80
    upload = plan_weight_upload(source, runtime_bindings(source, instance_prefix="src"))
    assert sum(op.target.nbytes for op in upload.operations) == 80
    assert {op.source_placement.rank.dp for op in upload.operations} == (
        {0, 2} if order == "shard_major" else {0, 1}
    )
    assert (
        plan_stored_transfer_to_target_placement(upload.manifest, target).total_bytes
        == 80
    )
    with pytest.raises(ValueError):
        placement(t, fragments[:-1], ranks)


def test_flat_cross_row_public_planner_and_store():
    t = tensor((FlatSplitAxis("dp"),))
    ranks = [ParallelRank(dp=d) for d in range(2)]
    lowered = [
        flat_interval_fragments(t, rank=ranks[d], start=a, end=b)
        for d, (a, b) in enumerate([(0, 8), (8, 15)])
    ]
    source = placement(t, [f for group in lowered for f, _ in group], ranks)
    assert [(f.global_offset, f.local_shape, offset) for f, offset in lowered[0]] == [
        ((0, 0), (1, 5), 0),
        ((1, 0), (1, 3), 20),
    ]
    target = full_target()
    assert plan_placement_transfer(source, target).total_bytes == 60
    upload = plan_weight_upload(
        source, runtime_bindings(source, instance_prefix="flat")
    )
    assert upload.manifest.tensors == (t,)
    assert (
        plan_stored_transfer_to_target_placement(upload.manifest, target).total_bytes
        == 60
    )
    assert plan_placement_transfer(target, source).total_bytes == 60


def test_flat_empty_shards_and_padding():
    t = tensor((FlatSplitAxis("dp", replicas=2),), (1, 2))
    ranks = [ParallelRank(dp=d) for d in range(8)]
    fragments = []
    for d, rank in enumerate(ranks):
        shard = d // 2
        fragments.extend(
            f
            for f, _ in flat_interval_fragments(
                t,
                rank=rank,
                start=min(shard, 2),
                end=min(shard + 1, 2),
                storage_offset_bytes=16,
                storage_nbytes=32,
            )
        )
    source = placement(t, fragments, ranks)
    assert plan_placement_transfer(source, full_target((1, 2))).total_bytes == 8


def test_hsdp_store_rejects_generation_mixture():
    t = tensor((SplitAxis("dp", 0, replicas=2),), (4, 5))
    ranks = [ParallelRank(dp=d) for d in range(4)]
    source = placement(
        t,
        [
            PlacementFragment("w", (d // 2 * 2, 0), (2, 5), 40, r)
            for d, r in enumerate(ranks)
        ],
        ranks,
    )
    bindings = runtime_bindings(source, instance_prefix="src")
    mixed = tuple(
        replace(b, generation=2)
        if b.participant_id.endswith("d2-p0-e0-t0")
        or b.participant_id.endswith("d3-p0-e0-t0")
        else b
        for b in bindings
    )
    with pytest.raises(ValueError, match="generation"):
        plan_weight_upload(source, mixed)


def expected_bytes(fragment, shape):
    values = []
    for local in product(*(range(n) for n in fragment.local_shape)):
        index = 0
        for size, offset, coordinate in zip(shape, fragment.global_offset, local):
            index = index * size + offset + coordinate
        values.append(index + 1)
    return struct.pack(f"{len(values)}I", *values)


def cpu_inputs(manifest, *, initialize=False):
    owners = {
        f.fragment_id: ctypes.create_string_buffer(f.nbytes + 32)
        for f in manifest.fragments
    }
    bindings = runtime_bindings(
        manifest,
        instance_prefix=manifest.placement_set_id,
        address_for_fragment=lambda _, f: ctypes.addressof(owners[f.fragment_id]) + 16,
    )
    bindings = tuple(
        replace(
            b,
            fragments=tuple(
                replace(
                    f,
                    device="cpu",
                    storage_address=f.address - 16,
                    storage_nbytes=f.nbytes + 32,
                    storage_offset_bytes=16,
                    owner=owners[f.placement_fragment_id],
                )
                for f in b.fragments
            ),
        )
        for b in bindings
    )
    if initialize:
        for f in manifest.fragments:
            ctypes.memmove(
                ctypes.addressof(owners[f.fragment_id]) + 16,
                expected_bytes(f, manifest.tensors[0].global_shape),
                f.nbytes,
            )
    return RuntimeInputs(manifest, bindings), owners


def assert_cpu_bytes(inputs, owners):
    fragments = {f.fragment_id: f for f in inputs.placement.fragments}
    for b in inputs.bindings:
        for f in b.fragments:
            assert ctypes.string_at(f.address, f.nbytes) == expected_bytes(
                fragments[f.placement_fragment_id],
                inputs.placement.tensors[0].global_shape,
            )
    for owner in owners.values():
        assert owner.raw[:16] == bytes(16)
        assert owner.raw[-16:] == bytes(16)


def mixed_flat_manifest(
    order, replicas=2, shape=(4, 6), dp_shards=3, tp=2, name="flat"
):
    axes = (FlatSplitAxis("dp", replicas=replicas, replica_order=order),)
    if tp > 1:
        axes += (SplitAxis("tp", 0),)
    t = tensor(axes, shape)
    ranks = [
        ParallelRank(dp=d, tp=p) for d in range(dp_shards * replicas) for p in range(tp)
    ]
    fragments = []
    for rank in ranks:
        shard = rank.dp // replicas if order == "shard_major" else rank.dp % dp_shards
        local = (shape[0] // tp,) + shape[1:]
        start = shard * prod(local) // dp_shards
        end = (shard + 1) * prod(local) // dp_shards
        lowered = flat_interval_fragments(
            t,
            rank=rank,
            start=start,
            end=end,
            region_offset=(rank.tp * local[0],) + (0,) * (len(shape) - 1),
            region_shape=local,
            storage_offset_bytes=16,
            storage_nbytes=(end - start) * 4 + 32,
        )
        assert [offset for _, offset in lowered] == [
            16 + sum(f.nbytes for f, _ in lowered[:index])
            for index in range(len(lowered))
        ]
        fragments.extend(f for f, _ in lowered)
    return placement(t, fragments, ranks, name)


@pytest.mark.parametrize("order", ["shard_major", "replica_major"])
@pytest.mark.parametrize("target_kind", ["tp", "flat", "hsdp", "replicated_dp"])
def test_cpu_direct_and_committed_store_roundtrip(order, target_kind):
    source, source_owners = cpu_inputs(mixed_flat_manifest(order), initialize=True)
    if target_kind in {"flat", "hsdp"}:
        target_manifest = mixed_flat_manifest(
            order,
            replicas=1 if target_kind == "flat" else 2,
            dp_shards=2,
            tp=1,
            name="target",
        )
    else:
        t = tensor(
            (SplitAxis("tp", 1),) if target_kind == "tp" else (ReplicatedAxis("dp"),),
            (4, 6),
        )
        ranks = (
            [ParallelRank(tp=p) for p in range(3)]
            if target_kind == "tp"
            else [ParallelRank(dp=d) for d in range(2)]
        )
        fragments = [
            PlacementFragment(
                "w",
                (0, rank.tp * 2) if target_kind == "tp" else (0, 0),
                (4, 2) if target_kind == "tp" else (4, 6),
                32 if target_kind == "tp" else 96,
                rank,
            )
            for rank in ranks
        ]
        target_manifest = placement(t, fragments, ranks, "target")
    target, target_owners = cpu_inputs(target_manifest)
    logical = plan_placement_transfer(source.placement, target.placement)
    assert logical.total_bytes == 96 * (
        2 if target_kind in {"hsdp", "replicated_dp"} else 1
    )
    source_ids = {e.participant_id for e in logical.source_executors}
    executable = bind_logical_transfer_plan(
        logical,
        source_bindings=tuple(
            b for b in source.bindings if b.participant_id in source_ids
        ),
        target_bindings=target.bindings,
    )
    for op in executable.operations:
        for src, dst, size in op.iter_segments(max_segments=1000):
            ctypes.memmove(op.target.address + dst, op.source.address + src, size)
    assert_cpu_bytes(target, target_owners)
    _, store = make_weight_store()
    upload = store.plan_upload(source.placement, source.bindings)
    receipts = upload_all(store, upload, source)
    store.commit_upload(upload, receipts)
    stored = store.load_manifest(upload.manifest.manifest_key)
    assert stored.tensors == source.placement.tensors
    target, target_owners = cpu_inputs(target_manifest)
    load_all(store, store.plan_load(stored, target.placement, target.bindings), target)
    assert_cpu_bytes(target, target_owners)
    assert source_owners


def test_hsdp_rejects_partial_replica_union_and_nondivisible_topology():
    t = tensor((SplitAxis("dp", 0, replicas=2, replica_order="replica_major"),), (4, 5))
    ranks = [ParallelRank(dp=d) for d in range(4)]
    partial = [
        PlacementFragment("w", (0 if d < 2 else 2, 0), (1, 5), 20, r)
        for d, r in enumerate(ranks)
    ]
    with pytest.raises(ValueError, match="fully covered"):
        placement(t, partial, ranks)
    with pytest.raises(ValueError, match="divide"):
        placement(t, [PlacementFragment("w", (0, 0), (4, 5), 80, ranks[0])], ranks[:3])


def test_hsdp_rejects_missing_replica_topology_participants():
    t = tensor((SplitAxis("dp", 0, replicas=2, replica_order="replica_major"),), (4, 5))
    ranks = [ParallelRank(dp=d) for d in range(2)]
    source = full_target((4, 5))
    topology = ParallelTopology(
        dp_size=4,
        tp_size=1,
        pp_size=1,
        ep_size=1,
        participants=tuple(
            replace(
                source.topology.participants[0], participant_id=f"rank-{r.dp}", rank=r
            )
            for r in ranks
        ),
    )
    with pytest.raises(ValueError, match="fully covered"):
        WeightPlacementManifest.from_fragments(
            resource_id="model",
            revision="v1",
            weight_generation=1,
            placement_set_id="source",
            topology=topology,
            tensors=(t,),
            fragments=tuple(
                PlacementFragment("w", (r.dp * 2, 0), (2, 5), 40, r) for r in ranks
            ),
        )


@pytest.mark.parametrize(
    "axis", [SplitAxis("dp", 0, replicas=2), FlatSplitAxis("dp", replicas=2)]
)
def test_new_axis_wire_roundtrip_is_strict(axis):
    t = tensor((axis,), (4, 5))
    ranks = [ParallelRank(dp=d) for d in range(4)]
    fragments = [
        PlacementFragment("w", (d // 2 * 2, 0), (2, 5), 40, r)
        for d, r in enumerate(ranks)
    ]
    source = placement(t, fragments, ranks)
    encoded = weight_placement_to_json(source)
    assert weight_placement_from_json(encoded) == source
    payload = json.loads(encoded)
    payload["tensors"][0]["parallel_axes"][0]["unexpected"] = 0
    with pytest.raises(ValueError, match="schema"):
        weight_placement_from_json(json.dumps(payload))


@pytest.mark.parametrize(
    "factory",
    [
        lambda: SplitAxis("dp", 0, replicas=True),
        lambda: FlatSplitAxis("dp", replicas=0),
        lambda: FlatSplitAxis("dp", replica_order="unknown"),
        lambda: FlatSplitAxis("ep"),
        lambda: FlatSplitAxis("tp"),
    ],
)
def test_invalid_replica_contract(factory):
    with pytest.raises(ValueError):
        factory()


@pytest.mark.parametrize(
    "generations, expected",
    [
        ((1, 1, 2, 1), {0, 1}),
        ((1, 2, 3, 3), {2, 3}),
        ((1, 2, 1, 2), None),
        ((1, 1, 2, 2), None),
    ],
)
def test_hsdp_store_generation_units(generations, expected):
    t = tensor((SplitAxis("dp", 0, replicas=2, replica_order="replica_major"),), (4, 5))
    ranks = [ParallelRank(dp=d) for d in range(4)]
    source = placement(
        t,
        [
            PlacementFragment("w", (d % 2 * 2, 0), (2, 5), 40, r)
            for d, r in enumerate(ranks)
        ],
        ranks,
    )
    bindings = tuple(
        replace(b, generation=generations[part.rank.dp])
        for b, part in zip(
            runtime_bindings(source, instance_prefix="src"), source.parts
        )
    )
    if expected is None:
        with pytest.raises(ValueError, match="generation"):
            plan_weight_upload(source, bindings)
    else:
        upload = plan_weight_upload(source, bindings)
        assert {op.source_placement.rank.dp for op in upload.operations} == expected


def test_hsdp_target_replica_selects_one_whole_source_replica():
    source = mixed_flat_manifest("replica_major")
    target = mixed_flat_manifest("replica_major", dp_shards=2, tp=1, name="target")
    logical = plan_placement_transfer(source, target)
    by_target_replica = {}
    for operation in logical.operations:
        by_target_replica.setdefault(operation.target.rank.dp // 2, set()).add(
            operation.source.rank.dp // 3
        )
    assert by_target_replica == {0: {0}, 1: {1}}


def test_legacy_split_explicit_defaults_normalize_wire_and_identity():
    t = tensor((SplitAxis("tp", 0),), (4, 5))
    source = placement(
        t,
        [PlacementFragment("w", (0, 0), (4, 5), 80, ParallelRank())],
        [ParallelRank()],
    )
    encoded = weight_placement_to_json(source)
    payload = json.loads(encoded)
    payload["tensors"][0]["parallel_axes"][0].update(
        replicas=1, replica_order="shard_major"
    )
    decoded = weight_placement_from_json(json.dumps(payload))
    assert weight_placement_to_json(decoded) == encoded
    assert decoded.placement_id == source.placement_id
    assert decoded.digest == source.digest


def test_hsdp_replica_geometry_allows_different_fragment_tiling():
    t = tensor((SplitAxis("dp", 0, replicas=2),), (4, 5))
    ranks = [ParallelRank(dp=d) for d in range(4)]
    fragments = [
        PlacementFragment("w", (d // 2 * 2, 0), (2, 5), 40, ranks[d]) for d in (0, 2)
    ]
    fragments += [
        PlacementFragment("w", (d // 2 * 2 + row, 0), (1, 5), 20, ranks[d])
        for d in (1, 3)
        for row in range(2)
    ]
    source = placement(t, fragments, ranks)
    assert plan_placement_transfer(source, full_target((4, 5))).total_bytes == 80


@pytest.mark.parametrize(
    "source_sizes,target_sizes", [((2, 2), (2, 2)), ((2, 3), (3, 2)), ((1, 2), (2, 3))]
)
@pytest.mark.parametrize("missing", [False, True])
@pytest.mark.parametrize("local", [False, True])
def test_multiaxis_replica_coordinates(source_sizes, target_sizes, missing, local):
    t = tensor((ReplicatedAxis("pp"), ReplicatedAxis("ep")), (2, 2))

    def manifest(sizes, name):
        ranks = [
            ParallelRank(pp=p, ep=e) for p in range(sizes[0]) for e in range(sizes[1])
        ]
        if missing and name == "source":
            ranks = [r for r in ranks if (r.pp, r.ep) != (0, 0)]
        fragments = [PlacementFragment("w", (0, 0), (2, 2), 16, r) for r in ranks]
        return placement(t, fragments, ranks, name)

    source = manifest(source_sizes, "source")
    target = manifest(target_sizes, "target")
    plans = (
        [
            plan_placement_transfer_to_local_target(source, target, p.participant_id)
            for p in target.topology.participants
        ]
        if local
        else [plan_placement_transfer(source, target)]
    )
    available = {(p.rank.pp, p.rank.ep) for p in source.topology.participants}
    for op in (op for plan in plans for op in plan.operations):
        expected = (
            op.target.rank.pp % source_sizes[0],
            op.target.rank.ep % source_sizes[1],
        )
        if expected not in available:
            expected = min(available, key=lambda pair: (pair[1], pair[0]))
        assert (op.source.rank.pp, op.source.rank.ep) == expected
    assert (
        sum(plan.total_bytes for plan in plans)
        == 16 * target_sizes[0] * target_sizes[1]
    )


@pytest.mark.parametrize(
    "axis", [SplitAxis("dp", 0, replicas=2), FlatSplitAxis("dp", replicas=2)]
)
@pytest.mark.parametrize("order", ["shard_major", "replica_major"])
def test_multiaxis_hsdp_replica_selection(axis, order):
    axis = replace(axis, replica_order=order)
    t = tensor((axis, ReplicatedAxis("pp"), ReplicatedAxis("ep")), (4, 2))
    ranks = [
        ParallelRank(dp=d, pp=p, ep=e)
        for d in range(4)
        for p in range(2)
        for e in range(2)
    ]
    fragments = [
        PlacementFragment(
            "w",
            ((r.dp // 2 if order == "shard_major" else r.dp % 2) * 2, 0),
            (2, 2),
            16,
            r,
        )
        for r in ranks
    ]
    source = placement(t, fragments, ranks)
    target = placement(t, fragments, ranks, "target")
    logical = plan_placement_transfer(source, target)
    for op in logical.operations:
        assert (
            (
                op.source.rank.dp % 2
                if order == "shard_major"
                else op.source.rank.dp // 2
            ),
            op.source.rank.pp,
            op.source.rank.ep,
        ) == (
            (
                op.target.rank.dp % 2
                if order == "shard_major"
                else op.target.rank.dp // 2
            ),
            op.target.rank.pp,
            op.target.rank.ep,
        )
    source_inputs, owners = cpu_inputs(source, initialize=True)
    target_inputs, target_owners = cpu_inputs(target)
    executable = bind_logical_transfer_plan(
        logical,
        source_bindings=source_inputs.bindings,
        target_bindings=target_inputs.bindings,
    )
    for op in executable.operations:
        for src, dst, size in op.iter_segments(max_segments=1000):
            ctypes.memmove(op.target.address + dst, op.source.address + src, size)
    assert_cpu_bytes(target_inputs, target_owners)
    assert owners
