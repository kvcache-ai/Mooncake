#!/usr/bin/env python3
"""Validate snapshot upload and cross-TP loads through a real RS daemon.

Run with MOONCAKE_STORE_BACKEND=rs and --daemon-addr pointing to an isolated
dummy client server. Buffers are CPU allocations; this is not a GPU/RDMA test.
"""

from __future__ import annotations

import argparse
import ctypes
from dataclasses import replace
from pathlib import Path
import sys
from uuid import uuid4


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--daemon-addr", required=True)
    parser.add_argument("--keyspace", required=True)
    args = parser.parse_args()

    from mooncake.store import (
        MooncakeDistributedStore,
        MooncakeHostMemAllocator,
        WeightSnapshotDescriptor,
        WeightStore,
    )

    root = Path(__file__).resolve().parents[5]
    sys.path.insert(0, str(root / "mooncake-reshard" / "tests"))
    from model_weight_store.helpers import (
        allocation_guards_for_bindings,
        bound_fragments,
        rebuild_runtime_inputs,
        source_manifests,
        target_manifests,
    )

    allocator = MooncakeHostMemAllocator()
    allocations = []

    def shared_buffers(inputs):
        updates = {}
        for binding in inputs.bindings:
            fragments = []
            for fragment in binding.fragments:
                pointer = allocator.alloc(fragment.nbytes)
                allocations.append(pointer)
                ctypes.memmove(pointer, fragment.address, fragment.nbytes)
                owner = (ctypes.c_ubyte * fragment.nbytes).from_address(pointer)
                fragments.append(
                    replace(
                        fragment,
                        address=pointer,
                        storage_address=pointer,
                        storage_nbytes=fragment.nbytes,
                        storage_offset_bytes=0,
                        device="cpu",
                        owner=owner,
                    )
                )
            updates[binding.participant_id] = tuple(fragments)
        return rebuild_runtime_inputs(inputs, binding_fragments=updates)

    source = shared_buffers(source_manifests(dp=1, tp=2))

    class Adapter:
        def export_source(self, snapshot):
            return source

        def resolve_fragment_ids(self, *, tensor_id, tensor, source):
            assert tensor_id == source.placement.tensors[0].tensor_id
            return (tensor,)

        def source_allocation_guards(self, binding):
            return allocation_guards_for_bindings((binding,))

    store = MooncakeDistributedStore()
    import mooncake._store_rs as native

    for name in ("ParallelAxis", "TensorParallelism", "ReadTarget"):
        assert not hasattr(native, name), name
    assert not hasattr(store, "put_tensor_with_parallelism")
    for name in ("put_tensor", "get_tensor", "get_into", "batch_get_into"):
        assert callable(getattr(store, name)), name
    assert (
        store.setup_dummy(
            64 * 1024 * 1024,
            16 * 1024 * 1024,
            args.daemon_addr,
            keyspace=args.keyspace,
        )
        == 0
    )
    weights = WeightStore(store)
    writer = None
    try:
        writer = weights.begin_weight_snapshot(
            WeightSnapshotDescriptor(
                resource_id=source.placement.resource_id,
                revision=source.placement.revision,
                weight_generation=source.placement.weight_generation,
                namespace=f"snapshot-e2e-{uuid4().hex}",
            ),
            Adapter(),
        )
        for binding in source.bindings:
            writer.write_tensor(
                source.placement.tensors[0].tensor_id,
                binding.fragments[0].placement_fragment_id,
            )
        for binding in source.bindings:
            weights.upload(
                writer.plan,
                source.placement,
                binding,
                source_allocation_guards=allocation_guards_for_bindings((binding,)),
            )
        manifest = writer.commit()
        assert weights.load_manifest(manifest.manifest_key) == manifest

        ordinary_key = f"snapshot-kv-{uuid4().hex}"
        assert store.put(ordinary_key, b"ordinary-kv") == 0
        assert store.get(ordinary_key) == b"ordinary-kv"
        assert store.remove(ordinary_key) == 0

        payload_key = writer.plan.operations[0].target.object_key
        assert store.remove(payload_key) != 0, "snapshot payload lost hard pin"
        assert store.is_exist(payload_key)
        store.remove_all()
        assert store.is_exist(payload_key), "evict-all removed a pinned snapshot"

        for tp in (1, 4):
            targets = shared_buffers(target_manifests(dp=1, tp=tp))
            plan = weights.plan_load(manifest, targets.placement, targets.bindings)
            for binding in targets.bindings:
                weights.load(
                    plan,
                    targets.placement,
                    binding,
                    target_allocation_guards=allocation_guards_for_bindings((binding,)),
                )
            for target in bound_fragments(targets):
                begin = target.placement.global_offset[0]
                extent = target.placement.local_shape[0]
                assert bytes(target.owner) == bytes(range(begin, begin + extent))
        print(
            "PASS: native RS snapshot retry/commit, KV, protected eviction, TP2 -> TP1/TP4"
        )
    finally:
        if writer is not None:
            keys = [item.target.object_key for item in writer.plan.operations]
            keys.extend((writer.plan.manifest.manifest_key, writer.plan.control_key))
            for key in keys:
                if store.is_exist(key):
                    assert store.remove(key, force=True) == 0
        store.close()
        for pointer in allocations:
            assert allocator.free(pointer) == 0


if __name__ == "__main__":
    main()
