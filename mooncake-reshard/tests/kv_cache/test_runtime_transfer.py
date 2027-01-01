from __future__ import annotations

import ctypes
import hashlib
import json
import pickle
from dataclasses import asdict, fields, replace

import pytest
from mooncake.reshard.kv_cache import (
    KVCacheCompletion,
    KVCacheComponent,
    KVCacheRegisteredRegion,
    KVCacheResolvedRange,
    KVCacheResolvedRuntimeBinding,
    KVCacheRuntimeTransferPlan,
    KVCacheTargetReceipt,
    KVCacheTransferEngineExecutor,
    KVCacheTransferLimits,
    kv_cache_resolved_binding_from_json,
    kv_cache_resolved_binding_to_json,
    kv_cache_runtime_transfer_from_json,
    kv_cache_runtime_transfer_to_json,
    kv_cache_target_receipt_from_json,
    kv_cache_target_receipt_to_json,
    kv_cache_writer_receipt_from_json,
    kv_cache_writer_receipt_to_json,
    plan_kv_cache_transfer_to_local_target,
    resolve_contiguous_runtime_binding,
    validate_resolved_runtime_binding,
)
from mooncake.reshard.kv_cache.resolved import DEFAULT_TRANSFER_LIMITS
from test_kv_cache_reshard import _binding, _placement, _snapshot


def content(layer, component, token, head, dim):
    return (
        layer * 7001
        + (11003 if component is KVCacheComponent.VALUE else 0)
        + token * 137
        + head * 31
        + dim
    ) % 65536


def memory_binding(
    placement,
    participant_id,
    snapshot,
    operation_id="operation-1",
    *,
    source=False,
    reverse=False,
    padding=0,
    endpoint=None,
):
    part = placement.part(participant_id)
    endpoint = endpoint or f"{participant_id}:12345"
    regions, ranges, buffers = [], [], []
    itemsize = placement.descriptor.itemsize
    for layer in part.layer_ids:
        for component in placement.descriptor.components:
            dim = placement.descriptor.head_dim(component)
            head_stride = dim * itemsize + padding
            row_stride = part.head_count * head_stride + padding
            buffer = ctypes.create_string_buffer(snapshot.token_count * row_stride)
            ctypes.memset(ctypes.addressof(buffer), 0xA5, len(buffer))
            region = KVCacheRegisteredRegion(
                f"{layer}-{component.value}",
                endpoint,
                ctypes.addressof(buffer),
                len(buffer),
            )
            regions.append(region)
            buffers.append(buffer)
            for token in range(snapshot.token_start, snapshot.token_end):
                slot = token - snapshot.token_start
                if reverse:
                    slot = snapshot.token_count - slot - 1
                ranges.append(
                    KVCacheResolvedRange(
                        layer,
                        component,
                        token,
                        1,
                        part.head_start,
                        part.head_count,
                        region.region_id,
                        slot * row_stride,
                        row_stride,
                        head_stride,
                    )
                )
                if source:
                    for head in range(
                        part.head_start, part.head_start + part.head_count
                    ):
                        for d in range(dim):
                            offset = (
                                slot * row_stride
                                + (head - part.head_start) * head_stride
                                + d * itemsize
                            )
                            buffer[offset : offset + itemsize] = content(
                                layer, component, token, head, d
                            ).to_bytes(itemsize, "little")
    binding = KVCacheResolvedRuntimeBinding(
        operation_id,
        placement.resource_id,
        placement.placement_id,
        placement.digest,
        f"instance:{participant_id}",
        placement.revision,
        participant_id,
        snapshot.snapshot_id,
        snapshot.digest,
        tuple(regions),
        tuple(ranges),
    )
    return binding, buffers


def assert_content(placement, binding):
    regions = {r.region_id: r for r in binding.regions}
    touched = set()
    itemsize = placement.descriptor.itemsize
    for item in binding.ranges:
        dim = placement.descriptor.head_dim(item.component)
        for token in range(item.token_start, item.token_end):
            for head in range(item.head_start, item.head_end):
                address = item.address(regions[item.region_id], token, head)
                for d in range(dim):
                    start = address + d * itemsize
                    assert ctypes.string_at(start, itemsize) == content(
                        item.global_layer_id, item.component, token, head, d
                    ).to_bytes(itemsize, "little")
                    touched.update(range(start, start + itemsize))
    for region in binding.regions:
        for address in range(region.address, region.address + region.nbytes):
            if address not in touched:
                assert ctypes.c_ubyte.from_address(address).value == 0xA5


class MemoryEngine:
    def __init__(self, fail_at=None, probe_result=0):
        self.calls = []
        self.fail_at = fail_at
        self.probe_result = probe_result
        self.probes = []

    def register_memory(self, address, nbytes):
        return 0

    def unregister_memory(self, address):
        return 0

    def send_probe(self, endpoint):
        self.probes.append(endpoint)
        return self.probe_result

    def batch_transfer_sync_write(self, endpoint, sources, targets, lengths):
        self.calls.append((endpoint, sources, targets, lengths))
        if len(self.calls) == self.fail_at:
            return -1
        for source, target, length in zip(sources, targets, lengths):
            ctypes.memmove(target, source, length)
        return 0


def make_operation(source, target, *, limits=None, reverse=True, padding=4):
    limits = limits or KVCacheTransferLimits()
    snapshot = _snapshot(token_start=13, token_count=5)
    plans = tuple(
        plan_kv_cache_transfer_to_local_target(
            source, target, p.participant_id, snapshot=snapshot
        )
        for p in target.parts
        if p.layer_ids
    )
    selected = {w for p in plans for w in p.expected_writer_ids}
    sb, tb, keepalive = [], [], []
    for placement, selected_parts, output, is_source in (
        (source, selected, sb, True),
        (target, {p.target_participant_id for p in plans}, tb, False),
    ):
        for part in placement.parts:
            if part.participant_id in selected_parts:
                binding, buffers = memory_binding(
                    placement,
                    part.participant_id,
                    snapshot,
                    source=is_source,
                    reverse=reverse and is_source,
                    padding=padding,
                )
                output.append(binding)
                keepalive.extend(buffers)
    return KVCacheRuntimeTransferPlan(
        "operation-1", plans, tuple(sb), tuple(tb), limits
    ), keepalive


def execute_all(plan, *, engine_factory=MemoryEngine):
    receipts, engines, executors = [], [], []
    for binding in plan.source_bindings:
        engine = engine_factory()
        executor = KVCacheTransferEngineExecutor(
            engine,
            instance_id=binding.instance_id,
            endpoint=binding.regions[0].endpoint,
        )
        for region in binding.regions:
            executor.register_region(region)
        receipts.extend(executor.execute(plan, binding.participant_id, warmup=True))
        engines.append(engine)
        executors.append(executor)
    return receipts, engines, executors


@pytest.mark.parametrize(
    "source_pp,target_pp,source_tp,target_tp,heads,source_dp,target_dp",
    [
        (((0, 1),), ((0, 1),), 1, 2, 4, 1, 1),
        (((0, 1),), ((0, 1),), 2, 1, 4, 1, 1),
        (((0,), (1,)), ((1,), (0,)), 2, 1, 4, 1, 1),
        (((0, 1),), ((0,), (1,)), 1, 2, 4, 2, 3),
        (((0,),), ((0,),), 4, 1, 2, 1, 1),
        (((0,),), ((0,),), 4, 2, 1, 1, 1),
    ],
)
def test_content_topologies_and_completion(
    source_pp, target_pp, source_tp, target_tp, heads, source_dp, target_dp
):
    source = _placement(
        "source", source_pp, source_tp, total_kv_heads=heads, dp_size=source_dp
    )
    target = _placement(
        "target", target_pp, target_tp, total_kv_heads=heads, dp_size=target_dp
    )
    plan, _keepalive = make_operation(
        source,
        target,
        limits=KVCacheTransferLimits(max_batch_operations=3, max_batch_bytes=48),
    )
    restored = kv_cache_runtime_transfer_from_json(
        kv_cache_runtime_transfer_to_json(plan)
    )
    assert restored == plan
    receipts, engines, executors = execute_all(restored)
    barrier = KVCacheCompletion(plan)
    for receipt in reversed(receipts):
        barrier.record_writer(
            kv_cache_writer_receipt_from_json(kv_cache_writer_receipt_to_json(receipt))
        )
        barrier.record_writer(receipt)
    assert barrier.state == "writers_done"
    assert not barrier.can_activate
    for binding in plan.target_bindings:
        assert_content(target, binding)
        receipt = KVCacheTargetReceipt(
            plan.operation_id, plan.digest, binding.participant_id, True
        )
        barrier.record_target(
            kv_cache_target_receipt_from_json(kv_cache_target_receipt_to_json(receipt))
        )
        barrier.record_target(receipt)
    assert barrier.can_activate
    for binding, executor, engine in zip(plan.source_bindings, executors, engines):
        before = len(engine.calls)
        assert executor.execute(plan, binding.participant_id)
        assert len(engine.calls) == before
        assert len(engine.probes) == len(set(engine.probes))
        for _, sources, _, lengths in engine.calls:
            assert len(sources) <= 3
            assert sum(lengths) <= 48


@pytest.fixture
def small_operation():
    return make_operation(
        _placement("source", ((0,),), 2), _placement("target", ((0,),), 1)
    )


@pytest.mark.parametrize(
    "change,match",
    [
        ({"operation_id": "stale"}, "operation_id"),
        ({"snapshot_digest": "0" * 64}, "snapshot_digest"),
        ({"placement_digest": "0" * 64}, "placement_digest"),
        ({"revision": "stale"}, "revision"),
    ],
)
def test_binding_identity(small_operation, change, match):
    plan, _ = small_operation
    with pytest.raises(ValueError, match=match):
        replace(plan, target_bindings=(replace(plan.target_bindings[0], **change),))


@pytest.mark.parametrize(
    "change,match",
    [
        ({"token_start": 12}, "token interval"),
        ({"head_start": 1}, "unowned heads"),
        ({"region_id": "absent"}, "unknown registered"),
        ({"offset_bytes": 1 << 40}, "bounds"),
        ({"offset_bytes": 1}, "aligned"),
        ({"token_stride_bytes": 1}, "strides"),
        ({"head_stride_bytes": 1}, "strides"),
    ],
)
def test_range_geometry(small_operation, change, match):
    plan, _ = small_operation
    b = plan.target_bindings[0]
    with pytest.raises(ValueError, match=match):
        bad = replace(b, ranges=(replace(b.ranges[0], **change), *b.ranges[1:]))
        replace(plan, target_bindings=(bad,))


def test_coverage_overlap_aliasing_and_participants(small_operation):
    plan, _ = small_operation
    b = plan.target_bindings[0]
    for ranges in (b.ranges[1:], b.ranges + (b.ranges[0],)):
        with pytest.raises(ValueError, match="coverage|overlap"):
            replace(plan, target_bindings=(replace(b, ranges=ranges),))
    with pytest.raises(ValueError, match="source binding participants"):
        replace(plan, source_bindings=plan.source_bindings[:1])
    with pytest.raises(ValueError, match="every target"):
        replace(plan, logical_plans=plan.logical_plans * 2)
    with pytest.raises(ValueError, match="complete local-target"):
        replace(
            plan,
            logical_plans=(
                plan.logical_plans[0].for_source(
                    plan.source_bindings[0].participant_id
                ),
            ),
        )
    with pytest.raises(ValueError, match="expansion limit|operation limit"):
        replace(plan, limits=KVCacheTransferLimits(max_operations=1))
    with pytest.raises(ValueError, match="byte limit"):
        replace(plan, limits=KVCacheTransferLimits(max_bytes=1))
    with pytest.raises(ValueError, match="work limit"):
        replace(plan, limits=KVCacheTransferLimits(max_validation_work=1))
    with pytest.raises(ValueError, match="range count"):
        replace(plan, limits=KVCacheTransferLimits(max_ranges=1))


def test_failure_is_terminal_and_retains_registration(small_operation):
    plan, _ = small_operation
    receipts, _, executors = execute_all(
        plan, engine_factory=lambda: MemoryEngine(fail_at=1)
    )
    assert all(not r.success and not r.quiesced for r in receipts)
    barrier = KVCacheCompletion(plan)
    barrier.record_writer(receipts[0])
    assert barrier.state == "failed"
    assert not barrier.can_activate
    with pytest.raises(ValueError, match="terminal"):
        barrier.record_target(
            KVCacheTargetReceipt(
                plan.operation_id,
                plan.digest,
                plan.target_bindings[0].participant_id,
                True,
            )
        )
    with pytest.raises(RuntimeError, match="in flight"):
        executors[0].unregister_region(plan.source_bindings[0].regions[0].region_id)


def test_probe_failure_does_not_submit_and_is_quiescent(small_operation):
    plan, _ = small_operation
    receipts, engines, executors = execute_all(
        plan, engine_factory=lambda: MemoryEngine(probe_result=-1)
    )
    assert all(not r.success and r.quiesced for r in receipts)
    assert not any(e.calls for e in engines)
    executors[0].unregister_region(plan.source_bindings[0].regions[0].region_id)


def test_receipt_validation_and_timeout(small_operation, monkeypatch):
    plan, _ = small_operation
    receipts, _, _ = execute_all(plan)
    barrier = KVCacheCompletion(plan)
    with pytest.raises(ValueError, match="all expected writers"):
        barrier.record_target(
            KVCacheTargetReceipt(
                plan.operation_id,
                plan.digest,
                plan.target_bindings[0].participant_id,
                True,
            )
        )
    for bad in (
        replace(receipts[0], operation_id="stale"),
        replace(receipts[0], transfer_digest="0" * 64),
        replace(receipts[0], writer_id="unknown"),
        replace(receipts[0], completed_bytes=0),
    ):
        with pytest.raises(ValueError):
            barrier.record_writer(bad)
    barrier.record_writer(receipts[0])
    with pytest.raises(ValueError, match="conflicting"):
        barrier.record_writer(replace(receipts[0], success=False, error="failed"))
    from mooncake.reshard.kv_cache import completion

    monkeypatch.setattr(completion.time, "monotonic", lambda: float("inf"))
    assert barrier.state == "failed"
    assert "deadline" in barrier.error


def test_target_failure_blocks_activation(small_operation):
    plan, _ = small_operation
    receipts, _, _ = execute_all(plan)
    barrier = KVCacheCompletion(plan)
    for receipt in receipts:
        barrier.record_writer(receipt)
    barrier.record_target(
        KVCacheTargetReceipt(
            plan.operation_id,
            plan.digest,
            plan.target_bindings[0].participant_id,
            False,
            "content mismatch",
        )
    )
    assert barrier.state == "failed"


def test_strict_wire_and_overflow(small_operation):
    plan, _ = small_operation
    b = plan.source_bindings[0]
    wire = kv_cache_resolved_binding_to_json(b)
    assert kv_cache_resolved_binding_from_json(wire) == b
    for bad in (
        wire.replace('"schema":', '"schema":"duplicate","schema":', 1),
        wire[:-1] + ',"unknown":1}',
        wire.replace('"token_count":1', '"token_count":true', 1),
        wire.replace('"offset_bytes":0', '"offset_bytes":NaN', 1),
    ):
        with pytest.raises(ValueError):
            kv_cache_resolved_binding_from_json(bad)
    payload = json.loads(kv_cache_runtime_transfer_to_json(plan))
    payload["digest"] = "0" * 64
    with pytest.raises(ValueError, match="digest"):
        kv_cache_runtime_transfer_from_json(json.dumps(payload))
    with pytest.raises(ValueError, match="region address end"):
        KVCacheRegisteredRegion("r", "peer", (1 << 64) - 1, 8)
    with pytest.raises(ValueError, match="wire limit"):
        kv_cache_resolved_binding_from_json(" " * (16 * 1024 * 1024 + 1))


def test_contiguous_compatibility_and_missing_snapshot():
    source = _placement("source", ((0,),), 1)
    target = _placement("target", ((0,),), 1)
    snapshot = _snapshot(token_start=37, token_count=8)
    b = _binding(source, "source-p0-t0", base_address=1000000, snapshot=snapshot)
    resolved = resolve_contiguous_runtime_binding(
        source, snapshot, b, operation_id="op", first_token_offset=3
    )
    validate_resolved_runtime_binding(source, snapshot, resolved, operation_id="op")
    assert all(
        r.token_start == 37 and r.offset_bytes == 3 * r.token_stride_bytes
        for r in resolved.ranges
    )
    with pytest.raises(ValueError, match="capacity"):
        resolve_contiguous_runtime_binding(
            source, snapshot, b, operation_id="op", first_token_offset=255
        )
    logical = plan_kv_cache_transfer_to_local_target(
        source, target, target.parts[0].participant_id
    )
    with pytest.raises(ValueError, match="explicit snapshot"):
        KVCacheRuntimeTransferPlan("op", (logical,), (resolved,), (resolved,))


def test_receiver_limits_cannot_be_raised_by_wire(small_operation):
    plan, _ = small_operation
    payload = json.loads(kv_cache_runtime_transfer_to_json(plan))
    payload["limits"]["max_operations"] = (1 << 64) - 1
    with pytest.raises(ValueError, match="receiver policy"):
        kv_cache_runtime_transfer_from_json(json.dumps(payload))
    with pytest.raises(ValueError, match="receiver policy"):
        kv_cache_runtime_transfer_from_json(
            kv_cache_runtime_transfer_to_json(plan),
            limits=KVCacheTransferLimits(max_bytes=1),
        )


def test_local_registration_and_operation_reuse(small_operation):
    plan, _ = small_operation
    b = plan.source_bindings[0]
    engine = MemoryEngine()
    executor = KVCacheTransferEngineExecutor(
        engine, instance_id=b.instance_id, endpoint=b.regions[0].endpoint
    )
    with pytest.raises(ValueError, match="not registered"):
        executor.validate_local_binding(b)
    with pytest.raises(ValueError, match="not registered"):
        executor.execute(plan, b.participant_id)
    assert not engine.calls
    for region in b.regions:
        executor.register_region(region)
        executor.register_region(region)
    executor.validate_local_binding(b)
    executor.execute(plan, b.participant_id)
    with pytest.raises(ValueError, match="different transfer"):
        changed = replace(
            plan,
            target_bindings=(
                replace(plan.target_bindings[0], instance_id="new-instance"),
            ),
        )
        executor.execute(changed, b.participant_id)


@pytest.mark.parametrize("cached", [False, True])
def test_released_owner_cannot_validate_or_execute(small_operation, cached):
    plan, _keepalive = small_operation
    binding = plan.source_bindings[0]
    peer_plan = replace(
        plan,
        operation_id="peer-operation",
        source_bindings=tuple(
            replace(b, operation_id="peer-operation") for b in plan.source_bindings
        ),
        target_bindings=tuple(
            replace(b, operation_id="peer-operation") for b in plan.target_bindings
        ),
    )
    peer = peer_plan.source_bindings[0]
    engine = MemoryEngine()
    executor = KVCacheTransferEngineExecutor(
        engine, instance_id=binding.instance_id, endpoint=binding.regions[0].endpoint
    )
    for region in binding.regions:
        executor.register_region(region, owner_id=binding.digest)
        executor.register_region(region, owner_id=peer.digest)
    if cached:
        assert all(r.success for r in executor.execute(plan, binding.participant_id))
    for region in binding.regions:
        executor.unregister_region(region.region_id, owner_id=binding.digest)
    calls = len(engine.calls)
    with pytest.raises(ValueError, match="owner claim"):
        executor.validate_local_binding(binding)
    with pytest.raises(ValueError, match="owner claim"):
        executor.execute(plan, binding.participant_id)
    assert len(engine.calls) == calls
    executor.validate_local_binding(peer)
    assert all(r.success for r in executor.execute(peer_plan, peer.participant_id))
    assert len(engine.calls) > calls
    for region in peer.regions:
        executor.unregister_region(region.region_id, owner_id=peer.digest)


@pytest.mark.parametrize("operation", ["register", "unregister"])
@pytest.mark.parametrize("failure", [-7, False, RuntimeError, KeyboardInterrupt])
def test_registration_failure_blocks_further_operations(
    small_operation, monkeypatch, operation, failure
):
    plan, _keepalive = small_operation
    binding = plan.source_bindings[0]
    engine = MemoryEngine()
    executor = KVCacheTransferEngineExecutor(
        engine, instance_id=binding.instance_id, endpoint=binding.regions[0].endpoint
    )
    for region in binding.regions:
        executor.register_region(region)
    # Also exercise the cached-success path after a later registration error.
    assert all(r.success for r in executor.execute(plan, binding.participant_id))
    submissions = len(engine.calls)
    additional = KVCacheRegisteredRegion(
        "additional",
        binding.regions[0].endpoint,
        max(r.address + r.nbytes for r in binding.regions) + 4096,
        64,
    )
    method = "register_memory" if operation == "register" else "unregister_memory"
    original = getattr(engine, method)
    registration_calls = []

    def fail(*args):
        registration_calls.append(args)
        if isinstance(failure, type):
            raise failure("ambiguous registration state")
        return failure

    monkeypatch.setattr(engine, method, fail)
    with pytest.raises(failure if isinstance(failure, type) else RuntimeError):
        if operation == "register":
            executor.register_region(additional)
        else:
            executor.unregister_region(binding.regions[0].region_id)
    fresh = replace(
        plan,
        operation_id="retry",
        source_bindings=tuple(
            replace(b, operation_id="retry") for b in plan.source_bindings
        ),
        target_bindings=tuple(
            replace(b, operation_id="retry") for b in plan.target_bindings
        ),
    )
    for action in (
        lambda: executor.execute(plan, binding.participant_id),
        lambda: executor.execute(fresh, binding.participant_id),
        lambda: executor.register_region(additional),
        lambda: executor.register_region(binding.regions[0]),
        lambda: executor.unregister_region(binding.regions[0].region_id),
        lambda: executor.validate_local_binding(binding),
    ):
        with pytest.raises(RuntimeError, match="recovery"):
            action()
    assert len(registration_calls) == 1
    assert len(engine.calls) == submissions
    # A transient error disappearing does not prove that partial side effects
    # have been recovered; the original executor must stay quarantined.
    monkeypatch.setattr(engine, method, original)
    with pytest.raises(RuntimeError, match="recovery"):
        executor.execute(plan, binding.participant_id)


def test_registration_preflight_errors_leave_executor_usable(small_operation):
    plan, _keepalive = small_operation
    binding = plan.source_bindings[0]
    executor = KVCacheTransferEngineExecutor(
        MemoryEngine(),
        instance_id=binding.instance_id,
        endpoint=binding.regions[0].endpoint,
    )
    for region in binding.regions:
        executor.register_region(region)
    region = binding.regions[0]
    for invalid in (
        replace(region, endpoint="other"),
        replace(region, nbytes=region.nbytes + 1),
        replace(region, region_id="overlap"),
    ):
        with pytest.raises(ValueError):
            executor.register_region(invalid)
    with pytest.raises(KeyError):
        executor.unregister_region("unknown")
    executor.unregister_region(region.region_id)
    executor.register_region(region)
    executor.validate_local_binding(binding)
    assert all(r.success for r in executor.execute(plan, binding.participant_id))


def test_disjoint_bytes_do_not_hide_duplicate_logical_ranges(small_operation):
    plan, _ = small_operation
    b = plan.target_bindings[0]
    ranges = list(b.ranges)
    ranges[1] = replace(ranges[1], token_start=ranges[0].token_start)
    with pytest.raises(ValueError, match="logical coverage"):
        replace(plan, target_bindings=(replace(b, ranges=tuple(ranges)),))


def test_shared_instance_source_target_alias_is_rejected(small_operation):
    plan, _ = small_operation
    source, target = plan.source_bindings[0], plan.target_bindings[0]
    regions = tuple(
        replace(
            r,
            endpoint=source.regions[0].endpoint,
            address=source.regions[0].address if i == 0 else r.address,
        )
        for i, r in enumerate(target.regions)
    )
    with pytest.raises(ValueError, match="overlap"):
        replace(
            plan,
            target_bindings=(
                replace(target, instance_id=source.instance_id, regions=regions),
            ),
        )


def test_partial_batch_failure_does_not_activate(small_operation):
    plan, _ = small_operation
    plan = replace(
        plan, limits=KVCacheTransferLimits(max_batch_operations=1, max_batch_bytes=32)
    )
    receipts, engines, executors = execute_all(
        plan, engine_factory=lambda: MemoryEngine(fail_at=2)
    )
    assert all(len(e.calls) == 2 for e in engines)
    assert all(
        not r.success and not r.quiesced and r.completed_bytes == 16 for r in receipts
    )
    barrier = KVCacheCompletion(plan)
    barrier.record_writer(receipts[0])
    assert not barrier.can_activate
    with pytest.raises(RuntimeError, match="recovery"):
        fresh = replace(
            plan,
            operation_id="retry",
            source_bindings=tuple(
                replace(b, operation_id="retry") for b in plan.source_bindings
            ),
            target_bindings=tuple(
                replace(b, operation_id="retry") for b in plan.target_bindings
            ),
        )
        executors[0].execute(fresh, fresh.source_bindings[0].participant_id)


def test_failure_retry_uses_new_operation_and_transport(small_operation):
    plan, _ = small_operation
    failed, _, _ = execute_all(plan, engine_factory=lambda: MemoryEngine(fail_at=1))
    assert not failed[0].success
    fresh = replace(
        plan,
        operation_id="retry",
        source_bindings=tuple(
            replace(b, operation_id="retry") for b in plan.source_bindings
        ),
        target_bindings=tuple(
            replace(b, operation_id="retry") for b in plan.target_bindings
        ),
    )
    receipts, _, _ = execute_all(fresh)
    barrier = KVCacheCompletion(fresh)
    for receipt in receipts:
        barrier.record_writer(receipt)
    for b in fresh.target_bindings:
        assert_content(fresh.logical_plans[0].target_placement, b)
        barrier.record_target(
            KVCacheTargetReceipt(
                fresh.operation_id, fresh.digest, b.participant_id, True
            )
        )
    assert barrier.can_activate


def test_invalid_native_return_is_not_success(small_operation):
    plan, _ = small_operation

    class InvalidEngine(MemoryEngine):
        def batch_transfer_sync_write(self, *args):
            return False  # bool compares equal to 0, but is not the native ABI

    receipts, _, _ = execute_all(plan, engine_factory=InvalidEngine)
    assert all(not r.success and not r.quiesced for r in receipts)


def test_adjacent_registered_regions_must_not_be_coalesced():
    source = _placement("source", ((0,),), 1)
    target = _placement("target", ((0,),), 1)
    snapshot = _snapshot(token_start=0, token_count=5)
    bindings, _allocations = [], []
    for placement in (source, target):
        part = placement.parts[0]
        allocation = ctypes.create_string_buffer(640)
        _allocations.append(allocation)
        regions = tuple(
            KVCacheRegisteredRegion(
                component.value,
                f"{part.participant_id}:12345",
                ctypes.addressof(allocation) + index * 320,
                320,
            )
            for index, component in enumerate(placement.descriptor.components)
        )
        ranges = tuple(
            KVCacheResolvedRange(0, component, 0, 5, 0, 4, component.value, 0, 64, 16)
            for component in placement.descriptor.components
        )
        bindings.append(
            KVCacheResolvedRuntimeBinding(
                "adjacent",
                placement.resource_id,
                placement.placement_id,
                placement.digest,
                f"instance:{part.participant_id}",
                placement.revision,
                part.participant_id,
                snapshot.snapshot_id,
                snapshot.digest,
                regions,
                ranges,
            )
        )
    logical = plan_kv_cache_transfer_to_local_target(
        source, target, target.parts[0].participant_id, snapshot=snapshot
    )
    plan = KVCacheRuntimeTransferPlan(
        "adjacent", (logical,), (bindings[0],), (bindings[1],)
    )
    assert len(plan.writes) == 2
    assert [w.nbytes for w in plan.writes] == [320, 320]


def _resolved_binding(op_id, placement, pid, snapshot, regions, ranges):
    return KVCacheResolvedRuntimeBinding(
        op_id,
        placement.resource_id,
        placement.placement_id,
        placement.digest,
        f"instance:{pid}",
        placement.revision,
        pid,
        snapshot.snapshot_id,
        snapshot.digest,
        tuple(regions),
        tuple(ranges),
    )


def _paged_binding(
    placement, pid, snapshot, *, page_size=16, source=False, reverse=False
):
    part, itemsize = placement.part(pid), placement.descriptor.itemsize
    regions, ranges, buffers = [], [], []
    num_pages = snapshot.token_count // page_size
    for layer in part.layer_ids:
        for comp in placement.descriptor.components:
            hs = placement.descriptor.head_dim(comp) * itemsize
            rs = part.head_count * hs
            pb = page_size * rs
            buf = ctypes.create_string_buffer(num_pages * pb)
            raw = bytearray(len(buf)) if source else None
            if not source:
                ctypes.memset(ctypes.addressof(buf), 0xA5, len(buf))
            reg_id = f"{layer}-{comp.value}"
            regions.append(
                KVCacheRegisteredRegion(
                    reg_id, f"{pid}:12345", ctypes.addressof(buf), len(buf)
                )
            )
            buffers.append(buf)
            t0 = snapshot.token_start
            for p in range(num_pages):
                slot = (num_pages - 1 - p) if reverse else p
                if raw is not None:
                    v_off = 13 if comp is KVCacheComponent.VALUE else 0
                    raw[slot * pb : (slot + 1) * pb] = (
                        bytes([(layer * 7 + p + v_off) & 0xFF]) * pb
                    )
                args = (layer, comp, t0 + p * page_size, page_size, part.head_start)
                ranges.append(
                    KVCacheResolvedRange(
                        *args, part.head_count, reg_id, slot * pb, rs, hs
                    )
                )
            if raw is not None:
                ctypes.memmove(ctypes.addressof(buf), bytes(raw), len(buf))
    return _resolved_binding(
        "large-paged-op", placement, pid, snapshot, regions, ranges
    ), buffers


@pytest.mark.parametrize(
    "token_count,tp_size,num_layers", [(4096, 4, 20), (8192, 1, 20)]
)
def test_large_paged_kv_transfer_within_default_limits(
    token_count, tp_size, num_layers
):
    layers = (tuple(range(num_layers)),)
    source = _placement("source", layers, tp_size, total_kv_heads=4, page_size=16)
    target = _placement("target", layers, tp_size, total_kv_heads=4, page_size=16)
    snapshot = _snapshot(token_start=0, token_count=token_count)
    plans = tuple(
        plan_kv_cache_transfer_to_local_target(
            source, target, p.participant_id, snapshot=snapshot
        )
        for p in target.parts
    )
    sb, tb, keepalive = [], [], []
    for pl, out, is_src in ((source, sb, True), (target, tb, False)):
        for p in pl.parts:
            b, bufs = _paged_binding(
                pl, p.participant_id, snapshot, source=is_src, reverse=is_src
            )
            out.append(b)
            keepalive.extend(bufs)
    plan = KVCacheRuntimeTransferPlan(
        "large-paged-op", plans, tuple(sb), tuple(tb), DEFAULT_TRANSFER_LIMITS
    )
    execute_all(plan)
    for b in plan.target_bindings:
        regions = {r.region_id: r for r in b.regions}
        for it in b.ranges:
            p = (it.token_start - snapshot.token_start) // 16
            v_off = 13 if it.component is KVCacheComponent.VALUE else 0
            pb = it.token_count * it.token_stride_bytes
            got = ctypes.string_at(regions[it.region_id].address + it.offset_bytes, pb)
            assert got == bytes([(it.global_layer_id * 7 + p + v_off) & 0xFF]) * pb


def test_2d_head_split_lowering_serde_and_coverage_errors():
    source = _placement("source", ((0,),), 2, total_kv_heads=4)
    target = _placement("target", ((0,),), 1, total_kv_heads=4)
    snapshot = _snapshot(token_start=5, token_count=12)
    logical = (
        plan_kv_cache_transfer_to_local_target(
            source, target, target.parts[0].participant_id, snapshot=snapshot
        ),
    )

    def build_2d(pl, pid, rects, *, is_source):
        itemsize = pl.descriptor.itemsize
        regions, ranges, bufs = [], [], []
        for comp in pl.descriptor.components:
            dim = pl.descriptor.head_dim(comp)
            layout, total = [], 0
            for idx, (t0, t1, h0, h1) in enumerate(rects):
                pad = 4 if idx % 2 else 0
                hs_b = dim * itemsize + pad
                ts_b = (h1 - h0) * hs_b + pad
                layout.append((total, ts_b, hs_b))
                total += (t1 - t0) * ts_b + pad
            buf = ctypes.create_string_buffer(total)
            ctypes.memset(ctypes.addressof(buf), 0xA5, len(buf))
            reg = KVCacheRegisteredRegion(
                f"0-{comp.value}", f"{pid}:12345", ctypes.addressof(buf), len(buf)
            )
            regions.append(reg)
            bufs.append(buf)
            for (t0, t1, h0, h1), (off, ts_b, hs_b) in zip(rects, layout):
                r = KVCacheResolvedRange(
                    0, comp, t0, t1 - t0, h0, h1 - h0, reg.region_id, off, ts_b, hs_b
                )
                ranges.append(r)
                if is_source:
                    for tok in range(t0, t1):
                        for hd in range(h0, h1):
                            addr = r.address(reg, tok, hd) - reg.address
                            for d in range(dim):
                                val = content(0, comp, tok, hd, d).to_bytes(
                                    itemsize, "little"
                                )
                                buf[addr + d * itemsize : addr + (d + 1) * itemsize] = (
                                    val
                                )
        return _resolved_binding("op-2d", pl, pid, snapshot, regions, ranges), bufs

    sb, keepalive = [], []
    for p in source.parts:
        h0, hc = p.head_start, p.head_count
        rects = [(11, 17, h0, h0 + 1), (5, 11, h0, h0 + hc), (11, 17, h0 + 1, h0 + hc)]
        b, bufs = build_2d(source, p.participant_id, rects, is_source=True)
        sb.append(b)
        keepalive.extend(bufs)
    dst_rects = [(5, 9, 0, 2), (5, 17, 2, 4), (9, 17, 0, 1), (9, 17, 1, 2)]
    tb, bufs = build_2d(
        target, target.parts[0].participant_id, dst_rects, is_source=False
    )
    keepalive.extend(bufs)

    plan = KVCacheRuntimeTransferPlan(
        "op-2d", logical, tuple(sb), (tb,), KVCacheTransferLimits(max_batch_bytes=48)
    )
    execute_all(plan)
    assert_content(target, plan.target_bindings[0])

    for b in (*plan.source_bindings, *plan.target_bindings):
        payload = {"schema": "kv-cache-resolved-binding", **asdict(b)}
        want = hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        assert b.digest == want
        want_json = json.dumps(
            {
                "schema": "kv-cache-resolved-binding",
                "binding": asdict(b),
                "digest": want,
            },
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        assert kv_cache_resolved_binding_to_json(b) == want_json

    buf = ctypes.create_string_buffer(32 * 64)
    reg = KVCacheRegisteredRegion("r", "t:1", ctypes.addressof(buf), len(buf))
    full_v = KVCacheResolvedRange(
        0, KVCacheComponent.VALUE, 5, 12, 0, 4, "r", 20 * 64, 64, 16
    )
    base_b = replace(tb, regions=(reg,), ranges=(full_v,))

    def mk(t, tc, h, hc, off, ts):
        return KVCacheResolvedRange(
            0, KVCacheComponent.KEY, t, tc, h, hc, "r", off, ts, 16
        )

    cases = [
        ((mk(6, 11, 0, 4, 0, 64),), "is incomplete"),
        ((mk(5, 4, 0, 4, 0, 64), mk(10, 7, 0, 4, 256, 64)), "is incomplete"),
        ((mk(5, 11, 0, 4, 0, 64),), "is incomplete"),
        ((mk(5, 7, 0, 4, 0, 64), mk(10, 7, 0, 4, 448, 64)), "has a gap or overlap"),
        ((mk(5, 12, 0, 2, 0, 32), mk(5, 12, 1, 3, 384, 48)), "has a gap or overlap"),
        ((mk(5, 12, 0, 2, 0, 32),), "is incomplete"),
    ]
    for bad_k, suffix in cases:
        with pytest.raises(ValueError, match=f"^resolved logical coverage {suffix}$"):
            validate_resolved_runtime_binding(
                target,
                snapshot,
                replace(base_b, ranges=bad_k + (full_v,)),
                operation_id="op-2d",
            )


def test_cached_properties_replace_and_pickle(small_operation):
    plan, _keepalive = small_operation
    binding = plan.source_bindings[0]
    assert len(fields(KVCacheResolvedRuntimeBinding)) == 11
    d1 = binding.digest
    assert binding.digest == d1
    unpickled_b = pickle.loads(pickle.dumps(binding))
    assert unpickled_b == binding and unpickled_b.digest == d1
    assert replace(binding, operation_id="op-replaced").digest != d1

    writers = plan.expected_writers
    expected_map = {pair: plan.writer_bytes(*pair) for pair in writers}
    assert all(v > 0 for v in expected_map.values())
    assert plan.writer_bytes("absent", "absent") == 0
    unpickled_p = pickle.loads(pickle.dumps(plan))
    assert unpickled_p == plan and unpickled_p.expected_writers == writers
    assert {pair: unpickled_p.writer_bytes(*pair) for pair in writers} == expected_map


def test_validation_and_lowering_work_budget_thresholds():
    source = _placement("source", ((0,),), 1, total_kv_heads=4, page_size=16)
    target = _placement("target", ((0,),), 1, total_kv_heads=4, page_size=16)
    snapshot = _snapshot(token_start=0, token_count=32)
    logical = (
        plan_kv_cache_transfer_to_local_target(
            source, target, target.parts[0].participant_id, snapshot=snapshot
        ),
    )
    sb, _sb = _paged_binding(
        source, source.parts[0].participant_id, snapshot, source=True, reverse=True
    )
    tb, _tb = _paged_binding(target, target.parts[0].participant_id, snapshot)
    val_err = "resolved coverage validation work limit exceeded"
    low_err = "runtime lowering (work|expansion) limit exceeded"

    def check_val(b, n):
        lim = KVCacheTransferLimits(max_validation_work=n)
        validate_resolved_runtime_binding(
            source, snapshot, b, operation_id="large-paged-op", limits=lim
        )

    def mk_plan(n):
        lim = KVCacheTransferLimits(max_validation_work=n)
        return KVCacheRuntimeTransferPlan("large-paged-op", logical, (sb,), (tb,), lim)

    check_val(sb, 4)  # Full-head validation: 2 components * 2 pages = 4.
    with pytest.raises(ValueError, match=val_err):
        check_val(sb, 3)

    assert len(mk_plan(8).writes) == 4  # 2 edges * 2 pages * (1 pair + 1 write) = 8.
    with pytest.raises(ValueError, match=low_err):
        mk_plan(7)

    # 2D head-split validation: KEY 2 boundaries * 2 active (4) + VALUE full-head (2) = 6.
    k_s = next(r for r in sb.ranges if r.component is KVCacheComponent.KEY)
    v_ranges = tuple(r for r in sb.ranges if r.component is KVCacheComponent.VALUE)
    hr, hs = k_s.head_stride_bytes * 2, k_s.head_stride_bytes
    split_k = tuple(
        KVCacheResolvedRange(
            0, KVCacheComponent.KEY, t, 16, h, 2, "0-key", i * 16 * hr, hr, hs
        )
        for i, (t, h) in enumerate(((0, 0), (0, 2), (16, 0), (16, 2)))
    )
    sb_2d = replace(sb, ranges=split_k + v_ranges)
    check_val(sb_2d, 6)
    with pytest.raises(ValueError, match=val_err):
        check_val(sb_2d, 5)
