"""Probe test for KV page-size repacking (source page_size=16 -> target page_size=32).

Scenario: one participant per side, one layer, 2 heads, head_dim=8, itemsize=2.
Per component: one head = 16 bytes, a token's 2 heads = 32 bytes. Source pages sit in
separate 512-byte allocations; target has two 1024-byte pages. Tokens [12, 44) start
and end inside pages of both sides.
"""

from __future__ import annotations

import ctypes

import pytest
from mooncake.reshard.kv_cache import (
    KVCacheComponent,
    KVCacheRegisteredRegion,
    KVCacheResolvedRange,
    KVCacheResolvedRuntimeBinding,
    KVCacheRuntimeTransferPlan,
    kv_cache_runtime_transfer_from_json,
    kv_cache_runtime_transfer_to_json,
    plan_kv_cache_transfer_to_local_target,
    prepare_kv_cache_transfer,
)
from test_kv_cache_reshard import _binding, _placement, _snapshot
from test_runtime_transfer import assert_content, content, execute_all

ROW_BYTES = 2 * 8 * 2  # 2 heads * head_dim * itemsize = bytes per token per component
HEAD_STRIDE = 8 * 2  # bytes between two heads of the same token
TOKEN_START = 12
TOKEN_COUNT = 32  # tokens [12, 44)


def paged_binding(placement, page_size: int, snapshot, *, source: bool):
    """One allocation per page (unlike memory_binding's single buffer)."""
    part = placement.parts[0]
    endpoint = f"{part.participant_id}:12345"
    regions, ranges, keepalive = [], [], []
    first_page = (snapshot.token_start // page_size) * page_size
    itemsize = placement.descriptor.itemsize

    for layer in part.layer_ids:
        for component in placement.descriptor.components:
            dim = placement.descriptor.head_dim(component)
            for page_lo in range(first_page, snapshot.token_end, page_size):
                token_lo = max(page_lo, snapshot.token_start)
                token_hi = min(page_lo + page_size, snapshot.token_end)
                if token_hi <= token_lo:
                    continue
                offset = (token_lo - page_lo) * ROW_BYTES
                buf = ctypes.create_string_buffer(page_size * ROW_BYTES)
                ctypes.memset(ctypes.addressof(buf), 0xA5, page_size * ROW_BYTES)
                region = KVCacheRegisteredRegion(
                    f"{layer}-{component.value}-p{page_lo // page_size}",
                    endpoint,
                    ctypes.addressof(buf),
                    page_size * ROW_BYTES,
                )
                regions.append(region)
                keepalive.append(buf)
                ranges.append(
                    KVCacheResolvedRange(
                        layer,
                        component,
                        token_lo,
                        token_hi - token_lo,
                        part.head_start,
                        part.head_count,
                        region.region_id,
                        offset,
                        ROW_BYTES,
                        HEAD_STRIDE,
                    )
                )
                if source:
                    for token in range(token_lo, token_hi):
                        for head in range(
                            part.head_start, part.head_start + part.head_count
                        ):
                            for d in range(dim):
                                byte_offset = (
                                    offset
                                    + (token - token_lo) * ROW_BYTES
                                    + (head - part.head_start) * HEAD_STRIDE
                                    + d * itemsize
                                )
                                value = content(layer, component, token, head, d)
                                start = byte_offset
                                buf[start : start + itemsize] = value.to_bytes(
                                    itemsize, "little"
                                )
    binding = KVCacheResolvedRuntimeBinding(
        "operation-1",
        placement.resource_id,
        placement.placement_id,
        placement.digest,
        f"instance:{part.participant_id}",
        placement.revision,
        part.participant_id,
        snapshot.snapshot_id,
        snapshot.digest,
        tuple(regions),
        tuple(ranges),
    )
    return binding, keepalive


def _make_plan(source, target):
    snapshot = _snapshot(token_start=TOKEN_START, token_count=TOKEN_COUNT)
    logical = plan_kv_cache_transfer_to_local_target(
        source, target, target.parts[0].participant_id, snapshot=snapshot
    )
    src_binding, keep_src = paged_binding(
        source, source.descriptor.page_size, snapshot, source=True
    )
    dst_binding, keep_dst = paged_binding(
        target, target.descriptor.page_size, snapshot, source=False
    )
    plan = KVCacheRuntimeTransferPlan(
        "operation-1", (logical,), (src_binding,), (dst_binding,)
    )
    return plan, (keep_src, keep_dst)


def test_page_size_repacking_produces_expected_writes() -> None:
    """Each component produces 3 writes of 4, 16 and 12 tokens."""
    source = _placement("source", ((0,),), 1, total_kv_heads=2, page_size=16)
    target = _placement("target", ((0,),), 1, total_kv_heads=2, page_size=32)
    plan, _keepalive = _make_plan(source, target)

    src = {r.region_id: r.address for r in plan.source_bindings[0].regions}
    dst = {r.region_id: r.address for r in plan.target_bindings[0].regions}
    expected = []
    for c in (KVCacheComponent.KEY, KVCacheComponent.VALUE):
        k = f"0-{c.value}"
        expected += [
            (src[f"{k}-p0"] + 384, dst[f"{k}-p0"] + 384, 4 * ROW_BYTES),
            (src[f"{k}-p1"], dst[f"{k}-p0"] + 512, 16 * ROW_BYTES),
            (src[f"{k}-p2"], dst[f"{k}-p1"], 12 * ROW_BYTES),
        ]
    actual = [(w.source_address, w.target_address, w.nbytes) for w in plan.writes]
    assert actual == expected
    assert sum(w.nbytes for w in plan.writes) == TOKEN_COUNT * ROW_BYTES * 2
    restored = kv_cache_runtime_transfer_from_json(
        kv_cache_runtime_transfer_to_json(plan)
    )
    assert restored == plan


def test_page_size_repacking_moves_exact_bytes() -> None:
    source = _placement("source", ((0,),), 1, total_kv_heads=2, page_size=16)
    target = _placement("target", ((0,),), 1, total_kv_heads=2, page_size=32)
    plan, keepalive = _make_plan(source, target)

    receipts, _engines, _executors = execute_all(plan)
    assert all(r.success and r.quiesced for r in receipts), receipts
    assert_content(target, plan.target_bindings[0])
    del keepalive


def test_other_descriptor_differences_still_rejected() -> None:
    """Only page_size may differ; other descriptor fields must still match."""
    source = _placement("source", ((0,),), 1, total_kv_heads=2, page_size=16)
    target = _placement("target", ((0,),), 1, total_kv_heads=4, page_size=16)

    with pytest.raises(ValueError, match="descriptors differ"):
        plan_kv_cache_transfer_to_local_target(
            source, target, target.parts[0].participant_id
        )


def test_prepared_transfer_still_requires_equal_page_size() -> None:
    """Legacy prepare_kv_cache_transfer keeps a single page_size and must still refuse."""
    source = _placement("source", ((0,),), 1, page_size=16)
    target = _placement("target", ((0,),), 1, page_size=32)
    snapshot = _snapshot(token_start=TOKEN_START, token_count=TOKEN_COUNT)
    logical = plan_kv_cache_transfer_to_local_target(
        source, target, target.parts[0].participant_id, snapshot=snapshot
    )
    sb = _binding(
        source,
        source.parts[0].participant_id,
        base_address=0x1000000,
        snapshot=snapshot,
    )
    tb = _binding(
        target,
        target.parts[0].participant_id,
        base_address=0x2000000,
        snapshot=snapshot,
    )

    with pytest.raises(ValueError, match="page-size repacking is unsupported"):
        prepare_kv_cache_transfer(logical, sb, tb)
