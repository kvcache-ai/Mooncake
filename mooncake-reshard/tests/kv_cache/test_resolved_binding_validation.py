"""R2R snapshot and identity checks remain independent of Store byte geometry."""

from dataclasses import replace

import pytest
from mooncake.reshard.kv_cache import (
    KVCacheTransferLimits,
    validate_resolved_runtime_binding,
)
from test_kv_cache_reshard import _placement, _snapshot
from test_runtime_transfer import memory_binding


@pytest.fixture
def bound_page():
    p = _placement("source", ((0, 1),), 1)
    snap = _snapshot(resource_id=p.resource_id, token_count=p.descriptor.page_size)
    b, owners = memory_binding(
        p, p.parts[0].participant_id, snap, operation_id="read", padding=2
    )
    return p, b, owners


@pytest.fixture
def validator():
    def validate(p, b, limits=None):
        if limits is None:
            limits = KVCacheTransferLimits()
        snap = _snapshot(resource_id=p.resource_id, token_count=p.descriptor.page_size)
        validate_resolved_runtime_binding(
            p, snap, b, operation_id="read", limits=limits
        )

    return validate


def test_r2r_snapshot_identity_still_checked(bound_page, validator):
    p, b, _ = bound_page
    for field, value in (("snapshot_id", "other"), ("snapshot_digest", "a" * 64)):
        with pytest.raises(ValueError, match=f"{field} differs"):
            validator(p, replace(b, **{field: value}))


@pytest.mark.parametrize(
    "mutation,error",
    [
        (lambda b: replace(b, operation_id="other"), "operation_id differs"),
        (lambda b: replace(b, revision="other"), "revision differs"),
        (lambda b: replace(b, ranges=b.ranges[1:]), "coverage"),
        (lambda b: replace(b, ranges=b.ranges + b.ranges[:1]), "overlap"),
        (
            lambda b: replace(
                b, regions=(replace(b.regions[0], nbytes=1), *b.regions[1:])
            ),
            "bounds",
        ),
        (
            lambda b: replace(
                b,
                regions=(
                    replace(b.regions[0], address=b.regions[0].address + 1),
                    *b.regions[1:],
                ),
            ),
            "aligned",
        ),
        (
            lambda b: replace(
                b,
                ranges=(replace(b.ranges[0], global_layer_id=999), *b.ranges[1:]),
            ),
            "unowned layer",
        ),
        (
            lambda b: replace(
                b,
                ranges=(
                    replace(
                        b.ranges[0], token_count=max(r.token_end for r in b.ranges) + 1
                    ),
                    *b.ranges[1:],
                ),
            ),
            "token interval",
        ),
        (
            lambda b: replace(
                b,
                ranges=(replace(b.ranges[0], head_stride_bytes=1), *b.ranges[1:]),
            ),
            "strides overlap",
        ),
    ],
)
def test_bindings_reject_invalid_memory_before_io(
    bound_page, validator, mutation, error
):
    placement, binding, _ = bound_page
    with pytest.raises(ValueError, match=error):
        validator(placement, mutation(binding))


@pytest.mark.parametrize(
    "limits,error",
    [
        (KVCacheTransferLimits(max_ranges=1), "range count limit"),
        (KVCacheTransferLimits(max_operations=1), "physical expansion limit"),
        (KVCacheTransferLimits(max_validation_work=1), "validation work limit"),
    ],
)
def test_bindings_enforce_geometry_limits(bound_page, validator, limits, error):
    placement, binding, _ = bound_page
    with pytest.raises(ValueError, match=error):
        validator(placement, binding, limits)
