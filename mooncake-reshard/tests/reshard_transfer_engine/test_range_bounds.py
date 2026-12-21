from dataclasses import replace

import pytest

from mooncake.reshard.transfer_engine import TransferBatch, TransferBatchRange


def _range():
    return TransferBatchRange(4096, 32, 8192, 64, (0, 24), (16, 56), (8, 8))


def test_range_accepts_exact_capacity_boundary():
    assert _range().operation_count == 2


@pytest.mark.parametrize("side", ("source", "target"))
@pytest.mark.parametrize("offset", (-1, True, 1.5, 1 << 64))
def test_range_rejects_invalid_offsets_on_either_side(side, offset):
    with pytest.raises(ValueError, match=f"{side} offset is invalid"):
        replace(_range(), **{side + "_offsets": (0, offset)})


@pytest.mark.parametrize("side,offset", (("source", 25), ("target", 57)))
def test_range_rejects_last_segment_crossing_capacity(side, offset):
    with pytest.raises(ValueError, match=f"exceeds {side} allocation bounds"):
        replace(_range(), **{side + "_offsets": (0, offset)})


@pytest.mark.parametrize("size", (0, -1, True, 1.5, 1 << 64))
def test_range_rejects_invalid_sizes_before_address_arithmetic(size):
    with pytest.raises(ValueError, match="size is invalid"):
        replace(_range(), sizes=(8, size))


def test_range_rejects_unaligned_segment_sequences():
    with pytest.raises(ValueError, match="aligned"):
        replace(_range(), target_offsets=(0,))


def test_from_runs_matches_constructor_replace_and_from_ranges():
    direct = TransferBatchRange(
        4096, 64, 8192, 128, (0, 24, 32), (16, 56, 80), (8, 8, 16)
    )
    via_runs = TransferBatchRange.from_runs(
        4096,
        64,
        8192,
        128,
        ((range(0, 48, 24), range(16, 96, 40), 8), (range(32, 33), range(80, 81), 16)),
    )
    assert via_runs == direct
    assert hash(via_runs) == hash(direct)
    assert TransferBatch.from_ranges(
        endpoint="ep", ranges=(via_runs,)
    ) == TransferBatch.from_ranges(endpoint="ep", ranges=(direct,))
    updated = replace(via_runs, source_offsets=(0, 8, 16))
    assert TransferBatch.from_ranges(
        endpoint="ep", ranges=(updated,)
    ).source_addresses == (
        4096,
        4104,
        4112,
    )
    with pytest.raises(ValueError, match="exceeds source allocation bounds"):
        replace(via_runs, source_offsets=(0, 24, 57))


@pytest.mark.parametrize(
    "runs,match",
    [
        ((), "aligned"),
        ((((0, 8), range(0, 16, 8), 8),), "range"),
        (((range(0, 16, 8), range(0, 8, 8), 8),), "aligned"),
        (((range(0, 16, 8), range(0, 16, 8), True),), "size is invalid"),
        (((range(-8, 8, 8), range(0, 16, 8), 8),), "source offset is invalid"),
        (
            ((range(0, 32, 25), range(0, 32, 16), 8),),
            "exceeds source allocation bounds",
        ),
        (((range(0, 16, 8), range(-1, 15, 8), 8),), "target offset is invalid"),
        (((range(0, 16, 8), range(0, 64, 57), 8),), "exceeds target allocation bounds"),
    ],
)
def test_from_runs_rejects_invalid_inputs(runs, match):
    with pytest.raises(ValueError, match=match):
        TransferBatchRange.from_runs(4096, 32, 8192, 64, runs)


def test_from_runs_reads_mutating_sequence_once_and_supports_negative_step():
    class _SwappingRuns:
        def __init__(self):
            self.calls = 0

        def __iter__(self):
            self.calls += 1
            if self.calls == 1:
                return iter(((range(32, -1, -16), range(48, -1, -24), 8),))
            # Would exceed capacity if iterated a second time.
            return iter(((range(0, 1024, 16), range(0, 1024, 16), 8),))

    swapping = _SwappingRuns()
    r = TransferBatchRange.from_runs(4096, 64, 8192, 128, swapping)
    assert swapping.calls == 1
    assert r.source_offsets == (32, 16, 0)
    assert r.target_offsets == (48, 24, 0)
    batch = TransferBatch.from_ranges(endpoint="ep", ranges=(r,))
    assert batch.source_addresses == (4128, 4112, 4096)
    assert batch.target_addresses == (8240, 8216, 8192)


def test_from_ranges_non_exact_range_subclass_uses_validated_constructor():
    class _SubRange(TransferBatchRange):
        pass

    sub = _SubRange(4096, 64, 8192, 128, (0, 16), (8, 24), (8, 8))
    object.__setattr__(sub, "_src_runs", (range(9999, 10015, 8),))
    batch = TransferBatch.from_ranges(endpoint="ep", ranges=(sub,))
    # Must ignore tampered _src_runs and compute exact validated addresses.
    assert batch.source_addresses == (4096, 4112)
    assert batch.target_addresses == (8200, 8216)

    class _SubBatch(TransferBatch):
        pass

    sub_batch = _SubBatch.from_ranges(endpoint="ep", ranges=(_range(),))
    assert type(sub_batch) is _SubBatch
