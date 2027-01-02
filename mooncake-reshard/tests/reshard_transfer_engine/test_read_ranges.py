"""Public range binding and submission tests."""

from types import SimpleNamespace

import pytest

from mooncake.reshard.transfer_engine import (
    MooncakeTransferEngineExecutor,
    TransferBatchRange,
    bind_read_ranges,
    execute_read_ranges,
)


def test_storage_and_fragment_columns_bind_identically():
    fragment = TransferBatchRange.bind(
        100, 32, 200, 32, (0, 6), (1, 7), 3, source_origin=4, target_origin=5
    )
    (packed,) = bind_read_ranges(
        {"data": (100, 32)}, 200, 32, [("data", 4, 3, 6), ("data", 10, 3, 12)]
    )
    assert fragment == packed
    for offset in (-1, False, 26):
        with pytest.raises(ValueError):
            TransferBatchRange.bind(
                100, 32, 200, 32, (offset,), (0,), 3, source_origin=4
            )


class Engine:
    def __init__(self):
        self.calls = []

    def batch_transfer_sync_read(self, endpoint, targets, sources, sizes):
        self.calls.append((endpoint, targets, sources, sizes))
        return 0


def test_rebind_current_addresses_and_only_merge_paired_neighbors():
    engine = Engine()
    executor = MooncakeTransferEngineExecutor(engine)
    items = [("a", 1, 3, 2), ("a", 4, 2, 5), ("a", 6, 3, 12), ("a", 13, 1, 15)]
    for offset in (0, 1024):
        ranges = bind_read_ranges({"a": (100 + offset, 16)}, 200 + offset, 16, items)
        receipts = execute_read_ranges(
            executor, [("writer", ranges)], max_batch_operations=2
        )
        assert [r.nbytes for r in receipts] == [8, 1]
        assert engine.calls[-2:] == [
            (
                "writer",
                [202 + offset, 212 + offset],
                [101 + offset, 106 + offset],
                [5, 3],
            ),
            ("writer", [215 + offset], [113 + offset], [1]),
        ]


def test_scatter_groups_multiple_members_and_endpoints(monkeypatch):
    from mooncake.reshard.transfer_engine import TransferBatch

    def unexpected_flatten(**kwargs):
        pytest.fail("scatter must use the bound ranges directly")

    monkeypatch.setattr(TransferBatch, "from_ranges", unexpected_flatten)
    calls = []

    def scatter(*args):
        calls.append(args)
        return SimpleNamespace(status=SimpleNamespace(name="COMPLETED"), drained=True)

    executor = MooncakeTransferEngineExecutor(
        SimpleNamespace(scatter_transfer_sync_read_with_ticket=scatter)
    )
    ranges = bind_read_ranges(
        {"a": (64, 8), "b": (96, 8)}, 128, 16, [("a", 0, 8, 0), ("b", 0, 8, 8)]
    )
    result = execute_read_ranges(
        executor,
        [
            ("one", ranges),
            ("two", bind_read_ranges({"c": (256, 8)}, 512, 8, [("c", 0, 8, 0)])),
        ],
    )
    assert [r.nbytes for r in result] == [16, 8]
    assert calls[0] == (
        "one",
        [128, 128],
        [16, 16],
        [64, 96],
        [8, 8],
        [[0], [8]],
        [[0], [0]],
        [[8], [8]],
    )


@pytest.mark.parametrize(
    "item",
    [
        ("a", -1, 1, 0),
        ("a", True, 1, 0),
        ("a", 1, 1.5, 0),
        ("a", 0, 1, False),
        ("a", 0, -1, 0),
        ("a", 0, 1, -1),
        ("a", 7, 2, 0),
        ("a", 0, 2, 7),
        ("unknown", 0, 1, 0),
    ],
)
def test_invalid_offsets_or_members(item):
    with pytest.raises(ValueError):
        bind_read_ranges({"a": (32, 8)}, 64, 8, [item])


def test_zero_length_and_empty_submissions():
    engine = Engine()
    ranges = bind_read_ranges({"a": (32, 8)}, 64, 8, [("a", 0, 0, 0)])
    assert (
        execute_read_ranges(MooncakeTransferEngineExecutor(engine), [("one", ranges)])
        == ()
    )
    assert not engine.calls


def test_multiple_inflight_reads_drain_before_return():
    events = []

    class Ticket:
        status = "COMPLETION_UNKNOWN"

        def drain(self, timeout_ms):
            events.append("drain")
            self.status = "COMPLETED"
            return self.status

    def submit(endpoint, *args):
        events.append(endpoint)
        return Ticket()

    engine = SimpleNamespace(submit_scatter_read=submit)
    executor = MooncakeTransferEngineExecutor(engine)
    jobs = [
        (name, bind_read_ranges({"a": (100, 10)}, dst, 10, [("a", 0, 10, 0)]))
        for name, dst in (("first", 200), ("second", 300))
    ]
    receipts = execute_read_ranges(executor, jobs, max_inflight_batches=2)
    assert [r.endpoint for r in receipts] == ["first", "second"]
    assert events == ["first", "second", "drain", "drain"]
    assert not executor.pending_transfer_ids()


def test_merge_checks_final_byte_and_rejects_overflow():
    with pytest.raises(ValueError, match="source allocation bounds"):
        bind_read_ranges({"a": (64, 8)}, 128, 32, [("a", 0, 7, 0), ("a", 7, 2, 7)])
    with pytest.raises(ValueError, match="overflows"):
        bind_read_ranges({"a": (64, 8)}, (1 << 64) - 2, 8, [("a", 0, 1, 0)])


@pytest.mark.parametrize("limit", [0, -1, True])
def test_batch_limits_are_checked_before_submission(limit):
    engine = Engine()
    ranges = bind_read_ranges({"a": (32, 8)}, 64, 8, [("a", 0, 2, 0)])
    with pytest.raises(ValueError):
        execute_read_ranges(
            MooncakeTransferEngineExecutor(engine),
            [("one", ranges)],
            max_batch_operations=limit,
        )
    assert not engine.calls
