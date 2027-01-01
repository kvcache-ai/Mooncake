"""Unit tests for BoundedSlotPool, quarantine, credits, BatchSlicer, and clear_traceback."""

from __future__ import annotations

import gc
from concurrent.futures import ThreadPoolExecutor
import weakref

import pytest

from mooncake.compression import (
    BatchSlicer,
    BoundedSlotPool,
    FormatMismatchError,
    PD_PROTOCOL_VERSION,
    QuarantinedSlotError,
    ReceiveCredits,
    clear_traceback,
    negotiate_pd_peer,
    validate_pd_frame_header,
)


def test_bounded_slot_pool_quarantine_and_base_exception_rollback() -> None:
    pool = BoundedSlotPool(2)
    with pool.lease() as s0:
        assert s0 == 0 and pool.active_count == 1
    assert pool.active_count == 0

    drained: list[int] = []
    with pytest.raises(KeyboardInterrupt):
        with pool.lease(on_error_drain=drained.append):
            raise KeyboardInterrupt("cancelled")
    assert (
        len(drained) == 1 and pool.active_count == 0 and pool.quarantined_slots() == {}
    )

    with pytest.raises(RuntimeError, match="wedged"):
        with pool.lease(
            on_error_drain=lambda sid: (_ for _ in ()).throw(RuntimeError("wedged"))
        ):
            raise ValueError("kernel failed")

    q = pool.quarantined_slots()
    assert len(q) == 1
    good_slot = pool.acquire()
    assert good_slot not in q
    pool.quarantine(good_slot, "second")
    with pytest.raises(QuarantinedSlotError):
        pool.acquire(timeout=0.05)


def test_slot_pool_drain_credits_slicer_and_traceback() -> None:
    pool = BoundedSlotPool(1)
    s0 = pool.acquire()
    with pytest.raises(TimeoutError):
        pool.acquire(timeout=0.02)

    with ThreadPoolExecutor(1) as executor:
        closing = executor.submit(pool.begin_close, drain_timeout=3)
        try:
            # begin_close wakes pending acquisitions before it waits for leases.
            with pytest.raises(RuntimeError, match="closing"):
                pool.acquire(timeout=2)
            assert not closing.done()
        finally:
            pool.release(s0)
        closing.result()
    with pytest.raises(RuntimeError, match="closing"):
        pool.acquire()

    credits = ReceiveCredits(2)
    c0, c1 = credits.acquire(), credits.acquire()
    credits.release(c0)
    credits.quarantine(c1, "peer timeout")
    assert credits.active_count == 0 and credits.acquire() == c0

    slicer = BatchSlicer(max_items=2, max_bytes=100)
    assert list(slicer.iter_ranges(0)) == []
    assert list(slicer.iter_ranges(5)) == [(0, 2), (2, 4), (4, 5)]
    assert list(slicer.iter_ranges(4, [60, 50, 200, 10])) == [
        (0, 1),
        (1, 2),
        (2, 3),
        (3, 4),
    ]

    class _Sentinel:
        pass

    def _capture():
        obj = _Sentinel()
        ref = weakref.ref(obj)
        try:
            raise RuntimeError("boom")
        except RuntimeError as exc:
            clear_traceback(exc)
            return exc, ref

    err, sentinel_ref = _capture()
    assert err.__traceback__ is None
    gc.collect()
    assert sentinel_ref() is None


def test_wave_lease_is_atomic_and_drains_every_slot():
    pool = BoundedSlotPool(2)
    with pool.lease():
        with pytest.raises(TimeoutError):
            with pool.lease_many(2, timeout=0):
                pytest.fail("partial lease")
        assert pool.active_count == 1
    drained = []

    def drain(sid):
        drained.append(sid)
        if sid == 0:
            raise RuntimeError("unsettled")

    with pytest.raises(RuntimeError, match="unsettled"):
        with pool.lease_many(2, on_error_drain=drain):
            raise ValueError("failed")
    assert sorted(drained) == [0, 1] and pool.active_count == 0
    assert list(pool.quarantined_slots()) == [0]


def test_interrupted_drain_waits_for_completion():
    from concurrent.futures import Future
    from unittest.mock import patch
    from mooncake.compression.store_base import _drain

    fut = Future()
    fut.set_running_or_notify_cancel()

    def interrupted():
        yield KeyboardInterrupt()
        fut.set_result(None)
        yield None

    with patch.object(fut, "exception", side_effect=interrupted()):
        with pytest.raises(KeyboardInterrupt):
            _drain(fut)
    assert fut.done()


def test_validate_pd_frame_header_rejects_missing_and_malformed_fields() -> None:
    pool = BoundedSlotPool(2)
    base = {
        "version": PD_PROTOCOL_VERSION,
        "epoch": "e1",
        "profile": "p1",
        "slot_id": 0,
        "lengths": [8, 4],
    }

    missing_slot = {k: v for k, v in base.items() if k != "slot_id"}
    with pytest.raises(FormatMismatchError, match="slot_id"):
        validate_pd_frame_header(
            missing_slot,
            expected_epoch="e1",
            expected_profiles=("p1",),
            slot_pool=pool,
            slot_capacities=(16, 16),
        )

    for bad_slot in (None, "0", "bad", 1.5, False, True, []):
        with pytest.raises(FormatMismatchError, match="slot_id"):
            validate_pd_frame_header(
                {**base, "slot_id": bad_slot},
                expected_epoch="e1",
                expected_profiles=("p1",),
                slot_pool=pool,
                slot_capacities=(16, 16),
            )

    for bad_lengths in (None, 8, "12", b"12", ["bad"], [8.5], [True], [None]):
        with pytest.raises(FormatMismatchError, match="lengths"):
            validate_pd_frame_header(
                {**base, "lengths": bad_lengths},
                expected_epoch="e1",
                expected_profiles=("p1",),
                slot_pool=pool,
                slot_capacities=(16, 16),
            )


def test_negotiate_pd_peer_rejects_non_positive_or_malformed_fields() -> None:
    base = {
        "version": PD_PROTOCOL_VERSION,
        "profile": "p1",
        "execution": "decode",
        "page_size": 16,
        "slots": [{"ptrs": [4096], "capacities": [64]}],
    }

    for bad_page_size in (None, 0, -16, "16", "bad", 1.5, False, True, []):
        reg = (
            {k: v for k, v in base.items() if k != "page_size"}
            if bad_page_size is None
            else {**base, "page_size": bad_page_size}
        )
        with pytest.raises(FormatMismatchError, match="page_size"):
            negotiate_pd_peer(("p1",), reg, local_role="encode")

    for bad_alts in (None, 123, "p2", b"p2", {"p2": {}}):
        with pytest.raises(FormatMismatchError, match="alternatives"):
            negotiate_pd_peer(
                ("p1",), {**base, "alternatives": bad_alts}, local_role="encode"
            )

    for bad_slots in (
        [{"ptrs": None, "capacities": [64]}],
        [{"ptrs": "4096", "capacities": [64]}],
        [{"ptrs": ["bad"], "capacities": [64]}],
        [{"ptrs": [True], "capacities": [64]}],
        [{"ptrs": [4096.0], "capacities": [64]}],
        [{"ptrs": [4096], "capacities": None}],
        [{"ptrs": [4096], "capacities": "64"}],
        [{"ptrs": [4096], "capacities": [False]}],
    ):
        with pytest.raises(FormatMismatchError):
            negotiate_pd_peer(
                ("p1",), {**base, "slots": bad_slots}, local_role="encode"
            )
