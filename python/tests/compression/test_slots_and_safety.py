"""Unit tests for BoundedSlotPool, quarantine, credits, BatchSlicer, and clear_traceback."""

from __future__ import annotations

import gc
import threading
import time
import weakref

import pytest

from mooncake.compression import (
    BatchSlicer,
    BoundedSlotPool,
    QuarantinedSlotError,
    ReceiveCredits,
    clear_traceback,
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

    t = threading.Thread(target=lambda: (time.sleep(0.03), pool.release(s0)))
    t.start()
    pool.begin_close(drain_timeout=2.0)
    t.join()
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
