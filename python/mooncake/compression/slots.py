"""Bounded slot pools, quarantine fences, receive credits, and batch slicing."""

from __future__ import annotations

from collections import deque
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
import threading

from .errors import QuarantinedSlotError

_DEFAULT_MAX_BATCH_ITEMS = 256
# Stay well below legacy 256 MiB Store SDK response buffers.
_DEFAULT_MAX_BATCH_BYTES = 128 * 1024 * 1024


class BoundedSlotPool:
    """Thread-safe bounded slot pool with explicit quarantine and close drain."""

    def __init__(self, slot_count: int) -> None:
        if slot_count <= 0:
            raise ValueError("slot_count must be positive")
        self.slot_count = slot_count
        self._cond = threading.Condition()
        self._free: deque[int] = deque(range(slot_count))
        self._active: set[int] = set()
        self._quarantined: dict[int, str] = {}
        self._closing = False

    def acquire(self, timeout: float | None = None) -> int:
        return self._acquire(1, timeout)[0]

    def _acquire(self, count: int, timeout: float | None) -> tuple[int, ...]:
        # Reserve a whole wave atomically. Two callers must never hold partial
        # banks while each waits for slots owned by the other.
        if not 1 <= count <= self.slot_count:
            raise ValueError("Invalid slot count")
        with self._cond:
            ready = self._cond.wait_for(
                lambda: len(self._free) >= count
                or self._closing
                or self.slot_count - len(self._quarantined) < count,
                timeout=timeout,
            )
            if self._closing:
                raise RuntimeError("Compression slot pool is closing")
            if not ready:
                raise TimeoutError("Timed out acquiring compression slot")
            if len(self._free) < count:
                raise QuarantinedSlotError("Too few healthy compression slots")
            slots = tuple(self._free.popleft() for _ in range(count))
            self._active.update(slots)
            return slots

    def release(self, slot_id: int) -> None:
        self._check_id(slot_id)
        with self._cond:
            if slot_id in self._quarantined:
                raise QuarantinedSlotError(
                    f"Slot {slot_id} is quarantined: {self._quarantined[slot_id]}"
                )
            if slot_id not in self._active:
                raise RuntimeError(f"Compression slot {slot_id} is not active")
            self._active.remove(slot_id)
            self._free.append(slot_id)
            self._cond.notify_all()

    def quarantine(self, slot_id: int, reason: str = "unsettled async failure") -> None:
        self._check_id(slot_id)
        with self._cond:
            self._active.discard(slot_id)
            if slot_id in self._free:
                self._free.remove(slot_id)
            self._quarantined[slot_id] = reason
            self._cond.notify_all()

    @property
    def active_count(self) -> int:
        with self._cond:
            return len(self._active)

    def quarantined_slots(self) -> dict[int, str]:
        with self._cond:
            return dict(self._quarantined)

    def begin_close(self, *, drain_timeout: float = 30.0) -> None:
        with self._cond:
            self._closing = True
            self._cond.notify_all()
            if not self._cond.wait_for(lambda: not self._active, timeout=drain_timeout):
                raise TimeoutError(
                    f"Timed out draining {len(self._active)} active slots"
                )

    @contextmanager
    def lease(
        self,
        timeout: float | None = None,
        *,
        on_error_drain: Callable[[int], None] | None = None,
    ) -> Iterator[int]:
        with self.lease_many(1, timeout=timeout, on_error_drain=on_error_drain) as ids:
            yield ids[0]

    @contextmanager
    def lease_many(
        self,
        count: int,
        *,
        timeout: float | None = None,
        on_error_drain: Callable[[int], None] | None = None,
    ) -> Iterator[tuple[int, ...]]:
        ids = self._acquire(count, timeout)
        try:
            yield ids
        except BaseException as exc:
            if on_error_drain is not None:
                failure = None
                for sid in ids:
                    try:
                        on_error_drain(sid)
                    except BaseException as err:
                        self.quarantine(sid, f"{type(exc).__name__} / {err}")
                        failure = err
                if failure is not None:
                    raise failure from exc
            raise
        finally:
            with self._cond:
                for sid in ids:
                    if sid in self._active:
                        self.release(sid)

    def _check_id(self, slot_id: int) -> None:
        if type(slot_id) is not int or not 0 <= slot_id < self.slot_count:
            raise ValueError(f"Invalid compression slot id: {slot_id!r}")


class ReceiveCredits(BoundedSlotPool):
    """Remote peer receive-slot credit tracker for P/D transfers."""

    def require_active(self, slot_id: int) -> None:
        self._check_id(slot_id)
        with self._cond:
            # Quarantine removes the slot from the active set under this lock.
            if slot_id not in self._active:
                raise ValueError(f"No active receive credit for slot {slot_id}")


class BatchSlicer:
    """Partition batch ranges by item count and cumulative byte budget."""

    def __init__(
        self,
        max_items: int = _DEFAULT_MAX_BATCH_ITEMS,
        max_bytes: int = _DEFAULT_MAX_BATCH_BYTES,
    ) -> None:
        if max_items <= 0 or max_bytes <= 0:
            raise ValueError("BatchSlicer limits must be positive")
        self.max_items = max_items
        self.max_bytes = max_bytes

    def iter_ranges(
        self,
        total_items: int,
        item_bytes: Sequence[int] | Callable[[int], int] | None = None,
    ) -> Iterator[tuple[int, int]]:
        if total_items < 0:
            raise ValueError("total_items must be non-negative")
        start = acc = 0
        for idx in range(total_items):
            size = (
                0
                if item_bytes is None
                else (item_bytes(idx) if callable(item_bytes) else int(item_bytes[idx]))
            )
            if size < 0:
                raise ValueError(f"Negative byte estimate at index {idx}: {size}")
            if idx > start and (
                idx - start >= self.max_items or acc + size > self.max_bytes
            ):
                yield (start, idx)
                start, acc = idx, 0
            acc += size
        if total_items:
            yield (start, total_items)
