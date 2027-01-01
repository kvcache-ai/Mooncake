"""Basic Gather objects: opaque keys, affine source geometry and registered range reads."""

from __future__ import annotations

import ctypes
import hashlib
from collections import OrderedDict
from collections.abc import Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from functools import cached_property
from itertools import pairwise
from threading import Condition, Lock
from typing import NamedTuple, Protocol

from .manifest import ObjectGeometry, disjoint, integer
from .planner import plan_byte_ranges
from .serde import (
    _MAX_BODY,
    _PREFIX,
    _payload_start,
    decode_geometry,
    unpack_gather_prefix,
)

GATHER_HEADER_BYTES = 4096  # Minimum registered scratch size, in bytes.


@dataclass(frozen=True, eq=False)
class StoreReadTarget:
    """Caller-owned registration, logical selection and byte layout for slot zero."""

    geometry: ObjectGeometry
    address: int

    def __post_init__(self) -> None:
        integer(self.address, "registered address", 1)
        if len(self.geometry.part_sizes) != 1:
            raise ValueError(
                "batch_get_into requires one registered destination extent"
            )
        integer(self.address + self.geometry.part_sizes[0], "registered end")

    @cached_property
    def spans(self) -> tuple[tuple[int, int], ...]:
        return self.geometry.physical_spans()[0]

    @property
    def nbytes(self) -> int:
        return self.geometry.part_sizes[0]


class _Store(Protocol):
    def prepare_get_into_ranges_snapshot(self, keys: list[str], /) -> object: ...
    def get_into_ranges_from_snapshot(
        self,
        snapshot: object,
        pointers: list[int],
        keys: list[list[str]],
        destinations: list[list[list[int]]],
        sources: list[list[list[int]]],
        sizes: list[list[list[int]]],
        /,
    ) -> list[list[list[int]]]: ...


class _Plan(NamedTuple):
    src: list[int]
    dst: list[int]
    lengths: list[int]
    useful: int


class _Scratch(NamedTuple):
    view: memoryview
    address: int


class _PageError(ValueError):
    """An individual page cannot be decoded, planned or served within budget."""


def _check_slot_spans(ordered: list[int], spans: tuple[tuple[int, int], ...]) -> None:
    # Split at gaps at least as large as the target extent. Within a
    # group, copies of any one span are displaced by at most spread.
    extent = spans[-1][1]
    origin = ordered[0]
    gap = extent
    spread = 0
    for a, b in pairwise(ordered):
        step = b - a
        if step >= extent:
            origin = b
        else:
            if step < gap:
                gap = step
            if b - origin > spread:
                spread = b - origin
    if gap == extent:
        return
    if len(ordered) * len(spans) > 10_000_000:
        raise ValueError("Gather alias validation budget exceeded")

    # With two slots, merge-scan the spans against a shifted copy.
    # The right end of the unshifted list only needs to advance.
    if len(ordered) == 2:
        shift = ordered[1] - ordered[0]
        cursor = iter(spans)
        other = next(cursor)
        for lo, hi in spans:
            start = lo + shift
            while other[1] <= start:
                other = next(cursor, None)
                if other is None:
                    return
            if other[0] < hi + shift:
                raise ValueError("overlapping physical bytes")
        return

    # A span can collide with its own copies, or the next span can
    # interleave. Only expand the suffix starting with the first such
    # pair. Translating the first slot to zero reuses its span tuples.
    end = 0
    for i, (lo, hi) in enumerate(spans):
        if hi - lo > gap:
            raise ValueError("overlapping physical bytes")
        if lo < end:
            tail = spans[i - 1 :]
            base = tail[0][0]
            # For equally spaced slots, disjoint spans modulo the slot
            # stride are sufficient. Check only already ordered residues.
            if ordered[-1] - ordered[0] == gap * (len(ordered) - 1):
                limit = 0
                for left, right in tail:
                    lane = (left - base) % gap
                    if lane < limit:
                        break
                    limit = lane + (right - left)
                    if limit > gap:
                        break
                else:
                    return

            # The converse layout repeats spans at a fixed pitch. Check
            # the gap back to the first lane across the period boundary.
            period = tail[1][0] - base
            lanes = sorted(off % period for off in ordered)
            room = period + lanes[0] - lanes[-1]
            for left, right in pairwise(lanes):
                if right - left < room:
                    room = right - left
            if all((lo - base) % period + hi - lo <= room for lo, hi in tail):
                return

            origins = iter(ordered)
            first = next(origins)
            relative = (off - first for off in origins)
            expanded = [(lo + off, hi + off) for off in relative for lo, hi in tail]
            expanded.extend(tail)
            disjoint(expanded)
            return
        end = hi + spread


class GatherPageReader:
    """Synchronously restore opaque physical keys. Keep the scratch and targets registered.

    Each call confirms the source prefix. Parsed manifests are cached by fingerprint;
    plans also bind to the particular immutable target registration. Return local useful bytes per page and -1 for an incomplete suffix.
    """

    @staticmethod
    def scratch_bytes(batch_pages: int) -> int:
        """Size a registered workspace for all prefixes or one maximum-size manifest."""
        return max(
            _MAX_BODY,
            integer(batch_pages, "batch pages", minimum=1) * _PREFIX.size,
        )

    def __init__(
        self,
        store: _Store,
        target: StoreReadTarget,
        scratch: bytearray,
        *,
        additional_targets: Sequence[StoreReadTarget] = (),
        max_batch_operations: int = 4096,
        max_batch_bytes: int = 64 << 20,
        max_inflight_batches: int = 1,
    ):
        self.max_inflight_batches = integer(
            max_inflight_batches, "max_inflight_batches", 1
        )
        self._store = store
        self._max_batch_ops = integer(max_batch_operations, "batch operations", 1)
        self._max_batch_bytes = integer(max_batch_bytes, "batch bytes", 1)
        self._scratch = memoryview(scratch)
        if len(scratch) < GATHER_HEADER_BYTES:
            raise ValueError("insufficient Gather scratch")
        self._address = ctypes.addressof(ctypes.c_char.from_buffer(self._scratch))
        self._targets = (target, *additional_targets)
        for view in self._targets:
            if (
                self._address < view.address + view.nbytes
                and view.address < self._address + len(scratch)
            ):
                raise ValueError("Gather scratch overlaps a destination")
        self._cache: OrderedDict[bytes, ObjectGeometry] = OrderedDict()
        self._plans: OrderedDict[tuple[bytes, StoreReadTarget], _Plan] = OrderedDict()
        self._cached_ranges = 0
        self._lock = Lock()
        self._plan_ready = Condition()
        self._loading: set[bytes] = set()
        self._workers: ThreadPoolExecutor | None = None
        self._last_ranges: dict[StoreReadTarget, int] = {}
        self._closed = False

    def close(self) -> None:
        """Drain pending reads before the caller unregisters its buffers."""
        with self._lock:
            self._closed = True
            if self._workers is not None:
                self._workers.shutdown(wait=True)
                self._workers = None

    def _read_manifest(
        self, key: str, prefix: bytes, snapshot: object, scratch: _Scratch
    ) -> ObjectGeometry | None:
        try:
            n, fingerprint = unpack_gather_prefix(prefix)
        except ValueError as exc:
            raise _PageError(str(exc)) from exc
        body = bytearray()
        while len(body) < n:
            length = min(n - len(body), len(scratch.view), self._max_batch_bytes)
            got = self._store.get_into_ranges_from_snapshot(
                snapshot,
                [scratch.address],
                [[key]],
                [[[0]]],
                [[[_PREFIX.size + len(body)]]],
                [[[length]]],
            )
            if got != [[[length]]]:
                return None
            body.extend(scratch.view[:length])
        if hashlib.sha256(body).digest() != fingerprint:
            return None
        try:
            manifest = decode_geometry(bytes(body))
        except ValueError as exc:
            raise _PageError(str(exc)) from exc
        if len(manifest.part_sizes) != 1:
            raise _PageError("Gather requires one payload")
        return manifest

    def _plan(
        self, target: StoreReadTarget, manifest: ObjectGeometry, header_bytes: int
    ) -> _Plan:
        ranges = plan_byte_ranges(manifest, target.geometry)
        return _Plan(
            [header_bytes + r.source_offset for r in ranges],
            [r.target_offset for r in ranges],
            [r.nbytes for r in ranges],
            target.geometry.useful_bytes,
        )

    def batch_get_into(
        self,
        keys: Sequence[str],
        buffer_ptrs: Sequence[int],
        buffer_sizes: Sequence[int],
        *,
        target_manifest: StoreReadTarget | None = None,
    ) -> list[int]:
        if len(keys) != len(buffer_ptrs) or len(keys) != len(buffer_sizes):
            raise ValueError("keys and slot vectors differ in length")
        if target_manifest is None:
            if len(self._targets) != 1:
                raise ValueError("select a bound target")
            entry = self._targets[0]
        elif target_manifest in self._targets:
            entry = target_manifest
        else:
            raise ValueError("unknown target binding")
        spans = entry.spans
        extent = spans[-1][1]
        offsets: list[int] = []
        for key, ptr, size in zip(keys, buffer_ptrs, buffer_sizes, strict=True):
            if not isinstance(key, str) or not key:
                raise ValueError("invalid object key")
            offset = integer(ptr, "slot origin") - entry.address
            if (
                offset < 0
                or integer(size, "slot capacity") < extent
                or offset + size > entry.nbytes
            ):
                raise ValueError("Gather destination outside bound region")
            offsets.append(offset)
        # Two disjoint slot extents need neither a sort nor an interval walk.
        if len(offsets) > 2 or (
            len(offsets) == 2 and abs(offsets[1] - offsets[0]) < extent
        ):
            _check_slot_spans(sorted(offsets), spans)
        with self._lock:
            if self._closed:
                raise RuntimeError("GatherPageReader is closed")
            width = 1
            # Use the previous plan only as a cost hint. Every page still
            # resolves its own prefix and plan in the current snapshot.
            if (
                self.max_inflight_batches > 1
                and len(keys) >= 32
                and self._last_ranges.get(entry, 0) >= 64
                and len(set(keys)) == len(keys)
            ):
                width = min(
                    self.max_inflight_batches,
                    len(keys) // 8,
                    len(self._scratch) // GATHER_HEADER_BYTES,
                )
            if width == 1:
                result, ranges = self._read_pages(
                    entry, keys, offsets, _Scratch(self._scratch, self._address)
                )
            else:
                result, ranges = self._read_parallel(entry, keys, offsets, width)
            if self.max_inflight_batches > 1 and result:
                self._last_ranges[entry] = ranges // len(result)
        return result + [-1] * (len(keys) - len(result))

    def _read_parallel(
        self,
        entry: StoreReadTarget,
        keys: Sequence[str],
        offsets: list[int],
        width: int,
    ) -> tuple[list[int], int]:
        if self._workers is None:
            self._workers = ThreadPoolExecutor(max_workers=self.max_inflight_batches)
        capacity = len(self._scratch) // width
        futures: list[Future[tuple[list[int], int]]] = []
        try:
            for i in range(width):
                start = i * len(keys) // width
                stop = (i + 1) * len(keys) // width
                base = i * capacity
                scratch = _Scratch(
                    self._scratch[base : base + capacity], self._address + base
                )
                futures.append(
                    self._workers.submit(
                        self._read_pages,
                        entry,
                        keys[start:stop],
                        offsets[start:stop],
                        scratch,
                    )
                )

            result: list[int] = []
            ranges = 0
            # Drain every worker. Only page-local errors beyond a known gap
            # are irrelevant; backend and execution failures still propagate.
            for i, future in enumerate(futures):
                in_prefix = len(result) == i * len(keys) // width
                try:
                    pages, count = future.result()
                except _PageError:
                    if in_prefix:
                        raise
                    continue
                if in_prefix:
                    result.extend(pages)
                    ranges += count
        except BaseException:
            # A failed submission or worker must not leave sibling reads
            # writing into buffers that the caller may now unregister.
            self._workers.shutdown(wait=True, cancel_futures=True)
            self._workers = None
            raise
        return result, ranges

    def _read_pages(
        self,
        entry: StoreReadTarget,
        keys: Sequence[str],
        offsets: list[int],
        scratch: _Scratch,
    ) -> tuple[list[int], int]:
        n = min(
            len(scratch.view) // _PREFIX.size,
            self._max_batch_ops,
            self._max_batch_bytes // _PREFIX.size,
        )
        if n < 1:
            raise ValueError("Gather prefix exceeds transfer budget")
        result: list[int] = []
        ranges = 0
        for start in range(0, len(keys), n):
            batch = list(keys[start : start + n])
            snapshot = self._store.prepare_get_into_ranges_snapshot(
                list(dict.fromkeys(batch))
            )
            selected, error = self._resolve_plans(entry, batch, snapshot, scratch)
            completed = self._copy_pages(
                entry.address,
                batch,
                offsets[start : start + len(selected)],
                selected,
                snapshot,
                scratch,
            )
            result.extend(completed)
            if self.max_inflight_batches > 1:
                ranges += sum(len(plan.src) for _, plan in selected[: len(completed)])
            # Header resolution can run ahead of payload verification.
            # An earlier short read takes precedence over a later bad page.
            if len(completed) != len(selected):
                break
            if error is not None:
                raise error
            if len(completed) != len(batch):
                break
        return result, ranges

    def _resolve_plans(
        self,
        entry: StoreReadTarget,
        batch: list[str],
        snapshot: object,
        scratch: _Scratch,
    ) -> tuple[list[tuple[bytes, _Plan]], _PageError | None]:
        """Read all prefixes first; body fetches may reuse the same scratch."""
        sizes = [[_PREFIX.size] for _ in batch]
        received = self._store.get_into_ranges_from_snapshot(
            snapshot,
            [scratch.address],
            [batch],
            [[[i * _PREFIX.size] for i in range(len(batch))]],
            [[[0] for _ in batch]],
            [sizes],
        )
        if len(received) != 1 or len(received[0]) != len(batch):
            raise ValueError("invalid prefix result shape")
        prefixes = bytes(scratch.view[: len(batch) * _PREFIX.size])
        selected: list[tuple[bytes, _Plan]] = []
        for i, key in enumerate(batch):
            if received[0][i] != sizes[i]:
                break
            prefix = prefixes[i * _PREFIX.size : (i + 1) * _PREFIX.size]
            # Reuse the previous plan without taking a cache lock per page.
            if selected and selected[-1][0] == prefix:
                selected.append(selected[-1])
                continue
            try:
                plan = self._page_plan(entry, key, prefix, snapshot, scratch)
            except _PageError as exc:
                return selected, exc
            if plan is None:
                break
            selected.append((prefix, plan))
        return selected, None

    def _page_plan(
        self,
        entry: StoreReadTarget,
        key: str,
        prefix: bytes,
        snapshot: object,
        scratch: _Scratch,
    ) -> _Plan | None:
        cache_key = (prefix, entry)
        with self._plan_ready:
            # A failed read is specific to its key and snapshot. Waiters
            # recheck the caches and can retry with their own object.
            while prefix in self._loading:
                self._plan_ready.wait()
            plan = self._plans.get(cache_key)
            if plan is not None:
                self._plans.move_to_end(cache_key)
                return plan
            manifest = self._cache.get(prefix)
            if manifest is not None:
                self._cache.move_to_end(prefix)
            self._loading.add(prefix)

        try:
            if manifest is None:
                manifest = self._read_manifest(key, prefix, snapshot, scratch)
                if manifest is None:
                    return None
                with self._plan_ready:
                    self._cache[prefix] = manifest
                    if len(self._cache) > 64:
                        self._cache.popitem(last=False)
            try:
                plan = self._plan(
                    entry, manifest, _payload_start(_PREFIX.unpack(prefix)[1])
                )
            except ValueError as exc:
                raise _PageError(str(exc)) from exc
            if len(plan.src) <= 100_000:
                with self._plan_ready:
                    self._plans[cache_key] = plan
                    self._cached_ranges += len(plan.src)
                    while self._cached_ranges > 100_000 or len(self._plans) > 64:
                        _, removed = self._plans.popitem(last=False)
                        self._cached_ranges -= len(removed.src)
            return plan
        finally:
            with self._plan_ready:
                self._loading.remove(prefix)
                self._plan_ready.notify_all()

    def _copy_pages(
        self,
        address: int,
        keys: list[str],
        offsets: list[int],
        selected: list[tuple[bytes, _Plan]],
        snapshot: object,
        scratch: _Scratch,
    ) -> list[int]:
        """Read a whole page and its layout proof in the same snapshot call."""
        result: list[int] = []
        pos = 0
        while pos < len(selected):
            stop = pos
            ops = byte_count = 0
            while stop < len(selected):
                plan = selected[stop][1]
                next_ops = ops + len(plan.src) + 1
                next_bytes = byte_count + plan.useful + _PREFIX.size
                if next_ops > self._max_batch_ops or next_bytes > self._max_batch_bytes:
                    break
                ops, byte_count = next_ops, next_bytes
                stop += 1
            if stop == pos:
                raise _PageError("one Gather page exceeds the transfer budget")
            group = selected[pos:stop]
            names = keys[pos:stop]
            lengths = [plan.lengths for _, plan in group]
            got = self._store.get_into_ranges_from_snapshot(
                snapshot,
                [address, scratch.address],
                [names, names],
                [
                    [
                        [base + v for v in plan.dst]
                        for base, (_, plan) in zip(
                            offsets[pos:stop], group, strict=True
                        )
                    ],
                    [[j * _PREFIX.size] for j in range(len(group))],
                ],
                [[plan.src for _, plan in group], [[0] for _ in group]],
                [lengths, [[_PREFIX.size] for _ in group]],
            )
            if len(got) != 2 or any(len(row) != len(group) for row in got):
                raise ValueError("invalid payload result shape")
            for j, (tag, pl) in enumerate(group):
                if (
                    got[0][j] != pl.lengths
                    or got[1][j] != [_PREFIX.size]
                    or bytes(scratch.view[j * _PREFIX.size : (j + 1) * _PREFIX.size])
                    != tag
                ):
                    return result
                result.append(pl.useful)
            pos = stop
        return result
