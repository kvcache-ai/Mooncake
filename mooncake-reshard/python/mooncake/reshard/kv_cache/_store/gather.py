"""Basic Gather objects: opaque keys, affine source geometry and registered range reads."""

from __future__ import annotations

import ctypes
import hashlib
from collections import OrderedDict
from collections.abc import Sequence
from dataclasses import dataclass, field
from functools import cached_property
from itertools import pairwise
from threading import Lock
from typing import NamedTuple

from .coalesced_read import CoalescedReadPlan
from .manifest import ObjectGeometry, disjoint, integer
from .planner import plan_byte_ranges
from .range_template import SnapshotStore, select_range_executor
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
    host_buffer: memoryview | None = field(default=None, kw_only=True, repr=False)

    def __post_init__(self) -> None:
        integer(self.address, "registered address", 1)
        if len(self.geometry.part_sizes) != 1:
            raise ValueError(
                "batch_get_into requires one registered destination extent"
            )
        integer(self.address + self.geometry.part_sizes[0], "registered end")
        if self.host_buffer is not None:
            view = self.host_buffer
            if view.readonly or not view.c_contiguous or view.nbytes < self.nbytes:
                raise ValueError(
                    "host_buffer must be writable and cover the registered extent"
                )
            view = view.cast("B")[: self.nbytes]
            if ctypes.addressof(ctypes.c_char.from_buffer(view)) != self.address:
                raise ValueError("host_buffer does not start at the bound address")
            object.__setattr__(self, "host_buffer", view)

    @classmethod
    def from_host_buffer(
        cls, geometry: ObjectGeometry, host_buffer: memoryview
    ) -> StoreReadTarget:
        """Bind a caller-registered, writable CPU view, retaining its owner."""
        try:
            address = ctypes.addressof(ctypes.c_char.from_buffer(host_buffer))
        except (TypeError, ValueError) as exc:
            raise ValueError(
                "host_buffer must be nonempty, writable and C-contiguous"
            ) from exc
        return cls(geometry, address, host_buffer=host_buffer)

    @cached_property
    def spans(self) -> tuple[tuple[int, int], ...]:
        return self.geometry.physical_spans()[0]

    @property
    def nbytes(self) -> int:
        return self.geometry.part_sizes[0]


class _Plan(NamedTuple):
    template: object
    range_count: int
    useful: int
    coalesced_read: CoalescedReadPlan | None = None

    @property
    def cached_range_count(self) -> int:
        return self.range_count + (
            len(self.coalesced_read.src) if self.coalesced_read is not None else 0
        )


class GatherPageReader:
    """Synchronously restore opaque physical keys. Keep the scratch and targets registered.

    Each call confirms the source prefix. Parsed manifests are cached by fingerprint;
    plans also bind to the particular immutable target registration.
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
        store: SnapshotStore,
        target: StoreReadTarget,
        scratch: bytearray,
        *,
        additional_targets: Sequence[StoreReadTarget] = (),
        max_batch_operations: int = 4096,
        max_batch_bytes: int = 64 << 20,
    ):
        self._store = store
        self._max_batch_ops = integer(max_batch_operations, "batch operations", 1)
        self._max_batch_bytes = integer(max_batch_bytes, "batch bytes", 1)
        self._range_executor = select_range_executor(
            store, max_ops=self._max_batch_ops, max_bytes=self._max_batch_bytes
        )
        self._prefix_template = self._range_executor.prepare_get_into_ranges_template(
            [0], [0], [_PREFIX.size]
        )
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
        self._last_disjoint_signature: (
            tuple[tuple[StoreReadTarget, int], ...] | None
        ) = None
        self._lock = Lock()

    def _manifest(
        self, key: str, prefix: bytes, snapshot: object
    ) -> ObjectGeometry | None:
        cached = self._cache.get(prefix)
        if cached is not None:
            self._cache.move_to_end(prefix)
            return cached
        n, fingerprint = unpack_gather_prefix(prefix)
        body = bytearray()
        while len(body) < n:
            length = min(n - len(body), len(self._scratch), self._max_batch_bytes)
            got = self._store.get_into_ranges_from_snapshot(
                snapshot,
                [self._address],
                [[key]],
                [[[0]]],
                [[[_PREFIX.size + len(body)]]],
                [[[length]]],
            )
            if got != [[[length]]]:
                return None
            body.extend(self._scratch[:length])
        if hashlib.sha256(body).digest() != fingerprint:
            return None
        manifest = decode_geometry(bytes(body))
        if len(manifest.part_sizes) != 1:
            raise ValueError("Gather requires one payload")
        self._cache[prefix] = manifest
        if len(self._cache) > 64:
            self._cache.popitem(last=False)
        return manifest

    def _plan(
        self, target: StoreReadTarget, manifest: ObjectGeometry, header_bytes: int
    ) -> _Plan:
        ranges = plan_byte_ranges(manifest, target.geometry)
        coalesced_read = None
        if (
            target.host_buffer is not None
            and target.geometry.useful_bytes + _PREFIX.size <= len(self._scratch)
        ):
            coalesced_read = CoalescedReadPlan.build(
                manifest, target.geometry, header_bytes, ranges
            )
        handle = self._range_executor.prepare_get_into_ranges_template(
            [r.target_offset for r in ranges],
            [header_bytes + r.source_offset for r in ranges],
            [r.nbytes for r in ranges],
        )
        return _Plan(handle, len(ranges), target.geometry.useful_bytes, coalesced_read)

    def batch_get_into(
        self,
        keys: Sequence[str],
        buffer_ptrs: Sequence[int],
        buffer_sizes: Sequence[int],
        *,
        target_manifest: StoreReadTarget | None = None,
        targets: Sequence[StoreReadTarget] | None = None,
    ) -> list[int]:
        """Read ordered pages into one binding or independent objects into per-key bindings.

        Return useful bytes per successful key and -1 for an incomplete read.
        """
        if targets is not None:
            if target_manifest is not None:
                raise ValueError("supply either target_manifest or targets")
            return self.batch_get_into_targets(
                keys, buffer_ptrs, buffer_sizes, targets=targets
            )
        if len(keys) != len(buffer_ptrs) or len(keys) != len(buffer_sizes):
            raise ValueError("keys and slot vectors differ in length")
        if target_manifest is None:
            if len(self._targets) != 1:
                raise ValueError("select a bound target")
            binding = self._targets[0]
        elif target_manifest in self._targets:
            binding = target_manifest
        else:
            raise ValueError("unknown target binding")
        offsets = self._offsets(binding, keys, buffer_ptrs, buffer_sizes)
        result: list[int] = []
        with self._lock:
            n = min(
                len(self._scratch) // _PREFIX.size,
                self._max_batch_ops,
                self._max_batch_bytes // _PREFIX.size,
            )
            if n < 1:
                raise ValueError("Gather prefix exceeds transfer budget")
            for start in range(0, len(keys), n):
                batch = list(keys[start : start + n])
                snapshot = self._store.prepare_get_into_ranges_snapshot(
                    list(dict.fromkeys(batch))
                )
                selected = self._resolve_plans(binding, batch, snapshot)
                completed = self._copy_pages(
                    binding,
                    batch,
                    offsets[start : start + len(selected)],
                    selected,
                    snapshot,
                )
                result.extend(completed)
                if len(completed) != len(selected):
                    break
                if len(selected) != len(batch):
                    break
        return result + [-1] * (len(keys) - len(result))

    @staticmethod
    def _offsets(
        entry: StoreReadTarget,
        keys: Sequence[str],
        buffer_ptrs: Sequence[int],
        buffer_sizes: Sequence[int],
    ) -> list[int]:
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
        ordered = sorted(offsets)
        if any(a + extent > b for a, b in pairwise(ordered)):
            if len(offsets) * len(spans) > 10_000_000:
                raise ValueError("Gather alias validation budget exceeded")
            disjoint([(lo + off, hi + off) for off in offsets for lo, hi in spans])
        return offsets

    def _read_prefixes(self, batch: list[str], snapshot: object) -> list[bytes | None]:
        sizes = [[_PREFIX.size] for _ in batch]
        received = self._store.get_into_ranges_from_snapshot(
            snapshot,
            [self._address],
            [batch],
            [[[i * _PREFIX.size] for i in range(len(batch))]],
            [[[0] for _ in batch]],
            [sizes],
        )
        if len(received) != 1 or len(received[0]) != len(batch):
            raise ValueError("invalid prefix result shape")
        prefixes = bytes(self._scratch[: len(batch) * _PREFIX.size])
        return [
            (
                prefixes[i * _PREFIX.size : (i + 1) * _PREFIX.size]
                if length == sizes[i]
                else None
            )
            for i, length in enumerate(received[0])
        ]

    def _verified_plan(
        self, entry: StoreReadTarget, key: str, prefix: bytes, snapshot: object
    ) -> _Plan | None:
        cache_key = (prefix, entry)
        plan = self._plans.get(cache_key)
        if plan is None:
            manifest = self._manifest(key, prefix, snapshot)
            if manifest is None:
                return None
            plan = self._plan(
                entry, manifest, _payload_start(_PREFIX.unpack(prefix)[1])
            )
            if plan.cached_range_count <= 100_000:
                self._plans[cache_key] = plan
                self._cached_ranges += plan.cached_range_count
                while self._cached_ranges > 100_000 or len(self._plans) > 64:
                    _, removed = self._plans.popitem(last=False)
                    self._cached_ranges -= removed.cached_range_count
        else:
            self._plans.move_to_end(cache_key)
        return plan

    def _resolve_plans(
        self, entry: StoreReadTarget, batch: list[str], snapshot: object
    ) -> list[tuple[bytes, _Plan]]:
        selected: list[tuple[bytes, _Plan]] = []
        for key, prefix in zip(
            batch, self._read_prefixes(batch, snapshot), strict=True
        ):
            if prefix is None:
                break
            plan = self._verified_plan(entry, key, prefix, snapshot)
            if plan is None:
                break
            selected.append((prefix, plan))
        return selected

    def _destinations_are_disjoint(
        self, targets: Sequence[StoreReadTarget], pointers: Sequence[int]
    ) -> bool:
        # Registration extents may overlap (several views into one host pool).
        # Only the actual bytes written must be disjoint. Slot translations
        # preserve that proof; keep one bounded, address-relative cache entry.
        low = min(pointers)
        signature = tuple((t, p - low) for t, p in zip(targets, pointers, strict=True))
        if self._last_disjoint_signature == signature:
            return True
        if sum(len(t.spans) for t in targets) > 100_000:
            return False
        spans = sorted((p + a, p + b) for t, p in signature for a, b in t.spans)
        if any(a[1] > b[0] for a, b in pairwise(spans)):
            return False
        self._last_disjoint_signature = signature
        return True

    def batch_get_into_targets(
        self,
        keys: Sequence[str],
        buffer_ptrs: Sequence[int],
        buffer_sizes: Sequence[int],
        *,
        targets: Sequence[StoreReadTarget],
    ) -> list[int]:
        """Return each object's byte count or -1, in input order.

        Disjoint views can share one snapshot and submission. Overlapping
        destinations are written in caller order. Callers decide which
        objects must all succeed before using a composite result.
        """
        n = len(keys)
        if len(buffer_ptrs) != n or len(buffer_sizes) != n or len(targets) != n:
            raise ValueError("keys and binding vectors differ in length")
        offsets: list[int] = []
        for t, k, p, s in zip(targets, keys, buffer_ptrs, buffer_sizes, strict=True):
            if t not in self._targets:
                raise ValueError("unknown target binding")
            offsets.extend(self._offsets(t, [k], [p], [s]))
        if not n:
            return []
        with self._lock:
            if (
                n <= self._max_batch_ops
                and n * _PREFIX.size <= min(len(self._scratch), self._max_batch_bytes)
                and self._destinations_are_disjoint(targets, buffer_ptrs)
            ):
                snap = self._store.prepare_get_into_ranges_snapshot(
                    list(dict.fromkeys(keys))
                )
                tags = self._read_prefixes(list(keys), snap)
                plans = [
                    self._verified_plan(t, k, tag, snap) if tag is not None else None
                    for t, k, tag in zip(targets, keys, tags, strict=True)
                ]
                ready = [(i, pl) for i, pl in enumerate(plans) if pl is not None]
                result = [-1] * n
                if not ready:
                    return result
                if (
                    sum(1 + pl.range_count for _, pl in ready) <= self._max_batch_ops
                    and sum(_PREFIX.size + pl.useful for _, pl in ready)
                    <= self._max_batch_bytes
                ):
                    valid = self._transfer_batch(
                        snap,
                        [keys[i] for i, _ in ready],
                        [pl for _, pl in ready],
                        [targets[i].address for i, _ in ready],
                        list(range(len(ready))),
                        [offsets[i] for i, _ in ready],
                        [tags[i] for i, _ in ready],
                    )
                    for (i, pl), ok in zip(ready, valid, strict=True):
                        if ok:
                            result[i] = pl.useful
                    return result
                for i, pl in ready:
                    tag = tags[i]
                    assert tag is not None
                    done = self._copy_pages(
                        targets[i],
                        [keys[i]],
                        [offsets[i]],
                        [(tag, pl)],
                        snap,
                    )
                    if done:
                        result[i] = done[0]
                return result
        # Overlapping destinations keep caller order. Large vectors retain the
        # original transfer budgets, even when a single object exceeds them.
        return [
            self.batch_get_into([k], [p], [s], target_manifest=t)[0]
            for k, p, s, t in zip(keys, buffer_ptrs, buffer_sizes, targets, strict=True)
        ]

    def _copy_pages(
        self,
        target: StoreReadTarget,
        keys: list[str],
        offsets: list[int],
        selected: list[tuple[bytes, _Plan]],
        snapshot: object,
    ) -> list[int]:
        """Read a whole page and its layout proof in the same snapshot call."""
        address = target.address
        if (
            selected
            and selected[0][1].coalesced_read is not None
            and all(plan is selected[0][1] for _, plan in selected)
        ):
            done = self._read_coalesced_pages(target, keys, offsets, selected, snapshot)
            if done is not None:
                return done
        result: list[int] = []
        pos = 0
        while pos < len(selected):
            stop = pos
            ops = byte_count = 0
            while stop < len(selected):
                plan = selected[stop][1]
                next_ops = ops + plan.range_count + 1
                next_bytes = byte_count + plan.useful + _PREFIX.size
                if next_ops > self._max_batch_ops or next_bytes > self._max_batch_bytes:
                    break
                ops, byte_count = next_ops, next_bytes
                stop += 1
            if stop == pos:
                raise ValueError("one Gather page exceeds the transfer budget")
            group = selected[pos:stop]
            names = keys[pos:stop]
            valid = self._transfer_batch(
                snapshot,
                names,
                [pl for _, pl in group],
                [address],
                [0] * len(group),
                offsets[pos:stop],
                [tag for tag, _ in group],
            )
            for (_, pl), ok in zip(group, valid, strict=True):
                if not ok:
                    return result
                result.append(pl.useful)
            pos = stop
        return result

    def _transfer_batch(
        self,
        snapshot: object,
        names: list[str],
        plans: list[_Plan],
        addresses: list[int],
        regions: list[int],
        offsets: list[int],
        tags: Sequence[bytes | None],
    ) -> list[bool]:
        """Submit payloads and proofs together, then check the observed fingerprints."""
        n = len(names)
        complete = self._range_executor.get_into_ranges_from_template(
            snapshot,
            [p.template for p in plans] + [self._prefix_template] * n,
            addresses + [self._address],
            regions + [len(addresses)] * n,
            names + names,
            offsets + [i * _PREFIX.size for i in range(n)],
        )
        if len(complete) != 2 * n:
            raise ValueError("invalid range completion count")
        return [
            complete[i]
            and complete[n + i]
            and bytes(self._scratch[i * _PREFIX.size : (i + 1) * _PREFIX.size])
            == tags[i]
            for i in range(n)
        ]

    def _read_coalesced_pages(
        self,
        target: StoreReadTarget,
        keys: list[str],
        offsets: list[int],
        selected: list[tuple[bytes, _Plan]],
        snapshot: object,
    ) -> list[int] | None:
        tag, plan = selected[0]
        coalesced_read = plan.coalesced_read
        assert coalesced_read is not None and target.host_buffer is not None
        pitch = plan.useful
        limit = min(
            len(selected),
            len(self._scratch) // (pitch + _PREFIX.size),
            self._max_batch_ops // (len(coalesced_read.src) + 1),
            self._max_batch_bytes // (pitch + _PREFIX.size),
        )
        if not limit:
            return None
        base = limit * _PREFIX.size
        result: list[int] = []
        for start in range(0, len(selected), limit):
            names = keys[start : min(start + limit, len(selected))]
            n = len(names)
            dst = [[base + j * pitch + v for v in coalesced_read.dst] for j in range(n)]
            got = self._store.get_into_ranges_from_snapshot(
                snapshot,
                [self._address, self._address],
                [names, names],
                [dst, [[j * _PREFIX.size] for j in range(n)]],
                [[coalesced_read.src] * n, [[0]] * n],
                [[coalesced_read.lengths] * n, [[_PREFIX.size]] * n],
            )
            if len(got) != 2 or any(len(v) != n for v in got):
                raise ValueError("invalid payload result shape")
            good = 0
            for j in range(n):
                if (
                    got[0][j] != coalesced_read.lengths
                    or got[1][j] != [_PREFIX.size]
                    or bytes(self._scratch[j * _PREFIX.size : (j + 1) * _PREFIX.size])
                    != tag
                ):
                    break
                good += 1
            coalesced_read.scatter(
                self._scratch,
                base,
                pitch,
                offsets[start : start + good],
                target.host_buffer,
            )
            result.extend([pitch] * good)
            if good != n:
                break
        return result
