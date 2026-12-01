"""Basic Gather objects: opaque keys, affine source geometry and registered range reads."""

from __future__ import annotations

import ctypes
import hashlib
import struct
from collections import OrderedDict
from collections.abc import Sequence
from dataclasses import dataclass
from functools import cached_property
from itertools import pairwise
from threading import Lock
from typing import NamedTuple, Protocol

from .manifest import ObjectGeometry, disjoint, integer
from .planner import plan_byte_ranges
from .serde import decode_geometry, encode_geometry

GATHER_HEADER_BYTES = 4096  # Scratch recommendation, independent of the on-wire header.
_PREFIX = struct.Struct("!4sI32s")
_MAGIC = b"MCOB"
_MAX_BODY = 1 << 20


def _payload_start(length: int) -> int:
    return (_PREFIX.size + length + 7) // 8 * 8


def encode_gather_object_header(layout: ObjectGeometry) -> bytes:
    """Flatten the rank contributions into one ordinary object with anonymous tensor planes."""
    body = encode_geometry(layout, flatten=True)
    if len(body) > _MAX_BODY:
        raise ValueError("Gather manifest exceeds header limit")
    prefix = _PREFIX.pack(_MAGIC, len(body), hashlib.sha256(body).digest())
    return (prefix + body).ljust(_payload_start(len(body)), b"\0")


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


class GatherPageReader:
    """Synchronously restore opaque physical keys. Keep the scratch and targets registered.

    Each call confirms the source prefix. Parsed manifests are cached by fingerprint;
    plans also bind to the particular immutable target registration. Return local useful bytes per page and -1 for an incomplete suffix.
    """

    @staticmethod
    def scratch_bytes(batch_pages: int) -> int:
        return max(
            GATHER_HEADER_BYTES,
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
    ):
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

    def _manifest(
        self, key: str, prefix: bytes, snapshot: object
    ) -> ObjectGeometry | None:
        cached = self._cache.get(prefix)
        if cached is not None:
            self._cache.move_to_end(prefix)
            return cached
        magic, n, fingerprint = _PREFIX.unpack(prefix)
        if magic != _MAGIC or not 0 < n <= _MAX_BODY:
            raise ValueError("invalid Gather object prefix")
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
        ordered = sorted(offsets)
        if any(a + extent > b for a, b in pairwise(ordered)):
            if len(offsets) * len(spans) > 10_000_000:
                raise ValueError("Gather alias validation budget exceeded")
            disjoint([(lo + off, hi + off) for off in offsets for lo, hi in spans])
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
                selected = self._resolve_plans(entry, batch, snapshot)
                completed = self._copy_pages(
                    entry.address,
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

    def _resolve_plans(
        self,
        entry: StoreReadTarget,
        batch: list[str],
        snapshot: object,
    ) -> list[tuple[bytes, _Plan]]:
        """Read all prefixes first; body fetches may reuse the same scratch."""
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
        selected: list[tuple[bytes, _Plan]] = []
        for i, key in enumerate(batch):
            if received[0][i] != sizes[i]:
                break
            prefix = prefixes[i * _PREFIX.size : (i + 1) * _PREFIX.size]
            cache_key = (prefix, entry)
            plan = self._plans.get(cache_key)
            if plan is None:
                manifest = self._manifest(key, prefix, snapshot)
                if manifest is None:
                    break
                plan = self._plan(
                    entry, manifest, _payload_start(_PREFIX.unpack(prefix)[1])
                )
                if len(plan.src) <= 100_000:
                    self._plans[cache_key] = plan
                    self._cached_ranges += len(plan.src)
                    while self._cached_ranges > 100_000 or len(self._plans) > 64:
                        _, removed = self._plans.popitem(last=False)
                        self._cached_ranges -= len(removed.src)
            else:
                self._plans.move_to_end(cache_key)
            selected.append((prefix, plan))
        return selected

    def _copy_pages(
        self,
        address: int,
        keys: list[str],
        offsets: list[int],
        selected: list[tuple[bytes, _Plan]],
        snapshot: object,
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
                raise ValueError("one Gather page exceeds the transfer budget")
            group = selected[pos:stop]
            names = keys[pos:stop]
            lengths = [plan.lengths for _, plan in group]
            got = self._store.get_into_ranges_from_snapshot(
                snapshot,
                [address, self._address],
                [names, names],
                [
                    [
                        [offsets[pos + j] + v for v in plan.dst]
                        for j, (_, plan) in enumerate(group)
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
                    or bytes(self._scratch[j * _PREFIX.size : (j + 1) * _PREFIX.size])
                    != tag
                ):
                    return result
                result.append(pl.useful)
            pos = stop
        return result
