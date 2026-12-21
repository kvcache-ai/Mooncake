"""Resource-neutral physical transfer batches."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from enum import Enum
from itertools import chain, repeat


_MAX_U64 = (1 << 64) - 1


def _check_allocations(
    source_base_address: int,
    source_capacity: int,
    target_base_address: int,
    target_capacity: int,
) -> None:
    for name, value in (
        ("source_base_address", source_base_address),
        ("source_capacity", source_capacity),
        ("target_base_address", target_base_address),
        ("target_capacity", target_capacity),
    ):
        if type(value) is not int or value <= 0 or value > _MAX_U64:
            raise ValueError(f"transfer range {name} is invalid")
    if source_capacity > _MAX_U64 - source_base_address:
        raise ValueError("transfer range source allocation overflows")
    if target_capacity > _MAX_U64 - target_base_address:
        raise ValueError("transfer range target allocation overflows")


class TransferDirection(str, Enum):
    READ = "read"
    WRITE = "write"


@dataclass(frozen=True)
class TransferBatchRange:
    """Fragments sharing one contiguous source and target allocation."""

    source_base_address: int
    source_capacity: int
    target_base_address: int
    target_capacity: int
    source_offsets: tuple[int, ...]
    target_offsets: tuple[int, ...]
    sizes: tuple[int, ...]
    _src_runs: tuple[range, ...] = field(
        default=(), init=False, repr=False, compare=False
    )
    _dst_runs: tuple[range, ...] = field(
        default=(), init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        _check_allocations(
            self.source_base_address,
            self.source_capacity,
            self.target_base_address,
            self.target_capacity,
        )

        object.__setattr__(self, "source_offsets", tuple(self.source_offsets))
        object.__setattr__(self, "target_offsets", tuple(self.target_offsets))
        object.__setattr__(self, "sizes", tuple(self.sizes))
        lengths = {
            len(self.source_offsets),
            len(self.target_offsets),
            len(self.sizes),
        }
        if lengths != {len(self.sizes)} or not self.sizes:
            raise ValueError("transfer range fragments must be non-empty and aligned")
        source_capacity = self.source_capacity
        target_capacity = self.target_capacity
        for source_offset, target_offset, size in zip(
            self.source_offsets, self.target_offsets, self.sizes
        ):
            if type(size) is not int or size <= 0 or size > _MAX_U64:
                raise ValueError("transfer range size is invalid")
            if (
                type(source_offset) is not int
                or source_offset < 0
                or source_offset > _MAX_U64
            ):
                raise ValueError("transfer range source offset is invalid")
            if (
                source_offset > source_capacity
                or size > source_capacity - source_offset
            ):
                raise ValueError("transfer range exceeds source allocation bounds")
            if (
                type(target_offset) is not int
                or target_offset < 0
                or target_offset > _MAX_U64
            ):
                raise ValueError("transfer range target offset is invalid")
            if (
                target_offset > target_capacity
                or size > target_capacity - target_offset
            ):
                raise ValueError("transfer range exceeds target allocation bounds")

    @classmethod
    def from_runs(
        cls,
        source_base_address: int,
        source_capacity: int,
        target_base_address: int,
        target_capacity: int,
        runs: Sequence[tuple[range, range, int]],
    ) -> TransferBatchRange:
        _check_allocations(
            source_base_address,
            source_capacity,
            target_base_address,
            target_capacity,
        )
        # Read and freeze each run triple once so a mutating Sequence cannot
        # swap out-of-bounds ranges between validation and materialization.
        frozen_runs: list[tuple[range, range, int]] = []
        for entry in runs:
            try:
                source_run, target_run, size = entry
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    "transfer range fragments must be non-empty and aligned"
                ) from exc
            if type(source_run) is not range or type(target_run) is not range:
                raise ValueError("transfer range runs must use range offsets")
            if not source_run or not target_run or len(source_run) != len(target_run):
                raise ValueError(
                    "transfer range fragments must be non-empty and aligned"
                )
            if type(size) is not int or size <= 0 or size > _MAX_U64:
                raise ValueError("transfer range size is invalid")
            s_first = source_run[0]
            s_last = source_run[-1]
            s_min, s_max = (s_first, s_last) if s_first <= s_last else (s_last, s_first)
            if s_min < 0 or s_max > _MAX_U64:
                raise ValueError("transfer range source offset is invalid")
            if s_max > source_capacity or size > source_capacity - s_max:
                raise ValueError("transfer range exceeds source allocation bounds")
            t_first = target_run[0]
            t_last = target_run[-1]
            t_min, t_max = (t_first, t_last) if t_first <= t_last else (t_last, t_first)
            if t_min < 0 or t_max > _MAX_U64:
                raise ValueError("transfer range target offset is invalid")
            if t_max > target_capacity or size > target_capacity - t_max:
                raise ValueError("transfer range exceeds target allocation bounds")
            frozen_runs.append((source_run, target_run, size))
        if not frozen_runs:
            raise ValueError("transfer range fragments must be non-empty and aligned")

        if len(frozen_runs) == 1:
            source_run, target_run, size = frozen_runs[0]
            source_offsets = tuple(source_run)
            target_offsets = tuple(target_run)
            sizes = (size,) * len(source_run)
            src_runs = (
                range(
                    source_base_address + source_run.start,
                    source_base_address + source_run.stop,
                    source_run.step,
                ),
            )
            dst_runs = (
                range(
                    target_base_address + target_run.start,
                    target_base_address + target_run.stop,
                    target_run.step,
                ),
            )
        else:
            source_offsets = tuple(chain.from_iterable(s for s, _, _ in frozen_runs))
            target_offsets = tuple(chain.from_iterable(t for _, t, _ in frozen_runs))
            sizes = tuple(
                chain.from_iterable(repeat(sz, len(s)) for s, _, sz in frozen_runs)
            )
            src_runs = tuple(
                range(
                    source_base_address + s.start,
                    source_base_address + s.stop,
                    s.step,
                )
                for s, _, _ in frozen_runs
            )
            dst_runs = tuple(
                range(
                    target_base_address + t.start,
                    target_base_address + t.stop,
                    t.step,
                )
                for _, t, _ in frozen_runs
            )

        if cls is not TransferBatchRange:
            return cls(
                source_base_address,
                source_capacity,
                target_base_address,
                target_capacity,
                source_offsets,
                target_offsets,
                sizes,
            )
        obj = object.__new__(cls)
        object.__setattr__(obj, "source_base_address", source_base_address)
        object.__setattr__(obj, "source_capacity", source_capacity)
        object.__setattr__(obj, "target_base_address", target_base_address)
        object.__setattr__(obj, "target_capacity", target_capacity)
        object.__setattr__(obj, "source_offsets", source_offsets)
        object.__setattr__(obj, "target_offsets", target_offsets)
        object.__setattr__(obj, "sizes", sizes)
        object.__setattr__(obj, "_src_runs", src_runs)
        object.__setattr__(obj, "_dst_runs", dst_runs)
        return obj

    @property
    def operation_count(self) -> int:
        return len(self.sizes)


@dataclass(frozen=True)
class TransferBatch:
    endpoint: str
    source_addresses: tuple[int, ...]
    target_addresses: tuple[int, ...]
    sizes: tuple[int, ...]
    ranges: tuple[TransferBatchRange, ...] = ()

    def __post_init__(self) -> None:
        if type(self.endpoint) is not str or not self.endpoint:
            raise ValueError("transfer endpoint must be a non-empty string")
        object.__setattr__(self, "source_addresses", tuple(self.source_addresses))
        object.__setattr__(self, "target_addresses", tuple(self.target_addresses))
        object.__setattr__(self, "sizes", tuple(self.sizes))
        object.__setattr__(self, "ranges", tuple(self.ranges))
        lengths = {
            len(self.source_addresses),
            len(self.target_addresses),
            len(self.sizes),
        }
        if lengths != {len(self.sizes)} or not self.sizes:
            raise ValueError("transfer batch ranges must be non-empty and aligned")
        for name, values in (
            ("source address", self.source_addresses),
            ("target address", self.target_addresses),
            ("size", self.sizes),
        ):
            for value in values:
                if type(value) is not int or value <= 0 or value > _MAX_U64:
                    raise ValueError(f"transfer batch {name} is invalid")
        for source_address, target_address, size in zip(
            self.source_addresses,
            self.target_addresses,
            self.sizes,
        ):
            if size > _MAX_U64 - source_address or size > _MAX_U64 - target_address:
                raise ValueError("transfer batch address range overflows")
        if self.ranges:
            if not all(isinstance(item, TransferBatchRange) for item in self.ranges):
                raise ValueError("transfer batch ranges are invalid")
            range_source_addresses = tuple(
                item.source_base_address + offset
                for item in self.ranges
                for offset in item.source_offsets
            )
            range_target_addresses = tuple(
                item.target_base_address + offset
                for item in self.ranges
                for offset in item.target_offsets
            )
            range_sizes = tuple(size for item in self.ranges for size in item.sizes)
            if (
                range_source_addresses != self.source_addresses
                or range_target_addresses != self.target_addresses
                or range_sizes != self.sizes
            ):
                raise ValueError(
                    "transfer batch ranges do not match flattened addresses"
                )

    @classmethod
    def from_ranges(
        cls,
        *,
        endpoint: str,
        ranges: tuple[TransferBatchRange, ...],
    ) -> TransferBatch:
        ranges = tuple(ranges)
        if not ranges:
            raise ValueError("transfer batch ranges must not be empty")
        if type(endpoint) is not str or not endpoint:
            raise ValueError("transfer endpoint must be a non-empty string")
        if not all(type(item) is TransferBatchRange for item in ranges):
            if not all(isinstance(item, TransferBatchRange) for item in ranges):
                raise ValueError("transfer batch ranges are invalid")
            return cls(
                endpoint=endpoint,
                source_addresses=tuple(
                    item.source_base_address + offset
                    for item in ranges
                    for offset in item.source_offsets
                ),
                target_addresses=tuple(
                    item.target_base_address + offset
                    for item in ranges
                    for offset in item.target_offsets
                ),
                sizes=tuple(size for item in ranges for size in item.sizes),
                ranges=ranges,
            )
        if len(ranges) == 1:
            item = ranges[0]
            if item._src_runs:
                if len(item._src_runs) == 1:
                    source_addresses = tuple(item._src_runs[0])
                    target_addresses = tuple(item._dst_runs[0])
                else:
                    source_addresses = tuple(chain.from_iterable(item._src_runs))
                    target_addresses = tuple(chain.from_iterable(item._dst_runs))
            else:
                source_addresses = tuple(
                    map(item.source_base_address.__add__, item.source_offsets)
                )
                target_addresses = tuple(
                    map(item.target_base_address.__add__, item.target_offsets)
                )
            sizes = item.sizes
        else:
            source_parts: list[Iterable[int]] = []
            target_parts: list[Iterable[int]] = []
            for item in ranges:
                if item._src_runs:
                    source_parts.extend(item._src_runs)
                    target_parts.extend(item._dst_runs)
                else:
                    source_parts.append(
                        map(item.source_base_address.__add__, item.source_offsets)
                    )
                    target_parts.append(
                        map(item.target_base_address.__add__, item.target_offsets)
                    )
            source_addresses = tuple(chain.from_iterable(source_parts))
            target_addresses = tuple(chain.from_iterable(target_parts))
            sizes = tuple(chain.from_iterable(item.sizes for item in ranges))
        if cls is not TransferBatch:
            return cls(
                endpoint=endpoint,
                source_addresses=source_addresses,
                target_addresses=target_addresses,
                sizes=sizes,
                ranges=ranges,
            )
        batch = object.__new__(cls)
        object.__setattr__(batch, "endpoint", endpoint)
        object.__setattr__(batch, "source_addresses", source_addresses)
        object.__setattr__(batch, "target_addresses", target_addresses)
        object.__setattr__(batch, "sizes", sizes)
        object.__setattr__(batch, "ranges", ranges)
        return batch

    @property
    def operation_count(self) -> int:
        return len(self.sizes)

    @property
    def nbytes(self) -> int:
        return sum(self.sizes)


@dataclass(frozen=True)
class TransferBatchReceipt:
    endpoint: str
    direction: TransferDirection
    operation_count: int
    nbytes: int
