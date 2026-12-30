"""Bind byte ranges to caller-owned registered buffers for one read."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import replace

from .contracts import (
    TransferRangeBatch,
    TransferBatchRange,
    TransferBatchReceipt,
    TransferDirection,
)
from .executor import MooncakeTransferEngineExecutor


def bind_read_ranges(
    members: Mapping[str, tuple[int, int]],
    target_address: int,
    target_capacity: int,
    items: Iterable[tuple[str, int, int, int]],
) -> tuple[TransferBatchRange, ...]:
    """Bind (member, source offset, length, target offset) to current buffers.

    Each member maps to (base address, byte capacity). The returned ranges
    borrow those allocations and must not be reused after either side moves.
    """
    columns: dict[str, tuple[list[int], list[int], list[int]]] = {}
    for name, src, size, dst in items:
        if type(src) is not int or type(size) is not int or type(dst) is not int:
            raise ValueError("read offsets and lengths must be integers")
        if size == 0:
            continue
        if size < 0 or src < 0 or dst < 0:
            raise ValueError("negative read offset or length")
        if name not in columns:
            if name not in members:
                raise ValueError(f"unknown source member: {name}")
            columns[name] = ([], [], [])
        sources, targets, sizes = columns[name]
        # Merge only when both byte streams are contiguous. With positive
        # lengths the merged bounds cover every original interval exactly.
        if sizes and sources[-1] + sizes[-1] == src and targets[-1] + sizes[-1] == dst:
            sizes[-1] += size
        else:
            sources.append(src)
            targets.append(dst)
            sizes.append(size)
    return tuple(
        TransferBatchRange.bind(
            *members[name],
            target_address,
            target_capacity,
            sources,
            targets,
            sizes,
        )
        for name, (sources, targets, sizes) in columns.items()
    )


def _batches(
    endpoint: str, ranges: Sequence[TransferBatchRange], limit: int
) -> Iterator[TransferRangeBatch]:
    pending: list[TransferBatchRange] = []
    room = limit
    for bound in ranges:
        count = len(bound.sizes)
        start = 0
        while start < count:
            stop = min(start + room, count)
            if start == 0 and stop == count:
                pending.append(bound)
            else:
                pending.append(
                    replace(
                        bound,
                        source_offsets=bound.source_offsets[start:stop],
                        target_offsets=bound.target_offsets[start:stop],
                        sizes=bound.sizes[start:stop],
                    )
                )
            room -= stop - start
            start = stop
            if not room:
                yield TransferRangeBatch(endpoint, tuple(pending))
                pending = []
                room = limit
    if pending:
        yield TransferRangeBatch(endpoint, tuple(pending))


def execute_read_ranges(
    executor: MooncakeTransferEngineExecutor,
    jobs: Iterable[tuple[str, Sequence[TransferBatchRange]]],
    *,
    max_batch_operations: int = 1024,
    max_inflight_batches: int = 1,
) -> tuple[TransferBatchReceipt, ...]:
    """Submit bound reads by endpoint using the executor's completion fences.

    Callers own registration, disjoint destination selection and buffer
    lifetime through terminal completion, including pending transfer drain.
    """
    if type(max_batch_operations) is not int or max_batch_operations <= 0:
        raise ValueError("max_batch_operations must be a positive integer")
    if type(max_inflight_batches) is not int or max_inflight_batches <= 0:
        raise ValueError("max_inflight_batches must be a positive integer")
    grouped: dict[str, list[TransferBatchRange]] = {}
    for endpoint, ranges in jobs:
        grouped.setdefault(endpoint, []).extend(ranges)
    batches = tuple(
        batch
        for endpoint, ranges in grouped.items()
        for batch in _batches(endpoint, ranges, max_batch_operations)
    )
    if not batches:
        return ()
    with executor.submission() as submission:
        return submission.execute_batches(
            batches,
            TransferDirection.READ,
            max_inflight_batches=min(len(batches), max_inflight_batches),
        )
