"""Lower disjoint source intervals to exact reads and affine destination copies."""

from __future__ import annotations

from dataclasses import dataclass
from importlib.util import find_spec
from itertools import pairwise
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from numpy.typing import NDArray

from .manifest import ByteSlice, ObjectGeometry
from .planner import ByteRange, plan_byte_ranges


@dataclass(frozen=True)
class CoalescedReadPlan:
    src: list[int]
    dst: list[int]
    lengths: list[int]
    copies: list[tuple[tuple[int, ...], int, tuple[int, ...], int, tuple[int, ...]]]
    element_bytes: int

    @classmethod
    def build(
        cls,
        source: ObjectGeometry,
        target: ObjectGeometry,
        header_bytes: int,
        ranges: tuple[ByteRange, ...],
    ) -> CoalescedReadPlan | None:
        if len(ranges) < 64 or len(source.slices) * len(target.slices) > 64:
            return None
        # The ordinary planner returns source-sorted ranges. Even perfect
        # packing cannot reduce the read below this many disjoint intervals.
        runs = 1 + sum(
            a.source_offset + a.nbytes != b.source_offset for a, b in pairwise(ranges)
        )
        if runs * 8 > len(ranges) or find_spec("numpy") is None:
            return None
        # scatter adds a page axis and a byte axis. NumPy 1.x allows 32 axes.
        # Probe only borderline ranks, once per plan, before any payload I/O.
        scatter_rank = len(source.shape) + 2
        if scatter_rank > 32:
            import numpy as np

            try:
                np.empty((1,) * scatter_rank, dtype=np.uint8)
            except ValueError:
                return None

        pieces: list[ByteSlice] = []
        copies: list[
            tuple[tuple[int, ...], int, tuple[int, ...], int, tuple[int, ...]]
        ] = []
        cursor = 0
        for dst in target.slices:
            for src in source.slices:
                first = tuple(map(max, zip(src.origin, dst.origin)))
                shape = tuple(
                    min(a + n, b + m) - f
                    for a, n, b, m, f in zip(
                        src.origin, src.shape, dst.origin, dst.shape, first, strict=True
                    )
                )
                if min(shape) <= 0:
                    continue
                strides = [0] * len(shape)
                span = source.element_bytes
                for axis in sorted(
                    range(len(shape)), key=lambda a: abs(src.strides[a])
                ):
                    strides[axis] = span
                    span *= shape[axis]
                steps = tuple(strides)
                pieces.append(ByteSlice(first, shape, cursor, steps))
                copies.append((shape, cursor, steps, dst.byte_at(first), dst.strides))
                cursor += span
        scratch_geometry = ObjectGeometry(
            target.shape, source.element_bytes, (cursor,), tuple(pieces)
        )
        # Preserve ordinary budget/fallback semantics for unusual stride orders.
        try:
            rows = plan_byte_ranges(source, scratch_geometry, max_ranges=len(ranges))
        except ValueError:
            return None
        if len(rows) * 8 > len(ranges):
            return None
        return cls(
            [header_bytes + row.source_offset for row in rows],
            [row.target_offset for row in rows],
            [row.nbytes for row in rows],
            copies,
            source.element_bytes,
        )

    def scatter(
        self,
        scratch: memoryview,
        base: int,
        page_bytes: int,
        offsets: list[int],
        destination: memoryview,
    ) -> None:
        """Copy only verified pages; slot order may be descending or irregular."""
        import numpy as np

        i = 0
        while i < len(offsets):
            step = offsets[i + 1] - offsets[i] if i + 1 < len(offsets) else 0
            end = min(i + 2, len(offsets))
            while end < len(offsets) and offsets[end] - offsets[end - 1] == step:
                end += 1
            for shape, src, ss, dst, ds in self.copies:
                dims = (end - i, *shape, self.element_bytes)
                a: NDArray[np.uint8] = np.ndarray(
                    dims,
                    dtype=np.uint8,
                    buffer=scratch,
                    offset=base + i * page_bytes + src,
                    strides=(page_bytes, *ss, 1),
                )
                b: NDArray[np.uint8] = np.ndarray(
                    dims,
                    dtype=np.uint8,
                    buffer=destination,
                    offset=offsets[i] + dst,
                    strides=(step, *ds, 1),
                )
                np.copyto(b, a)
            i = end
