"""Target-independent tiled COO layout and placement-aware read planning.

The sparse payload stays a pair of flat coordinate/value arrays.  This module
owns their physical tile order and lowers source/target placement overlap into
the two reads needed by a consumer: a small tile-offset read followed by exact
coordinate/value payload ranges.  Framework integrations only provide record
and target boxes and execute the returned plan.
"""

from __future__ import annotations

from dataclasses import dataclass
from array import array
from collections.abc import Iterator, Sequence as SequenceABC
import struct
from typing import Callable, Iterable, Mapping, Sequence, TypeVar, cast, overload

from ..geometry import box_intersection
from .types import PlacementFragment


_STRUCT_Q = struct.Struct("=q")
_UNPACK_Q: Callable[[bytes, int], tuple[int]] = cast(
    Callable[[bytes, int], tuple[int]], _STRUCT_Q.unpack_from
)
_STRUCT_2Q = struct.Struct("=2q")
_ITER_2Q: Callable[[bytes], Iterator[tuple[int, int]]] = cast(
    Callable[[bytes], Iterator[tuple[int, int]]], _STRUCT_2Q.iter_unpack
)
_STRUCT_3Q = struct.Struct("=3q")
_STRUCT_8Q = struct.Struct("=8q")
_UNPACK_8Q: Callable[[bytes, int], tuple[int, int, int, int, int, int, int, int]] = (
    cast(
        Callable[[bytes, int], tuple[int, int, int, int, int, int, int, int]],
        _STRUCT_8Q.unpack_from,
    )
)
_STRUCT_BY_WIDTH: dict[int, struct.Struct] = {
    1: _STRUCT_Q,
    2: _STRUCT_2Q,
    3: _STRUCT_3Q,
    8: _STRUCT_8Q,
}


DEFAULT_TILE_SHAPE = (128, 64)

# A tiny index read can cost more than transferring a nearby directory gap.
# This bounds extra metadata to 64 int32 entries per merged gap (256 bytes).
# Coordinate/value payload ranges remain exact and are never merged over gaps.
_INDEX_READ_GAP_ENTRIES = 64


def _pair(value: object, label: str, *, minimum: int) -> tuple[int, int]:
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes, bytearray)):
        raise ValueError(f"{label} must contain two integers")
    items = tuple(cast(Sequence[object], value))
    if len(items) != 2 or any(
        type(item) is not int or item < minimum for item in items
    ):
        raise ValueError(f"{label} must contain two integers >= {minimum}")
    return cast(tuple[int, int], items)


@dataclass(frozen=True)
class TiledCOORecord:
    """One writer-local tensor box and its slice of the global tile directory."""

    record_index: int
    tensor_id: str
    global_offset: tuple[int, int]
    local_shape: tuple[int, int]
    tile_origin: tuple[int, int]
    tile_grid: tuple[int, int]
    tile_base: int

    def __post_init__(self) -> None:
        if type(self.record_index) is not int or self.record_index < 0:
            raise ValueError("record_index must be a non-negative integer")
        if type(self.tensor_id) is not str or not self.tensor_id:
            raise ValueError("record tensor_id must not be empty")
        if type(self.tile_base) is not int or self.tile_base < 0:
            raise ValueError("tile_base must be a non-negative integer")
        object.__setattr__(
            self,
            "global_offset",
            _pair(self.global_offset, "record global_offset", minimum=0),
        )
        object.__setattr__(
            self,
            "local_shape",
            _pair(self.local_shape, "record local_shape", minimum=1),
        )
        object.__setattr__(
            self,
            "tile_origin",
            _pair(self.tile_origin, "record tile_origin", minimum=0),
        )
        object.__setattr__(
            self, "tile_grid", _pair(self.tile_grid, "record tile_grid", minimum=1)
        )

    @property
    def tile_count(self) -> int:
        return self.tile_grid[0] * self.tile_grid[1]


@dataclass(frozen=True)
class TiledCOOLayout:
    """Canonical row-major 2-D tile directory shared by writer and readers."""

    tile_shape: tuple[int, int]
    records: tuple[TiledCOORecord, ...]
    total_tiles: int

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "tile_shape", _pair(self.tile_shape, "tile_shape", minimum=1)
        )
        records = tuple(self.records)
        if not records or any(
            not isinstance(record, TiledCOORecord) for record in records
        ):
            raise ValueError("tiled COO layout must contain TiledCOORecord values")
        tile_base = 0
        for index, record in enumerate(records):
            if record.record_index != index or record.tile_base != tile_base:
                raise ValueError(
                    "tiled COO records are not in canonical directory order"
                )
            origin = tuple(
                offset // size
                for offset, size in zip(record.global_offset, self.tile_shape)
            )
            grid = tuple(
                (offset + length + size - 1) // size - start
                for offset, length, size, start in zip(
                    record.global_offset, record.local_shape, self.tile_shape, origin
                )
            )
            if record.tile_origin != origin or record.tile_grid != grid:
                raise ValueError("record tile geometry differs from its tensor box")
            tile_base += record.tile_count
        if type(self.total_tiles) is not int or self.total_tiles != tile_base:
            raise ValueError("tiled COO total_tiles differs from its record directory")
        object.__setattr__(self, "records", records)

    @classmethod
    def build(
        cls,
        names: Sequence[str],
        shapes: Sequence[Sequence[int]],
        offsets: Sequence[Sequence[int]],
        *,
        tile_shape: tuple[int, int] = DEFAULT_TILE_SHAPE,
    ) -> "TiledCOOLayout":
        tile_rows, tile_columns = _pair(tile_shape, "tile_shape", minimum=1)
        if not (len(names) == len(shapes) == len(offsets)) or not names:
            raise ValueError("tiled COO record columns differ in length or are empty")
        records: list[TiledCOORecord] = []
        tile_base = 0
        for record_index, (name, raw_shape, raw_offset) in enumerate(
            zip(names, shapes, offsets)
        ):
            if type(name) is not str or not name:
                raise ValueError("record tensor_id must not be empty")
            shape = _pair(raw_shape, "record local_shape", minimum=1)
            offset = _pair(raw_offset, "record global_offset", minimum=0)
            origin = (offset[0] // tile_rows, offset[1] // tile_columns)
            end = (
                (offset[0] + shape[0] + tile_rows - 1) // tile_rows,
                (offset[1] + shape[1] + tile_columns - 1) // tile_columns,
            )
            grid = (end[0] - origin[0], end[1] - origin[1])
            record = TiledCOORecord(
                record_index=record_index,
                tensor_id=name,
                global_offset=offset,
                local_shape=shape,
                tile_origin=origin,
                tile_grid=grid,
                tile_base=tile_base,
            )
            records.append(record)
            tile_base += record.tile_count
        return cls((tile_rows, tile_columns), tuple(records), tile_base)

    @classmethod
    def from_dict(cls, value: Mapping[str, object]) -> "TiledCOOLayout":
        names = value.get("names")
        shapes = value.get("shapes")
        offsets = value.get("offsets")
        tile_shape = value.get("tile_shape")
        if not isinstance(names, Sequence) or isinstance(
            names, (str, bytes, bytearray)
        ):
            raise ValueError("tiled COO names must be a sequence")
        if not isinstance(shapes, Sequence) or isinstance(
            shapes, (str, bytes, bytearray)
        ):
            raise ValueError("tiled COO shapes must be a sequence")
        if not isinstance(offsets, Sequence) or isinstance(
            offsets, (str, bytes, bytearray)
        ):
            raise ValueError("tiled COO offsets must be a sequence")
        names = cast(Sequence[object], names)
        shapes = cast(Sequence[object], shapes)
        offsets = cast(Sequence[object], offsets)
        if any(type(name) is not str or not name for name in names):
            raise ValueError("record tensor_id must not be empty")
        if len(shapes) != len(names) * 2 or any(
            type(item) is not int for item in shapes
        ):
            raise ValueError("tiled COO shapes must be a flat rank-two integer table")
        if len(offsets) != len(names) * 2 or any(
            type(item) is not int for item in offsets
        ):
            raise ValueError("tiled COO offsets must be a flat rank-two integer table")
        shape_pairs = tuple(
            _pair(shapes[index : index + 2], "record local_shape", minimum=1)
            for index in range(0, len(shapes), 2)
        )
        offset_pairs = tuple(
            _pair(offsets[index : index + 2], "record global_offset", minimum=0)
            for index in range(0, len(offsets), 2)
        )
        return cls.build(
            cast(tuple[str, ...], tuple(names)),
            shape_pairs,
            offset_pairs,
            tile_shape=_pair(tile_shape, "tile_shape", minimum=1),
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "tile_shape": list(self.tile_shape),
            "names": [record.tensor_id for record in self.records],
            "shapes": [
                value for record in self.records for value in record.local_shape
            ],
            "offsets": [
                value for record in self.records for value in record.global_offset
            ],
        }


@dataclass(frozen=True)
class TiledCOOIndexRange:
    """A contiguous tile-offset slice copied into a compact local index buffer."""

    source_index: int
    count: int
    destination_index: int


@dataclass(frozen=True)
class TiledCOOTileRun:
    """A contiguous tile interval intersecting a source-record/target overlap."""

    record: TiledCOORecord
    target: PlacementFragment
    first_tile: int
    last_tile: int
    first_offset_position: int
    last_offset_position: int


@dataclass(frozen=True)
class TiledCOOPayloadRange:
    """One exact entry interval copied into a compact coord/value staging buffer."""

    source_entry: int
    count: int
    destination_entry: int


@dataclass(frozen=True)
class TiledCOODenseFragment:
    """One dense source-row range and its target-local copy geometry."""

    source_byte_offset: int
    source_byte_count: int
    row_count: int
    source_row_elements: int
    target_fragment_id: str
    target_row_offset: int
    target_column_offset: int
    source_column_offset: int
    column_count: int


@dataclass(frozen=True)
class _TiledCOODenseGeometry:
    source_row_offset: int
    row_count: int
    source_row_elements: int
    target_fragment_id: str
    target_row_offset: int
    target_column_offset: int
    source_column_offset: int
    column_count: int


@dataclass(frozen=True)
class BoundTiledCOOReadPlan:
    """Fresh integer columns in read_plan.tile_runs order, including empty runs.

    Geometry remains in the static read plan. Binding a new directory does not
    allocate a record/target wrapper for every active run or retain old values.
    """

    read_plan: TiledCOOReadPlan | CompactTiledCOOReadPlan
    counts: tuple[int, ...]
    compact_entries: tuple[int, ...]
    payload_ranges: tuple[TiledCOOPayloadRange, ...]
    entry_count: int


@dataclass(frozen=True)
class TiledCOOReadPlan:
    """Static placement plan and bounded-gap directory reads.

    offset_indices names the exact logical endpoints consumed by bind_offsets.
    offset_ranges packs physical reads, possibly including small metadata gaps;
    offset_gather_indices projects that packed buffer back to those endpoints.
    """

    tile_runs: tuple[TiledCOOTileRun, ...]
    offset_indices: tuple[int, ...]
    offset_ranges: tuple[TiledCOOIndexRange, ...]
    offset_gather_indices: tuple[int, ...]
    offset_buffer_elements: int
    record_numels: tuple[int, ...]
    _dense_geometry: tuple[tuple[_TiledCOODenseGeometry, ...], ...]
    _offset_positions: tuple[tuple[int, int], ...]

    @property
    def empty(self) -> bool:
        return not self.tile_runs

    def compact(self) -> CompactTiledCOOReadPlan:
        """Retain only immutable execution geometry after building framework columns.

        The result deliberately omits tile_runs and source/target objects. Build
        any framework-specific columns from those runs before discarding this
        plan. Binding still validates fresh inputs and retains no GPU addresses.
        """
        target_ids = tuple(
            sorted(
                {g.target_fragment_id for rows in self._dense_geometry for g in rows}
            )
        )
        target_indices = {value: index for index, value in enumerate(target_ids)}
        dense_values: list[int] = []
        starts = [0]
        for rows in self._dense_geometry:
            for g in rows:
                dense_values.extend(
                    (
                        g.source_row_offset,
                        g.row_count,
                        g.source_row_elements,
                        target_indices[g.target_fragment_id],
                        g.target_row_offset,
                        g.target_column_offset,
                        g.source_column_offset,
                        g.column_count,
                    )
                )
            starts.append(len(dense_values) // 8)
        return CompactTiledCOOReadPlan(
            self.empty,
            _PackedRows.build(self.offset_indices),
            _PackedRows[TiledCOOIndexRange].build(
                (
                    v
                    for r in self.offset_ranges
                    for v in (r.source_index, r.count, r.destination_index)
                ),
                3,
                TiledCOOIndexRange,
            ),
            _PackedRows.build(self.offset_gather_indices),
            self.offset_buffer_elements,
            _PackedRows.build(self.record_numels),
            _CompactDenseGeometry(
                _PackedRows.build(starts),
                _PackedRows.build(dense_values, 8),
                target_ids,
            ),
            _PackedRows.build((v for row in self._offset_positions for v in row), 2),
        )

    def bind_dense(
        self, records: Sequence[int] | None, itemsize: int
    ) -> tuple[TiledCOODenseFragment, ...]:
        """Bind packed dense records to cached source/target intersections.

        ``None`` selects all records in layout order. An explicit sequence uses
        the publisher's packing order, including records not owned by this
        target, so byte offsets remain valid without target-specific packing.
        """
        if type(itemsize) is not int or itemsize <= 0:
            raise ValueError("dense itemsize must be a positive integer")
        selected = range(len(self.record_numels)) if records is None else records
        fragments: list[TiledCOODenseFragment] = []
        base = 0
        for record_index in selected:
            if type(record_index) is not int or not 0 <= record_index < len(
                self.record_numels
            ):
                raise ValueError("dense record index is outside the source directory")
            for geometry in self._dense_geometry[record_index]:
                fragments.append(
                    TiledCOODenseFragment(
                        source_byte_offset=(base + geometry.source_row_offset)
                        * itemsize,
                        source_byte_count=geometry.row_count
                        * geometry.source_row_elements
                        * itemsize,
                        row_count=geometry.row_count,
                        source_row_elements=geometry.source_row_elements,
                        target_fragment_id=geometry.target_fragment_id,
                        target_row_offset=geometry.target_row_offset,
                        target_column_offset=geometry.target_column_offset,
                        source_column_offset=geometry.source_column_offset,
                        column_count=geometry.column_count,
                    )
                )
            base += self.record_numels[record_index]
        fragments.sort(
            key=lambda fragment: (
                fragment.target_fragment_id,
                fragment.source_byte_offset,
            )
        )
        merged: list[TiledCOODenseFragment] = []
        for fragment in fragments:
            if merged and _dense_fragments_are_adjacent(merged[-1], fragment):
                previous = merged[-1]
                merged[-1] = TiledCOODenseFragment(
                    source_byte_offset=previous.source_byte_offset,
                    source_byte_count=previous.source_byte_count
                    + fragment.source_byte_count,
                    row_count=previous.row_count + fragment.row_count,
                    source_row_elements=previous.source_row_elements,
                    target_fragment_id=previous.target_fragment_id,
                    target_row_offset=previous.target_row_offset,
                    target_column_offset=previous.target_column_offset,
                    source_column_offset=previous.source_column_offset,
                    column_count=previous.column_count,
                )
            else:
                merged.append(fragment)
        return tuple(merged)

    def bind_offsets(self, values: Sequence[int]) -> BoundTiledCOOReadPlan:
        if len(values) != len(self.offset_indices):
            raise ValueError(
                "tile offset value count differs from the planned compact index buffer"
            )
        normalized: list[int] = []
        append_norm = normalized.append
        previous = 0
        non_monotonic = False
        for value in values:
            if type(value) is not int or value < 0:
                raise ValueError("tile offsets must be non-negative integers")
            if value < previous:
                non_monotonic = True
            previous = value
            append_norm(value)
        if non_monotonic:
            raise ValueError("tile offsets are not monotonic")

        positions: tuple[tuple[int, int], ...] | _PackedRows[tuple[int, ...]] = (
            self._offset_positions
        )
        if isinstance(positions, _PackedRows):
            raw_positions = positions.values
            if isinstance(raw_positions, bytes):
                position_iter: Iterable[tuple[int, int]] = _ITER_2Q(raw_positions)
            else:
                position_iter = (
                    (raw_positions[i], raw_positions[i + 1])
                    for i in range(0, len(raw_positions), 2)
                )
        else:
            position_iter = positions

        counts: list[int] = []
        compact_entries: list[int] = []
        payload_ranges: list[TiledCOOPayloadRange] = []
        counts_append = counts.append
        compact_append = compact_entries.append
        payload_append = payload_ranges.append
        compact_entry = 0
        pending_source = pending_count = pending_destination = 0
        for first_position, last_position in position_iter:
            first = normalized[first_position]
            count = normalized[last_position] - first
            counts_append(count)
            compact_append(compact_entry if count else 0)
            if count == 0:
                continue
            # Compact destinations are consecutive by construction. Defer the
            # immutable span object until its complete coalesced interval ends.
            if pending_count and pending_source + pending_count == first:
                pending_count += count
            else:
                if pending_count:
                    payload_append(
                        TiledCOOPayloadRange(
                            pending_source, pending_count, pending_destination
                        )
                    )
                pending_source, pending_count, pending_destination = (
                    first,
                    count,
                    compact_entry,
                )
            compact_entry += count
        if pending_count:
            payload_append(
                TiledCOOPayloadRange(pending_source, pending_count, pending_destination)
            )
        return BoundTiledCOOReadPlan(
            self,
            tuple(counts),
            tuple(compact_entries),
            tuple(payload_ranges),
            compact_entry,
        )


_Row = TypeVar("_Row")


@dataclass(frozen=True)
class _PackedRows(SequenceABC[_Row]):
    """Read-only signed integer rows, with lossless arbitrary-int fallback."""

    values: bytes | tuple[int, ...]
    width: int = 1
    factory: Callable[..., _Row] | None = None

    @overload
    @staticmethod
    def build(values: Iterable[int]) -> _PackedRows[int]: ...

    @overload
    @staticmethod
    def build(values: Iterable[int], width: int) -> _PackedRows[tuple[int, ...]]: ...

    @overload
    @staticmethod
    def build(
        values: Iterable[int], width: int, factory: Callable[..., _Row]
    ) -> _PackedRows[_Row]: ...

    @staticmethod
    def build(
        values: Iterable[int],
        width: int = 1,
        factory: Callable[..., _Row] | None = None,
    ) -> _PackedRows[_Row] | _PackedRows[int] | _PackedRows[tuple[int, ...]]:
        values = tuple(values)
        try:
            storage = array("q", values).tobytes()
        except OverflowError:
            storage = values
        return _PackedRows(storage, width, factory)

    def __len__(self) -> int:
        count = (
            len(self.values) // 8
            if isinstance(self.values, bytes)
            else len(self.values)
        )
        return count // self.width

    def __iter__(self) -> Iterator[_Row]:
        raw = self.values
        width = self.width
        factory = self.factory
        if isinstance(raw, bytes):
            if width == 1:
                view = cast(Iterable[int], memoryview(raw).cast("q"))
                if factory is None:
                    return cast(Iterator[_Row], iter(view))
                return (factory(val) for val in view)
            st = _STRUCT_BY_WIDTH.get(width) or struct.Struct(f"={width}q")
            unpacked = cast(Iterable[tuple[int, ...]], st.iter_unpack(raw))
            if factory is None:
                return cast(Iterator[_Row], iter(unpacked))
            return (factory(*row) for row in unpacked)
        if width == 1:
            if factory is None:
                return cast(Iterator[_Row], iter(raw))
            return (factory(val) for val in raw)
        if factory is None:
            return cast(
                Iterator[_Row],
                (raw[i : i + width] for i in range(0, len(raw), width)),
            )
        return (factory(*raw[i : i + width]) for i in range(0, len(raw), width))

    @overload
    def __getitem__(self, index: int) -> _Row: ...

    @overload
    def __getitem__(self, index: slice) -> tuple[_Row, ...]: ...

    def __getitem__(self, index: int | slice) -> _Row | tuple[_Row, ...]:
        raw = self.values
        width = self.width
        factory = self.factory
        if isinstance(raw, bytes):
            length = (len(raw) // 8) // width
            if isinstance(index, slice):
                return tuple(self[i] for i in range(*index.indices(length)))
            if index < 0:
                index += length
            if not 0 <= index < length:
                raise IndexError(index)
            if width == 1:
                val = _UNPACK_Q(raw, index * 8)[0]
                return cast(_Row, factory(val) if factory is not None else val)
            st = _STRUCT_BY_WIDTH.get(width) or struct.Struct(f"={width}q")
            row = cast(tuple[int, ...], st.unpack_from(raw, index * width * 8))
            return cast(_Row, factory(*row) if factory is not None else row)
        length = len(raw) // width
        if isinstance(index, slice):
            return tuple(self[i] for i in range(*index.indices(length)))
        if index < 0:
            index += length
        if not 0 <= index < length:
            raise IndexError(index)
        if width == 1:
            val = raw[index]
            return cast(_Row, factory(val) if factory is not None else val)
        start = index * width
        row = raw[start : start + width]
        return cast(_Row, factory(*row) if factory is not None else row)


@dataclass(frozen=True)
class _CompactDenseGeometry:
    starts: _PackedRows[int]
    rows: _PackedRows[tuple[int, ...]]
    target_ids: tuple[str, ...]

    def __len__(self) -> int:
        return len(self.starts) - 1

    def __getitem__(self, index: int) -> Iterable[_TiledCOODenseGeometry]:
        if index < 0:
            index += len(self)
        if not 0 <= index < len(self):
            raise IndexError(index)
        return (
            _TiledCOODenseGeometry(
                row[0],
                row[1],
                row[2],
                self.target_ids[row[3]],
                row[4],
                row[5],
                row[6],
                row[7],
            )
            for row in (
                self.rows[i] for i in range(self.starts[index], self.starts[index + 1])
            )
        )


@dataclass(frozen=True)
class CompactTiledCOOReadPlan:
    """Immutable execution-only geometry returned by TiledCOOReadPlan.compact.

    Signed 64-bit tables use packed bytes. Tables containing larger Python
    integers use tuples instead, preserving the original planner's precision.
    """

    empty: bool
    offset_indices: _PackedRows[int]
    offset_ranges: _PackedRows[TiledCOOIndexRange]
    offset_gather_indices: _PackedRows[int]
    offset_buffer_elements: int
    record_numels: _PackedRows[int]
    _dense_geometry: _CompactDenseGeometry
    _offset_positions: _PackedRows[tuple[int, ...]]

    def compact(self) -> CompactTiledCOOReadPlan:
        return self

    def bind_dense(
        self, records: Sequence[int] | None, itemsize: int
    ) -> tuple[TiledCOODenseFragment, ...]:
        if type(itemsize) is not int or itemsize <= 0:
            raise ValueError("dense itemsize must be a positive integer")
        dense_geom = self._dense_geometry
        raw_rows = dense_geom.rows.values
        target_ids = dense_geom.target_ids
        if not isinstance(raw_rows, bytes) or (
            len(target_ids) > 1
            and any(a >= b for a, b in zip(target_ids, target_ids[1:]))
        ):
            return TiledCOOReadPlan.bind_dense(
                cast(TiledCOOReadPlan, self), records, itemsize
            )
        raw_numels = self.record_numels.values
        numels: Sequence[int] = (
            cast(Sequence[int], memoryview(raw_numels).cast("q"))
            if isinstance(raw_numels, bytes)
            else raw_numels
        )
        num_records = len(numels)
        raw_starts = dense_geom.starts.values
        starts: Sequence[int] = (
            cast(Sequence[int], memoryview(raw_starts).cast("q"))
            if isinstance(raw_starts, bytes)
            else raw_starts
        )
        check_index = records is not None
        record_iter: Iterable[int] = range(num_records) if records is None else records

        raw_fragments: list[tuple[int, int, int, int, int, int, int, int, int]] = []
        append_frag = raw_fragments.append
        unpack_8q = _UNPACK_8Q
        base = 0
        seq = 0
        for record_index in record_iter:
            if check_index and (
                type(record_index) is not int or not 0 <= record_index < num_records
            ):
                raise ValueError("dense record index is outside the source directory")
            s0 = starts[record_index]
            s1 = starts[record_index + 1]
            for row_index in range(s0, s1):
                sro, rc, sre, tidx, tro, tco, sco, cc = unpack_8q(
                    raw_rows, row_index * 64
                )
                append_frag(
                    (tidx, (base + sro) * itemsize, seq, rc, sre, tro, tco, sco, cc)
                )
                seq += 1
            base += numels[record_index]

        if not raw_fragments:
            return ()
        raw_fragments.sort()
        merged: list[TiledCOODenseFragment] = []
        merged_append = merged.append
        it = iter(raw_fragments)
        p_tidx, p_sbo, _, p_rc, p_sre, p_tro, p_tco, p_sco, p_cc = next(it)
        p_sbc = p_rc * p_sre * itemsize
        for tidx, sbo, _, rc, sre, tro, tco, sco, cc in it:
            sbc = rc * sre * itemsize
            if (
                p_tidx == tidx
                and p_sbo + p_sbc == sbo
                and p_tro + p_rc == tro
                and p_sre == sre
                and p_tco == tco
                and p_sco == sco
                and p_cc == cc
            ):
                p_sbc += sbc
                p_rc += rc
            else:
                merged_append(
                    TiledCOODenseFragment(
                        p_sbo,
                        p_sbc,
                        p_rc,
                        p_sre,
                        target_ids[p_tidx],
                        p_tro,
                        p_tco,
                        p_sco,
                        p_cc,
                    )
                )
                p_tidx, p_sbo, p_sbc, p_rc, p_sre, p_tro, p_tco, p_sco, p_cc = (
                    tidx,
                    sbo,
                    sbc,
                    rc,
                    sre,
                    tro,
                    tco,
                    sco,
                    cc,
                )
        merged_append(
            TiledCOODenseFragment(
                p_sbo,
                p_sbc,
                p_rc,
                p_sre,
                target_ids[p_tidx],
                p_tro,
                p_tco,
                p_sco,
                p_cc,
            )
        )
        return tuple(merged)

    bind_offsets = TiledCOOReadPlan.bind_offsets


def _dense_fragments_are_adjacent(
    previous: TiledCOODenseFragment,
    current: TiledCOODenseFragment,
) -> bool:
    return (
        previous.target_fragment_id == current.target_fragment_id
        and previous.source_row_elements == current.source_row_elements
        and previous.target_column_offset == current.target_column_offset
        and previous.source_column_offset == current.source_column_offset
        and previous.column_count == current.column_count
        and previous.source_byte_offset + previous.source_byte_count
        == current.source_byte_offset
        and previous.target_row_offset + previous.row_count == current.target_row_offset
    )


def _coalesced_index_ranges(indices: tuple[int, ...]) -> tuple[TiledCOOIndexRange, ...]:
    if not indices:
        return ()
    ranges: list[TiledCOOIndexRange] = []
    first = previous = indices[0]
    destination = 0
    for index in indices[1:]:
        if index - previous - 1 > _INDEX_READ_GAP_ENTRIES:
            ranges.append(TiledCOOIndexRange(first, previous - first + 1, destination))
            destination += previous - first + 1
            first = index
        previous = index
    ranges.append(TiledCOOIndexRange(first, previous - first + 1, destination))
    return tuple(ranges)


def _index_gather_indices(
    indices: tuple[int, ...],
    ranges: tuple[TiledCOOIndexRange, ...],
) -> tuple[int, ...]:
    """Map exact endpoints into packed metadata windows, once per geometry."""
    positions: list[int] = []
    selected = 0
    for item in ranges:
        end = item.source_index + item.count
        while selected < len(indices) and indices[selected] < end:
            positions.append(
                item.destination_index + indices[selected] - item.source_index
            )
            selected += 1
    return tuple(positions)


def plan_tiled_coo_read(
    layout: TiledCOOLayout,
    targets: Sequence[PlacementFragment],
) -> TiledCOOReadPlan:
    """Lower source/target boxes into tile runs and minimal offset-index reads."""

    if not isinstance(layout, TiledCOOLayout):
        raise TypeError("layout must be a TiledCOOLayout")
    normalized_targets = tuple(targets)
    if any(not isinstance(target, PlacementFragment) for target in normalized_targets):
        raise TypeError("targets must contain PlacementFragment values")
    if any(
        len(target.global_offset) != 2 or len(target.local_shape) != 2
        for target in normalized_targets
    ):
        raise ValueError("tiled COO targets must be rank two")
    target_ids = [target.placement_fragment_id for target in normalized_targets]
    if len(target_ids) != len(set(target_ids)):
        raise ValueError("targets must not contain duplicate placement fragments")

    tile_rows, tile_columns = layout.tile_shape
    raw_runs: list[tuple[TiledCOORecord, PlacementFragment, int, int]] = []
    dense_geometry: list[list[_TiledCOODenseGeometry]] = [
        [] for _record in layout.records
    ]
    targets_by_tensor: dict[str, list[PlacementFragment]] = {}
    for target in normalized_targets:
        targets_by_tensor.setdefault(target.tensor_id, []).append(target)
    for tensor_targets in targets_by_tensor.values():
        tensor_targets.sort(key=lambda target: target.placement_fragment_id)
    for record in layout.records:
        for target in targets_by_tensor.get(record.tensor_id, ()):
            intersection = box_intersection(
                record.global_offset,
                record.local_shape,
                target.global_offset,
                target.local_shape,
            )
            if intersection is None:
                continue
            lo, hi = intersection
            source_row_elements = record.local_shape[1]
            dense_geometry[record.record_index].append(
                _TiledCOODenseGeometry(
                    source_row_offset=(lo[0] - record.global_offset[0])
                    * source_row_elements,
                    row_count=hi[0] - lo[0],
                    source_row_elements=source_row_elements,
                    target_fragment_id=target.placement_fragment_id,
                    target_row_offset=lo[0] - target.global_offset[0],
                    target_column_offset=lo[1] - target.global_offset[1],
                    source_column_offset=lo[1] - record.global_offset[1],
                    column_count=hi[1] - lo[1],
                )
            )
            first_row = lo[0] // tile_rows - record.tile_origin[0]
            last_row = (hi[0] + tile_rows - 1) // tile_rows - record.tile_origin[0]
            first_column = lo[1] // tile_columns - record.tile_origin[1]
            last_column = (
                hi[1] + tile_columns - 1
            ) // tile_columns - record.tile_origin[1]
            if not (
                0 <= first_row < last_row <= record.tile_grid[0]
                and 0 <= first_column < last_column <= record.tile_grid[1]
            ):
                raise ValueError("planned tile overlap exceeds the source record grid")
            if first_column == 0 and last_column == record.tile_grid[1]:
                # Full-column rows are contiguous in the physical tile stream.
                # Whole-owned experts need only the two interval endpoints.
                raw_runs.append(
                    (
                        record,
                        target,
                        record.tile_base + first_row * record.tile_grid[1],
                        record.tile_base + last_row * record.tile_grid[1],
                    )
                )
                continue
            for tile_row in range(first_row, last_row):
                first_tile = (
                    record.tile_base + tile_row * record.tile_grid[1] + first_column
                )
                last_tile = (
                    record.tile_base + tile_row * record.tile_grid[1] + last_column
                )
                raw_runs.append((record, target, first_tile, last_tile))

    raw_runs.sort(
        key=lambda item: (
            item[0].record_index,
            item[1].placement_fragment_id,
            item[2],
            item[3],
        )
    )
    offset_indices = tuple(
        sorted(
            {
                index
                for _record, _target, first, last in raw_runs
                for index in (first, last)
            }
        )
    )
    positions = {index: position for position, index in enumerate(offset_indices)}
    runs = tuple(
        TiledCOOTileRun(
            record,
            target,
            first,
            last,
            positions[first],
            positions[last],
        )
        for record, target, first, last in raw_runs
    )
    offset_ranges = _coalesced_index_ranges(offset_indices)
    return TiledCOOReadPlan(
        runs,
        offset_indices,
        offset_ranges,
        _index_gather_indices(offset_indices, offset_ranges),
        sum(item.count for item in offset_ranges),
        tuple(
            record.local_shape[0] * record.local_shape[1] for record in layout.records
        ),
        tuple(tuple(items) for items in dense_geometry),
        tuple((run.first_offset_position, run.last_offset_position) for run in runs),
    )


__all__ = [
    "DEFAULT_TILE_SHAPE",
    "BoundTiledCOOReadPlan",
    "TiledCOODenseFragment",
    "TiledCOOIndexRange",
    "TiledCOOLayout",
    "TiledCOOPayloadRange",
    "TiledCOOReadPlan",
    "TiledCOORecord",
    "TiledCOOTileRun",
    "plan_tiled_coo_read",
]
