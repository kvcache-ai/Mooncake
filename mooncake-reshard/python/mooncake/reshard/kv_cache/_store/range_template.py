"""Address-free transfer templates for the optional native or ordinary Store API."""

from __future__ import annotations

from typing import NamedTuple, Protocol, cast


class SnapshotStore(Protocol):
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


class RangeTemplateExecutor(Protocol):
    def prepare_get_into_ranges_template(
        self, destinations: list[int], sources: list[int], sizes: list[int], /
    ) -> object: ...

    def get_into_ranges_from_template(
        self,
        snapshot: object,
        templates: list[object],
        buffer_ptrs: list[int],
        buffer_indices: list[int],
        keys: list[str],
        translations: list[int],
        /,
    ) -> list[bool]: ...


class _RangeVectors(NamedTuple):
    dst: list[int]
    src: list[int]
    sizes: list[int]


class _SnapshotRangeExecutor:
    """Execute address-free templates through the ordinary snapshot API."""

    def __init__(self, store: SnapshotStore):
        self._store = store

    def prepare_get_into_ranges_template(
        self, dst: list[int], src: list[int], sizes: list[int], /
    ) -> object:
        return _RangeVectors(dst, src, sizes)

    def get_into_ranges_from_template(
        self,
        snapshot: object,
        templates: list[object],
        pointers: list[int],
        indices: list[int],
        keys: list[str],
        offsets: list[int],
        /,
    ) -> list[bool]:
        names: list[list[str]] = [[] for _ in pointers]
        destinations: list[list[list[int]]] = [[] for _ in pointers]
        sources: list[list[list[int]]] = [[] for _ in pointers]
        lengths: list[list[list[int]]] = [[] for _ in pointers]
        positions: list[int] = []
        for handle, region, key, offset in zip(
            templates, indices, keys, offsets, strict=True
        ):
            row = cast(_RangeVectors, handle)
            positions.append(len(names[region]))
            names[region].append(key)
            destinations[region].append(
                [offset + x for x in row.dst] if offset else row.dst
            )
            sources[region].append(row.src)
            lengths[region].append(row.sizes)
        got = self._store.get_into_ranges_from_snapshot(
            snapshot, pointers, names, destinations, sources, lengths
        )
        if len(got) != len(pointers) or any(
            len(out) != len(group) for out, group in zip(got, names, strict=True)
        ):
            raise ValueError("invalid range result shape")
        return [
            got[region][pos] == lengths[region][pos]
            for region, pos in zip(indices, positions, strict=True)
        ]


def select_range_executor(
    store: SnapshotStore, *, max_ops: int, max_bytes: int
) -> RangeTemplateExecutor:
    # The native extension accepts at most 100k template applications and
    # 1 TiB per call. Preserve larger user-specified budgets on the fallback.
    if (
        max_ops <= 100_000
        and max_bytes <= 1 << 40
        and all(
            callable(getattr(type(store), name, None))
            for name in (
                "prepare_get_into_ranges_template",
                "get_into_ranges_from_template",
            )
        )
    ):
        return cast(RangeTemplateExecutor, store)
    return _SnapshotRangeExecutor(store)
