"""Immutable columnar snapshots for dense target generations."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from typing import NoReturn, cast

from ..contracts.fragments import (
    _MAX_U64,
    _require_address_range,
    _validate_runtime_fragment_fields,
)


@dataclass(frozen=True)
class DenseBindingGeometry:
    """Reusable identities without allocations or framework owners."""

    placement_fragment_ids: tuple[str, ...]
    fragment_ids: tuple[str, ...]
    worker_ids: tuple[str, ...]
    endpoints: tuple[str, ...]

    def __post_init__(self) -> None:
        for name in self.__dataclass_fields__:
            object.__setattr__(self, name, tuple(getattr(self, name)))
        size = len(self.placement_fragment_ids)
        for name in self.__dataclass_fields__:
            column = getattr(self, name)
            if len(column) != size:
                raise ValueError("Dense geometry column lengths differ")
            if any(type(value) is not str or not value for value in column):
                raise ValueError(f"{name} must contain non-empty strings")
        if len(set(self.placement_fragment_ids)) != size:
            raise ValueError("Duplicate canonical target identity")


@dataclass(frozen=True, eq=False)
class DenseBindingSnapshot:
    """Fresh validated columns; owners occur only in the allocation table."""

    geometry: DenseBindingGeometry
    allocations: tuple[tuple[int, int, object], ...] = field(repr=False)
    allocation_indices: tuple[int, ...]
    addresses: tuple[int, ...]
    nbytes: tuple[int, ...]
    devices: tuple[str, ...]
    itemsizes: tuple[int, ...]
    local_shapes: tuple[tuple[int, ...], ...]
    strides_bytes: tuple[tuple[int, ...], ...]
    storage_offsets: tuple[int, ...]

    def __reduce__(self) -> NoReturn:
        raise TypeError("Dense binding snapshots are process-local")

    def __post_init__(self) -> None:
        geometry = self.geometry
        if not isinstance(geometry, DenseBindingGeometry):
            raise TypeError("geometry must be DenseBindingGeometry")
        # Freeze top-level columns once and defensively freeze allocation rows.
        raw_allocs = cast(tuple[object, ...], tuple(self.allocations))
        allocation_indices = tuple(self.allocation_indices)
        addresses = tuple(self.addresses)
        nbytes = tuple(self.nbytes)
        devices = tuple(self.devices)
        itemsizes = tuple(self.itemsizes)
        raw_shapes = tuple(self.local_shapes)
        raw_strides = tuple(self.strides_bytes)
        storage_offsets = tuple(self.storage_offsets)

        size = len(geometry.placement_fragment_ids)
        if (
            len(allocation_indices) != size
            or len(addresses) != size
            or len(nbytes) != size
            or len(devices) != size
            or len(itemsizes) != size
            or len(raw_shapes) != size
            or len(raw_strides) != size
            or len(storage_offsets) != size
        ):
            raise ValueError("Dense snapshot column lengths differ")

        allocations: dict[int, tuple[int, object]] = {}
        alloc_bounds: list[tuple[int, int]] = []
        frozen_allocs_list: list[tuple[int, int, object]] = []
        for raw_allocation in raw_allocs:
            allocation_obj: object = (
                tuple(cast(list[object], raw_allocation))
                if type(raw_allocation) is list
                else raw_allocation
            )
            if len(cast(Sequence[object], allocation_obj)) != 3:
                raise ValueError("Allocation requires address, capacity, owner")
            base, capacity, owner = cast(tuple[object, object, object], allocation_obj)
            if owner is None:
                raise ValueError("Targets require owned runtime bindings")
            # Validate allocation bounds even if no row references it.
            _require_address_range(base, capacity)
            base_int = cast(int, base)
            cap_int = cast(int, capacity)
            previous = allocations.get(base_int)
            if previous and (previous[0] != cap_int or previous[1] is not owner):
                raise ValueError("Conflicting allocation owners")
            allocations[base_int] = cap_int, owner
            alloc_bounds.append((base_int, cap_int))
            frozen_allocs_list.append(
                cast(tuple[int, int, object], allocation_obj)
                if type(allocation_obj) is tuple
                else (base_int, cap_int, owner)
            )
        frozen_allocs = tuple(frozen_allocs_list)

        shapes: list[tuple[int, ...]] = []
        strides: list[tuple[int, ...]] = []
        shapes_append = shapes.append
        strides_append = strides.append
        max_u64 = _MAX_U64
        num_allocs = len(alloc_bounds)
        rows = cast(
            Iterator[
                tuple[
                    int,
                    int,
                    int,
                    str,
                    int,
                    tuple[int, ...] | list[int],
                    tuple[int, ...] | list[int],
                    int,
                ]
            ],
            zip(
                allocation_indices,
                addresses,
                nbytes,
                devices,
                itemsizes,
                raw_shapes,
                raw_strides,
                storage_offsets,
            ),
        )
        for allocation_index, addr, nb, dev, item, sh, st, off in rows:
            if (
                type(allocation_index) is not int
                or not 0 <= allocation_index < num_allocs
            ):
                raise ValueError("Invalid allocation index")
            base_int, cap_int = alloc_bounds[allocation_index]
            if (
                type(dev) is str
                and dev
                and type(addr) is int
                and 1 <= addr <= max_u64
                and type(nb) is int
                and 1 <= nb <= max_u64 - addr
                and type(item) is int
                and item >= 1
                and type(off) is int
                and 0 <= off <= max_u64 - base_int
                and addr == base_int + off
                and off <= cap_int - nb
                and (type(sh) is tuple or type(sh) is list)
                and len(sh) == 2
                and (type(st) is tuple or type(st) is list)
                and len(st) == 2
            ):
                r0, r1 = sh
                s0, s1 = st
                if (
                    type(r0) is int
                    and r0 >= 1
                    and type(r1) is int
                    and r1 >= 1
                    and type(s0) is int
                    and s0 >= 0
                    and type(s1) is int
                    and s1 >= 0
                    and (s0 > 0 or r0 == 1)
                    and (s1 > 0 or r1 == 1)
                ):
                    ns1 = item if r1 == 1 else s1
                    ns0 = r1 * item if r0 == 1 else s0
                    if ns1 == item and (r0 - 1) * ns0 + r1 * item <= cap_int - off:
                        shapes_append(sh if type(sh) is tuple else (r0, r1))
                        strides_append(
                            st
                            if type(st) is tuple and ns0 == s0 and ns1 == s1
                            else (ns0, ns1)
                        )
                        continue
            # Delegate any failing row to the full validator for exact error parity.
            index = len(shapes)
            shape, stride = _validate_runtime_fragment_fields(
                geometry.placement_fragment_ids[index],
                geometry.fragment_ids[index],
                addr,
                nb,
                geometry.worker_ids[index],
                geometry.endpoints[index],
                dev,
                item,
                cast(tuple[int, ...], tuple(sh) if type(sh) is list else sh),
                cast(tuple[int, ...], tuple(st) if type(st) is list else st),
                base_int,
                cap_int,
                off,
            )
            if len(shape) != 2:
                raise ValueError("Canonical target views must be rank two")
            if stride[-1] != item:
                raise ValueError("Target innermost dimension must have unit stride")
            extent = sum((n - 1) * s for n, s in zip(shape, stride))
            if extent + item > cap_int - off:
                raise ValueError("Target view exceeds its allocation")
            shapes_append(shape)
            strides_append(stride)

        object.__setattr__(self, "allocations", frozen_allocs)
        object.__setattr__(self, "allocation_indices", allocation_indices)
        object.__setattr__(self, "addresses", addresses)
        object.__setattr__(self, "nbytes", nbytes)
        object.__setattr__(self, "devices", devices)
        object.__setattr__(self, "itemsizes", itemsizes)
        object.__setattr__(self, "local_shapes", tuple(shapes))
        object.__setattr__(self, "strides_bytes", tuple(strides))
        object.__setattr__(self, "storage_offsets", storage_offsets)
