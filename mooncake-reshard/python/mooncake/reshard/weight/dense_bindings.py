"""Immutable columnar snapshots for dense target generations."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import NoReturn

from ..contracts.fragments import (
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
        if not isinstance(self.geometry, DenseBindingGeometry):
            raise TypeError("geometry must be DenseBindingGeometry")
        # Freeze every supplied column and nested sequence before validation.
        for name in self.__dataclass_fields__:
            if name == "geometry":
                continue
            values = tuple(getattr(self, name))
            if name in ("allocations", "local_shapes", "strides_bytes"):
                values = tuple(
                    tuple(value) if type(value) in (tuple, list) else value
                    for value in values
                )
            object.__setattr__(self, name, values)
        size = len(self.geometry.placement_fragment_ids)
        for name in self.__dataclass_fields__:
            if (
                name not in ("geometry", "allocations")
                and len(getattr(self, name)) != size
            ):
                raise ValueError("Dense snapshot column lengths differ")
        allocations: dict[int, tuple[int, object]] = {}
        for allocation in self.allocations:
            if len(allocation) != 3:
                raise ValueError("Allocation requires address, capacity, owner")
            base, capacity, owner = allocation
            if owner is None:
                raise ValueError("Targets require owned runtime bindings")
            # Validate allocation bounds even if no row references it.
            _require_address_range(base, capacity)
            previous = allocations.get(base)
            if previous and (previous[0] != capacity or previous[1] is not owner):
                raise ValueError("Conflicting allocation owners")
            allocations[base] = capacity, owner
        shapes: list[tuple[int, ...]] = []
        strides: list[tuple[int, ...]] = []
        geometry = self.geometry
        for index in range(size):
            allocation_index = self.allocation_indices[index]
            if type(allocation_index) is not int or not 0 <= allocation_index < len(
                self.allocations
            ):
                raise ValueError("Invalid allocation index")
            base, capacity, _ = self.allocations[allocation_index]
            shape, stride = _validate_runtime_fragment_fields(
                geometry.placement_fragment_ids[index],
                geometry.fragment_ids[index],
                self.addresses[index],
                self.nbytes[index],
                geometry.worker_ids[index],
                geometry.endpoints[index],
                self.devices[index],
                self.itemsizes[index],
                self.local_shapes[index],
                self.strides_bytes[index],
                base,
                capacity,
                self.storage_offsets[index],
            )
            if len(shape) != 2:
                raise ValueError("Canonical target views must be rank two")
            if stride[-1] != self.itemsizes[index]:
                raise ValueError("Target innermost dimension must have unit stride")
            extent = sum((n - 1) * s for n, s in zip(shape, stride))
            if extent + self.itemsizes[index] > capacity - self.storage_offsets[index]:
                raise ValueError("Target view exceeds its allocation")
            shapes.append(shape)
            strides.append(stride)
        object.__setattr__(self, "local_shapes", tuple(shapes))
        object.__setattr__(self, "strides_bytes", tuple(strides))
