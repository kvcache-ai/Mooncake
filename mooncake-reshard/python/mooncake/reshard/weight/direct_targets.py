"""Bounded dense chunk scatter into retained canonical runtime views."""

from __future__ import annotations

from itertools import repeat

from ..contracts import RuntimeBindingFragment
from .tiled_coo import TiledCOODenseFragment
from .dense_bindings import DenseBindingSnapshot


def dense_fragment_spans(fragment, binding):
    """Yield byte spans without constructing per-row runtime fragments."""
    if not isinstance(fragment, TiledCOODenseFragment):
        raise TypeError("fragment must be a TiledCOODenseFragment")
    if not isinstance(binding, RuntimeBindingFragment):
        raise TypeError("binding must be a RuntimeBindingFragment")
    yield from _dense_fragment_spans(
        fragment,
        binding.local_shape,
        binding.strides_bytes,
        binding.itemsize,
        binding.storage_offset_bytes,
        binding.storage_nbytes,
        binding.address,
    )


def _check_dense_geometry(fragment, shape, strides, item, offset, capacity):
    values = (
        fragment.source_byte_offset,
        fragment.source_byte_count,
        fragment.row_count,
        fragment.source_row_elements,
        fragment.target_row_offset,
        fragment.target_column_offset,
        fragment.source_column_offset,
        fragment.column_count,
    )
    if any(type(value) is not int for value in values):
        raise ValueError("Dense geometry must contain integers")
    source, nbytes, rows, columns, dr, dc, sc, width = values
    if len(shape) != 2:
        raise ValueError("Canonical target views must be rank two")
    if min(source, dr, dc, sc) < 0 or min(rows, columns, width) <= 0:
        raise ValueError("Invalid dense geometry")
    if rows * columns * item != nbytes or sc + width > columns:
        raise ValueError("Source geometry exceeds its byte span")
    if dr + rows > shape[0] or dc + width > shape[1]:
        raise ValueError("Dense geometry exceeds target view")
    sr, scol = strides
    last = offset + (dr + rows - 1) * sr + (dc + width - 1) * scol
    if last + item > capacity:
        raise ValueError("Dense geometry exceeds target allocation")
    return source, rows, columns, dr, dc, sc, width, sr, scol


def _dense_fragment_spans(fragment, shape, strides, item, offset, capacity, address):
    source, rows, columns, dr, dc, sc, width, sr, scol = _check_dense_geometry(
        fragment, shape, strides, item, offset, capacity
    )
    if scol == item:
        row_bytes = width * item
        s0 = source + sc * item
        d0 = address + dr * sr + dc * item
        if rows == 1 or (sr == row_bytes and sc == 0 and width == columns):
            yield s0, d0, rows * row_bytes
            return
        s_stride = columns * item
        yield from zip(
            range(s0, s0 + rows * s_stride, s_stride),
            range(d0, d0 + rows * sr, sr),
            repeat(row_bytes, rows),
        )
        return
    pending = None
    for row in range(rows):
        for column in range(width):
            s = source + (row * columns + sc + column) * item
            d = address + (dr + row) * sr + (dc + column) * scol
            if (
                pending
                and pending[0] + pending[2] == s
                and pending[1] + pending[2] == d
            ):
                pending = pending[0], pending[1], pending[2] + item
            else:
                if pending:
                    yield pending
                pending = s, d, item
    if pending:
        yield pending


class RegisteredDenseTargets:
    """Retain owners and registrations across explicitly ended generations.

    The framework must fence producer writes and call end only after postload
    consumption is terminal. A poisoned generation remains poisoned after a
    transport drain; draining establishes memory safety, not model validity.
    """

    def __init__(self, transport):
        self.transport = transport
        self.owners = {}
        self.bindings = {}
        self._snapshot = None
        self.active = False
        self.poisoned = False
        self.metrics = {}

    def begin(self, bindings):
        import time

        self.transport._check_active()
        if self.active or self.poisoned:
            raise RuntimeError("Previous dense generation has not ended")
        snapshot = bindings if isinstance(bindings, DenseBindingSnapshot) else None
        snapshots, allocations = {}, {}
        if snapshot is not None:
            snapshots = {
                key: index
                for index, key in enumerate(snapshot.geometry.placement_fragment_ids)
            }
            allocations = {
                base: (capacity, owner)
                for base, capacity, owner in snapshot.allocations
            }
        else:
            bindings = tuple(bindings)
            for binding in bindings:
                if (
                    not isinstance(binding, RuntimeBindingFragment)
                    or binding.owner is None
                ):
                    raise ValueError("Targets require owned runtime bindings")
                if len(binding.local_shape) != 2:
                    raise ValueError("Canonical target views must be rank two")
                if binding.strides_bytes[-1] != binding.itemsize:
                    raise ValueError("Target innermost dimension must have unit stride")
                if binding.placement_fragment_id in snapshots:
                    raise ValueError("Duplicate canonical target identity")
                # RuntimeBindingFragment is immutable and validates its snapshot at
                # construction. Check the strided physical extent separately.
                extent = sum(
                    (n - 1) * s
                    for n, s in zip(binding.local_shape, binding.strides_bytes)
                )
                if (
                    extent + binding.itemsize
                    > binding.storage_nbytes - binding.storage_offset_bytes
                ):
                    raise ValueError("Target view exceeds its allocation")
                existing = allocations.get(binding.storage_address)
                allocation = binding.storage_nbytes, binding.owner
                if existing and (
                    existing[0] != allocation[0] or existing[1] is not allocation[1]
                ):
                    raise ValueError("Conflicting allocation owners")
                allocations[binding.storage_address] = allocation
                snapshots[binding.placement_fragment_id] = binding
        began = time.perf_counter()
        reused = 0
        try:
            for ptr, owner in tuple(self.owners.items()):
                current = allocations.get(ptr)
                if (
                    current is None
                    or current[1] is not owner
                    or self.transport.registered.get(ptr) != current[0]
                ):
                    self.transport.unregister_buffer(ptr)
                    del self.owners[ptr]
                else:
                    reused += 1
            new = 0
            for ptr, (capacity, owner) in allocations.items():
                if ptr not in self.owners:
                    self.transport.register_buffer(ptr, capacity, owner=owner)
                    self.owners[ptr] = owner
                    new += 1
        except BaseException:
            self.poisoned = True
            raise
        self.bindings = snapshots
        self._snapshot = snapshot
        self.active = True
        self.metrics = dict(
            binding_representation="columnar" if snapshot is not None else "legacy",
            binding_count=len(snapshots),
            read_calls=0,
            transfer_segments=0,
            staging_allocated_bytes=0,
            registration_new_owner_count=new,
            registration_reused_owner_count=reused,
            registration_seconds=time.perf_counter() - began,
            registered_owner_bytes=sum(allocations[p][0] for p in self.owners),
            registered_owner_count=len(self.owners),
        )
        return dict(self.metrics)

    def read_dense(
        self,
        endpoint,
        source_address,
        capacity,
        fragments,
        itemsize,
        validate_target=None,
        *,
        validate_row=None,
    ):
        """Return ``(None, nbytes)``: direct writes need no returned staging arena."""
        from ..transfer_engine import (
            TransferBatch,
            TransferBatchRange,
            TransferDirection,
        )

        self.transport._check_active()
        if not self.active or self.poisoned:
            raise RuntimeError("Dense targets are inactive or poisoned")
        if type(itemsize) is not int or itemsize <= 0:
            raise ValueError("Invalid dense itemsize")
        if type(endpoint) is not str or not endpoint:
            raise ValueError("Source endpoint must be non-empty")
        # Reuse the common address/capacity contract once, before expansion.
        TransferBatchRange(
            source_address, capacity, source_address, capacity, (0,), (0,), (1,)
        )
        snapshot = self._snapshot
        if snapshot is not None and validate_target is not None:
            raise TypeError("Snapshot targets require validate_row")
        if snapshot is None and validate_row is not None:
            raise TypeError("Runtime fragments require validate_target")
        fragments = tuple(fragments)
        used = {}
        planned = []
        total = segments = 0
        owner_allocs_map = getattr(self.transport, "_owner_allocations", None)
        use_registered_fallback = owner_allocs_map is None
        # Validate every fragment up front in O(N_fragments) without retaining
        # expanded per-row tuples, then lower coalesced runs per 8192-op batch.
        for fragment in fragments:
            if not isinstance(fragment, TiledCOODenseFragment):
                raise TypeError("Expected typed dense fragments")
            binding = self.bindings.get(fragment.target_fragment_id)
            if binding is None:
                raise ValueError("Dense target identity or itemsize differs")
            if snapshot is not None:
                index = binding
                if snapshot.itemsizes[index] != itemsize:
                    raise ValueError("Dense target identity or itemsize differs")
                base, allocation_capacity, owner = snapshot.allocations[
                    snapshot.allocation_indices[index]
                ]
                identity = fragment.target_fragment_id
                if identity not in used:
                    if validate_row is not None:
                        validate_row(index, snapshot)
                    if (
                        self.transport.owners.get(base) is not owner
                        or self.transport.registered.get(base) != allocation_capacity
                    ):
                        raise ValueError("Target registration changed")
                    used[identity] = index
                shape = snapshot.local_shapes[index]
                strides = snapshot.strides_bytes[index]
                storage_offset = snapshot.storage_offsets[index]
            else:
                if binding.itemsize != itemsize:
                    raise ValueError("Dense target identity or itemsize differs")
                base = binding.storage_address
                allocation_capacity = binding.storage_nbytes
                owner = binding.owner
                if binding.placement_fragment_id not in used:
                    if validate_target is not None:
                        validate_target(binding)
                    if (
                        self.transport.owners.get(base) is not owner
                        or self.transport.registered.get(base) != allocation_capacity
                    ):
                        raise ValueError("Target registration changed")
                    used[binding.placement_fragment_id] = binding
                shape = binding.local_shape
                strides = binding.strides_bytes
                storage_offset = binding.storage_offset_bytes
            source, rows, columns, dr, dc, sc, width, sr, scol = _check_dense_geometry(
                fragment, shape, strides, itemsize, storage_offset, allocation_capacity
            )
            if scol != itemsize:
                raise ValueError("Target innermost dimension must have unit stride")
            row_bytes = width * itemsize
            s0 = source + sc * itemsize
            t0 = storage_offset + dr * sr + dc * itemsize
            if rows == 1 or (sr == row_bytes and sc == 0 and width == columns):
                count = 1
                seg_bytes = rows * row_bytes
                s_stride = seg_bytes
                t_stride = seg_bytes
            else:
                count = rows
                seg_bytes = row_bytes
                s_stride = columns * itemsize
                t_stride = sr
            last_src = s0 + (count - 1) * s_stride
            if last_src > capacity or seg_bytes > capacity - last_src:
                raise ValueError("Dense source exceeds its allocation")
            if fragment.source_byte_offset > capacity - fragment.source_byte_count:
                raise ValueError("Dense source fragment exceeds its allocation")
            if owner_allocs_map is not None:
                owner_allocs = owner_allocs_map.get(id(owner))
                if not owner_allocs or owner is None:
                    raise ValueError("Target must have one retained registration")
                if len(owner_allocs) != 1:
                    # Multiple allocations share this owner: verify every target
                    # pointer resolves to a unique registration before starting
                    # any transfer, and fall back to read_into_targets.
                    use_registered_fallback = True
                    first_ptr = base + t0
                    last_ptr = first_ptr + (count - 1) * t_stride
                    others = [
                        (ob, ob + oc)
                        for ob, oc in owner_allocs.items()
                        if ob != base and ob <= last_ptr and ob + oc > first_ptr
                    ]
                    if others:
                        for row_idx in range(count):
                            target_ptr = first_ptr + row_idx * t_stride
                            if any(lo <= target_ptr < hi for lo, hi in others):
                                raise ValueError(
                                    "Target must have one retained registration"
                                )
            total += count * seg_bytes
            segments += count
            planned.append(
                (
                    base,
                    allocation_capacity,
                    owner,
                    s0,
                    s_stride,
                    t0,
                    t_stride,
                    count,
                    seg_bytes,
                )
            )
        if use_registered_fallback:
            pending = []
            started = False
            try:
                for (
                    base,
                    _allocation_capacity,
                    owner,
                    s0,
                    s_stride,
                    t0,
                    t_stride,
                    count,
                    seg_bytes,
                ) in planned:
                    for row_idx in range(count):
                        pending.append(
                            (
                                s0 + row_idx * s_stride,
                                base + t0 + row_idx * t_stride,
                                seg_bytes,
                                owner,
                            )
                        )
                        if len(pending) == 8192:
                            started = True
                            self.transport.read_into_targets(
                                endpoint, source_address, capacity, pending
                            )
                            pending = []
                if pending:
                    started = True
                    self.transport.read_into_targets(
                        endpoint, source_address, capacity, pending
                    )
            except BaseException:
                if started:
                    self.poisoned = True
                raise
            self.metrics["read_calls"] += 1
            self.metrics["transfer_segments"] += segments
            return None, total
        batch_ranges = []
        group_base = 0
        group_cap = 0
        group_runs = []
        batch_owners = {}
        batch_ops = 0
        started = False

        def flush_group():
            if not group_runs:
                return
            batch_ranges.append(
                TransferBatchRange.from_runs(
                    source_address,
                    capacity,
                    group_base,
                    group_cap,
                    group_runs,
                )
            )
            group_runs.clear()

        def flush_batch():
            nonlocal batch_ops, started
            flush_group()
            if not batch_ranges:
                return
            batch = TransferBatch.from_ranges(
                endpoint=endpoint, ranges=tuple(batch_ranges)
            )
            owners_tuple = tuple(batch_owners.values())
            batch_ranges.clear()
            batch_owners.clear()
            batch_ops = 0
            started = True
            self.transport.execute_batch(
                batch, TransferDirection.READ, resources=owners_tuple
            )

        try:
            for (
                base,
                allocation_capacity,
                owner,
                s0,
                s_stride,
                t0,
                t_stride,
                count,
                seg_bytes,
            ) in planned:
                idx = 0
                while idx < count:
                    take = min(count - idx, 8192 - batch_ops)
                    if group_runs and (
                        base != group_base or allocation_capacity != group_cap
                    ):
                        flush_group()
                    if not group_runs:
                        group_base = base
                        group_cap = allocation_capacity
                    s_start = s0 + idx * s_stride
                    t_start = t0 + idx * t_stride
                    group_runs.append(
                        (
                            range(s_start, s_start + take * s_stride, s_stride),
                            range(t_start, t_start + take * t_stride, t_stride),
                            seg_bytes,
                        )
                    )
                    batch_owners[id(owner)] = owner
                    batch_ops += take
                    idx += take
                    if batch_ops == 8192:
                        flush_batch()
            if batch_ops:
                flush_batch()
        except BaseException:
            if started:
                self.poisoned = True
            raise
        self.metrics["read_calls"] += 1
        self.metrics["transfer_segments"] += segments
        return None, total

    def _snapshot_spans(self, fragment, index):
        snapshot = self._snapshot
        _, capacity, _ = snapshot.allocations[snapshot.allocation_indices[index]]
        return _dense_fragment_spans(
            fragment,
            snapshot.local_shapes[index],
            snapshot.strides_bytes[index],
            snapshot.itemsizes[index],
            snapshot.storage_offsets[index],
            capacity,
            snapshot.addresses[index],
        )

    def end(self, *, terminal=True, retain_registration=False):
        if not self.active:
            raise RuntimeError("Dense generation is inactive")
        if not terminal or self.poisoned:
            self.poisoned = True
            raise RuntimeError("Dense generation completion is unresolved")
        self.transport._check_active()
        self.active = False
        metrics = dict(self.metrics)
        self._snapshot = None
        self.bindings.clear()
        if not retain_registration:
            self.release()
        return metrics

    def release(self):
        if self.active or self.poisoned:
            raise RuntimeError("Dense generation completion is unresolved")
        try:
            for ptr in tuple(self.owners):
                self.transport.unregister_buffer(ptr)
                del self.owners[ptr]
        except BaseException:
            self.poisoned = True
            raise
        self.bindings.clear()
        self._snapshot = None
