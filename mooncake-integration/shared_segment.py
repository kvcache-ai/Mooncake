"""Process-shared host memory for one-writer/many-reader KV offload.

MLA keeps the same KV in every rank of a group, so offloading it per rank
multiplies host memory by the group size for no benefit. A shared segment
allocates physical pages once across ``owner_ranks`` (one or more ranks that
contribute physical memory shards) and maps them into every rank of the group
as one contiguous virtual span.

Virtual addresses are local to each process. Layout (which offset holds which
tensor) is computed here; C++ only shares the raw contiguous span.

    from mooncake.shared_segment import create_shared_segment

    seg = create_shared_segment(
        "vllm_sparse_kv",
        blocks={
            "k": dict(count=num_layers, shape=k_shape, dtype=torch.bfloat16),
            "v": dict(count=num_layers, shape=v_shape, dtype=torch.bfloat16),
        },
        world_size=group_size,
        rank_id=group_rank,
        owner_ranks=[0, 1],
        comm_group=comm_group,
        mmap=False,  # Ascend VMM; tensors() are NPU views of the SVM VA
    )
    k_caches = seg.tensors("k")
"""

from __future__ import annotations

import ctypes
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import torch
import torch.distributed as dist

from .engine import SharedSegment as _CppSharedSegment

__all__ = [
    "SharedSegment",
    "SharedSegmentError",
    "create_shared_segment",
    "shared_segment_supported",
]

_ALIGN = 4096


class SharedSegmentError(RuntimeError):
    """Raised when a shared segment cannot be created or addressed."""


def create_shared_segment(
    name: str,
    blocks: Mapping[str, Mapping[str, Any]],
    world_size: int,
    rank_id: int,
    owner_ranks: int | Sequence[int] | None = None,
    device_id: int | None = None,
    comm_group: Any = None,
    mmap: bool = True,
    host_register: bool = False,
    *args: Any,
    **kwargs: Any,
) -> SharedSegment:
    """Creates a shared host segment and returns it ready to use.

    Every rank of the group must call this with an identical declaration; a
    disagreement is reported here rather than silently producing wrong reads.

    ``owner_ranks`` specifies which rank(s) allocate and export physical memory
    shards (an ``int`` or non-empty sequence of unique rank ids; defaults to
    ``(0,)``). Deprecated keyword alias ``owner_rank`` is accepted via
    ``**kwargs``.

    ``comm_group`` is the torch process group (or vLLM GroupCoordinator) used
    to all-gather export blobs; it may be omitted only when ``world_size`` is
    1. Deprecated keyword alias ``tp_group`` is accepted via ``**kwargs``.
    ``device_id`` defaults to the rank's current accelerator.

    ``mmap`` (default True) uses unnamed memfd(s) mapped into a contiguous
    process-local window and asks the kernel for THP (``MADV_HUGEPAGE``) so
    the span can be 2MiB pages without a HugeTLB pool; 4KiB pages if THP cannot
    allocate. Set ``mmap=False`` for the platform VMM path (AscendCL VMM).

    ``host_register`` (default False) HostRegister's mmap pages for
    ``device_id`` so ``tensors().data_ptr()`` is a device VA suitable for TE
    ``location=\"npu\"`` ROCE D2rH; requires ``mmap=True``. Ascend VMM
    (``mmap=False``) exposes NPU tensors over the host SVM VA after
    ``MemSetAccess``. Notes for Ascend VMM (``mmap=False``):

    - Register ``tensors()`` / ``device_addr()`` with TransferEngine using
      ``location="npu", remote_accessible=False`` (HCCS/RoCE remote-export
      registration rejects Ascend Host VMM handles).
    - ``base_addr()`` CPU access is valid **only** on byte offsets of shards
      allocated by the calling rank (``rank_id in owner_ranks``). Imported
      shards only have device-side mappings, so peer / cross-shard CPU reads
      and whole-span ``tensor.cpu()`` (D2H) are unsupported; use NPU D2D or TE.
    - Initialize externally wrapped NPU tensor views via ``copy_()`` rather
      than ``fill_()``, and ensure owner ranks outlive non-owner mappings on
      teardown.
    """
    raw_tp_group = kwargs.get("tp_group")
    sync_group = comm_group if comm_group is not None else raw_tp_group

    segment = None
    blob = b""
    specs: dict[str, _BlockSpec] = {}
    offsets: dict[str, int] = {}
    stride = 0
    device = 0
    create_error = ""
    local_type_error: TypeError | None = None
    try:
        if args:
            raise TypeError(
                f"create_shared_segment() takes at most 9 positional arguments "
                f"({9 + len(args)} given)"
            )
        tp_group = kwargs.pop("tp_group", None)
        legacy_owner_rank = kwargs.pop("owner_rank", None)
        if kwargs:
            unexpected = next(iter(kwargs))
            raise TypeError(
                f"create_shared_segment() got an unexpected keyword argument "
                f"{unexpected!r}"
            )

        comm_group = _select_comm_group(comm_group, tp_group)
        sync_group = comm_group

        _, group_world_size, group_rank, is_real_pg = _resolve_group_topology(
            comm_group, world_size, rank_id
        )
        if (
            isinstance(world_size, bool)
            or not isinstance(world_size, int)
            or world_size <= 0
        ):
            raise SharedSegmentError("world_size must be a positive integer")
        if is_real_pg and world_size != group_world_size:
            raise SharedSegmentError(
                f"world_size ({world_size}) must match comm_group size "
                f"({group_world_size})"
            )
        if (
            isinstance(rank_id, bool)
            or not isinstance(rank_id, int)
            or not (0 <= rank_id < world_size)
        ):
            raise SharedSegmentError(
                f"rank_id must be in [0, {world_size}), got {rank_id!r}"
            )
        if is_real_pg and rank_id != group_rank:
            raise SharedSegmentError(
                f"rank_id ({rank_id}) must match comm_group rank ({group_rank})"
            )
        resolved_owners = _resolve_owner_ranks(
            owner_ranks, legacy_owner_rank, world_size
        )

        if host_register and not mmap:
            raise SharedSegmentError("host_register requires mmap=True")
        if not shared_segment_supported(mmap=mmap, host_register=host_register):
            if not mmap:
                raise SharedSegmentError(
                    "This mooncake build has no VMM backend for shared segments"
                )
            if host_register:
                raise SharedSegmentError(
                    "This mooncake build cannot HostRegister shared-segment pages"
                )
            raise SharedSegmentError(
                "This mooncake build has no mmap shared-segment backend"
            )

        # Sorted names keep the byte layout identical across ranks regardless of
        # dict iteration order.
        names = sorted(blocks)
        specs = {
            block_name: _parse_block(block_name, blocks[block_name])
            for block_name in names
        }
        offsets, stride, total = _build_layout(specs, names)
        # Fold the layout into the name so C++'s fingerprint catches peers that
        # disagree on count, shape, dtype, or size without exchanging the full
        # declaration.
        tag = ";".join(_block_layout_tag(n, specs[n]) for n in names)
        device = _current_device_index() if device_id is None else device_id

        segment, blob = _CppSharedSegment.create(
            f"{name}|{tag}",
            total,
            world_size,
            rank_id,
            resolved_owners[0],
            device,
            mmap,
            host_register,
            list(resolved_owners),
        )
    except (SharedSegmentError, RuntimeError, TypeError) as exc:
        create_error = str(exc)
        if isinstance(exc, TypeError):
            local_type_error = exc

    _raise_if_any_rank_failed(
        create_error,
        world_size,
        rank_id,
        sync_group,
        "create",
        local_type_error=local_type_error,
    )
    if segment is None:
        raise SharedSegmentError("Shared segment create returned no segment")

    complete_error = ""
    try:
        if world_size == 1:
            blobs = [blob]
        else:
            blobs = _all_gather_blob(blob, world_size, comm_group)
        segment.complete(blobs)
    except (RuntimeError, SharedSegmentError) as exc:
        complete_error = str(exc)

    _raise_if_any_rank_failed(
        complete_error, world_size, rank_id, comm_group, "complete"
    )
    return SharedSegment(segment, specs, offsets, stride, device)


class SharedSegment:
    """Handle to one shared host segment. Alive for as long as the mapping is needed."""

    def __init__(
        self,
        segment: Any,
        specs: dict[str, _BlockSpec],
        offsets: dict[str, int],
        stride: int,
        device_id: int,
    ) -> None:
        self._segment = segment
        self._specs = specs
        self._offsets = offsets
        self._stride = stride
        self._device_id = device_id
        # Device-accessible VA when present: HostRegister device ptr (mmap), or
        # the host SVM VA itself after MemSetAccess (Ascend VMM).
        self._device_base = int(segment.device_addr()) or None

    def tensors(self, block: str) -> list[torch.Tensor]:
        """Zero-copy views of every entry of ``block``, in index order.

        On Ascend, ``host_register=True`` (mmap) and ``mmap=False`` (VMM) both
        yield NPU tensors whose ``data_ptr()`` can be registered with Transfer
        Engine as ``location=\"npu\"`` (VMM requires ``remote_accessible=False``;
        cross-shard access must stay on NPU via D2D/TE rather than ``.cpu()``).
        mmap without HostRegister yields host CPU tensors. Each view holds a
        reference back to this segment.
        """
        spec = self._specs.get(block)
        if spec is None:
            raise SharedSegmentError(f"Unknown shared segment block {block!r}")
        host_base = int(self._segment.base_addr())
        offset = self._offsets[block]
        views = []
        for index in range(spec.count):
            byte_off = offset + index * self._stride
            if self._device_base is not None:
                view = _tensor_from_device_ptr(
                    self._device_base + byte_off,
                    spec.nbytes,
                    spec.shape,
                    spec.dtype,
                    self._device_id,
                    self,
                )
            else:
                view = _tensor_from_host_addr(
                    host_base + byte_off,
                    spec.nbytes,
                    spec.shape,
                    spec.dtype,
                    self,
                )
            views.append(view)
        return views

    def base_addr(self) -> int:
        """Local virtual base address of the segment.

        Under Ascend VMM (``mmap=False``), host CPU access via ``base_addr()``
        is only valid on shards owned by this rank; imported shards only have
        device-side mappings.
        """
        return self._segment.base_addr()

    def device_addr(self) -> int:
        return self._segment.device_addr()

    def total_size(self) -> int:
        return self._segment.size()

    def owner_ranks(self) -> tuple[int, ...]:
        return tuple(self._segment.owner_ranks())


def shared_segment_supported(mmap: bool = True, host_register: bool = False) -> bool:
    return _CppSharedSegment.supported(mmap, host_register)


@dataclass(frozen=True)
class _BlockSpec:
    count: int
    shape: tuple[int, ...]
    dtype: torch.dtype
    nbytes: int


def _block_layout_tag(name: str, spec: _BlockSpec) -> str:
    shape = "x".join(str(dim) for dim in spec.shape)
    return f"{name}:{spec.count}:{shape}:{spec.dtype}:{spec.nbytes}"


def _align_up(value: int, alignment: int = _ALIGN) -> int:
    return (value + alignment - 1) // alignment * alignment


def _parse_block(name: str, spec: Mapping[str, Any]) -> _BlockSpec:
    try:
        count = int(spec["count"])
        shape = tuple(int(dim) for dim in spec["shape"])
        dtype = spec["dtype"]
    except (KeyError, TypeError) as exc:
        raise SharedSegmentError(
            f"Block {name!r} needs count, shape and dtype"
        ) from exc
    if count <= 0:
        raise SharedSegmentError(f"Block {name!r} needs a positive count")
    if not shape or any(dim <= 0 for dim in shape):
        raise SharedSegmentError(f"Block {name!r} needs a positive shape")

    element_size = torch.empty(0, dtype=dtype).element_size()
    nbytes = element_size
    for dim in shape:
        nbytes *= dim
    return _BlockSpec(count=count, shape=shape, dtype=dtype, nbytes=nbytes)


def _build_layout(
    specs: dict[str, _BlockSpec], names: Sequence[str]
) -> tuple[dict[str, int], int, int]:
    """Returns (offsets_by_name, group_stride, total_size)."""
    stride = 0
    offsets: dict[str, int] = {}
    for name in names:
        offsets[name] = stride
        stride += _align_up(specs[name].nbytes)
    if stride == 0:
        raise SharedSegmentError("Shared segment needs at least one block")
    total = stride * max(spec.count for spec in specs.values())
    return offsets, stride, total


def _current_device_index() -> int:
    """The accelerator this rank runs on, whatever vendor it is."""
    accelerator = getattr(torch, "accelerator", None)
    if accelerator is not None:
        try:
            return int(accelerator.current_device_index())
        except (RuntimeError, AttributeError):
            pass
    for backend in ("npu",):
        module = getattr(torch, backend, None)
        if module is not None and module.is_available():
            return int(module.current_device())
    return 0


def _select_comm_group(comm_group: Any, tp_group: Any) -> Any:
    """``tp_group`` is a deprecated alias of ``comm_group``."""
    if tp_group is None:
        return comm_group
    if comm_group is None or comm_group is tp_group:
        return tp_group
    raise SharedSegmentError(
        "pass only comm_group; tp_group is a deprecated alias of comm_group"
    )


def _normalize_owner_ranks(value: Any) -> tuple[int, ...]:
    if isinstance(value, bool):
        raise SharedSegmentError("owner_ranks must be an int or a sequence of ints")
    if isinstance(value, int):
        return (value,)
    if isinstance(value, (str, bytes, bytearray)) or not isinstance(value, Sequence):
        raise SharedSegmentError("owner_ranks must be an int or a sequence of ints")
    ranks: list[int] = []
    for item in value:
        if isinstance(item, bool) or not isinstance(item, int):
            raise SharedSegmentError(f"owner_ranks entries must be ints, got {item!r}")
        ranks.append(item)
    return tuple(ranks)


def _resolve_owner_ranks(
    owner_ranks: int | Sequence[int] | None,
    legacy_owner_rank: Any,
    world_size: int,
) -> tuple[int, ...]:
    """Resolves ``owner_ranks`` and deprecated alias ``owner_rank``."""
    if owner_ranks is None and legacy_owner_rank is None:
        resolved = (0,)
    elif owner_ranks is None:
        resolved = _normalize_owner_ranks(legacy_owner_rank)
    elif legacy_owner_rank is None:
        resolved = _normalize_owner_ranks(owner_ranks)
    else:
        primary = _normalize_owner_ranks(owner_ranks)
        legacy = _normalize_owner_ranks(legacy_owner_rank)
        if primary != legacy:
            raise SharedSegmentError(
                "pass only owner_ranks; owner_rank is a deprecated alias of "
                "owner_ranks"
            )
        resolved = primary

    if not resolved:
        raise SharedSegmentError("owner_ranks must not be empty")
    seen: set[int] = set()
    for owner in resolved:
        if owner < 0 or owner >= world_size:
            raise SharedSegmentError(f"owner rank {owner} must be in [0, {world_size})")
        if owner in seen:
            raise SharedSegmentError(f"owner_ranks contains duplicate rank {owner}")
        seen.add(owner)
    return resolved


def _resolve_cpu_group(comm_group: Any) -> Any:
    """Accepts a vLLM GroupCoordinator or a plain process group.

    The blobs are exchanged as CPU byte tensors, so a gloo group is required; a
    coordinator exposes one as ``cpu_group``.
    """
    cpu_group = getattr(comm_group, "cpu_group", None)
    return cpu_group if cpu_group is not None else comm_group


def _resolve_group_topology(
    comm_group: Any, fallback_world_size: Any, fallback_rank_id: Any
) -> tuple[Any, Any, Any, bool]:
    """Returns (cpu_group, group_world_size, group_rank, from_process_group)."""
    if comm_group is None:
        return None, fallback_world_size, fallback_rank_id, False
    cpu_group = _resolve_cpu_group(comm_group)
    if dist.is_available() and dist.is_initialized():
        try:
            return (
                cpu_group,
                int(dist.get_world_size(group=cpu_group)),
                int(dist.get_rank(group=cpu_group)),
                True,
            )
        except (RuntimeError, TypeError, ValueError):
            pass
    return cpu_group, fallback_world_size, fallback_rank_id, False


def _raise_if_any_rank_failed(
    local_error: str,
    world_size: Any,
    rank_id: Any,
    comm_group: Any,
    phase: str,
    local_type_error: TypeError | None = None,
) -> None:
    """Makes every rank leave a failed collective phase with the same error."""
    if comm_group is None:
        if local_type_error is not None:
            raise local_type_error
        if local_error:
            raise SharedSegmentError(local_error)
        if (
            isinstance(world_size, int)
            and not isinstance(world_size, bool)
            and world_size > 1
        ):
            raise SharedSegmentError("comm_group is required when world_size > 1")
        return

    cpu_group, group_world_size, group_rank, from_pg = _resolve_group_topology(
        comm_group, world_size, rank_id
    )
    if not from_pg:
        if local_type_error is not None:
            raise local_type_error
        if local_error:
            raise SharedSegmentError(local_error)
        if (
            isinstance(group_world_size, bool)
            or not isinstance(group_world_size, int)
            or group_world_size <= 0
        ):
            raise SharedSegmentError("world_size must be a positive integer")
        if (
            isinstance(group_rank, bool)
            or not isinstance(group_rank, int)
            or not (0 <= group_rank < group_world_size)
        ):
            raise SharedSegmentError(
                f"rank_id must be in [0, {group_world_size}), got {rank_id!r}"
            )
        return
    if group_world_size == 1:
        if local_type_error is not None:
            raise local_type_error
        if local_error:
            raise SharedSegmentError(local_error)
        return

    failures: list[tuple[int, str] | None] = [None] * group_world_size
    local_failure = (group_rank, local_error) if local_error else None
    dist.all_gather_object(failures, local_failure, group=cpu_group)
    errors = [failure for failure in failures if failure is not None]
    if errors:
        detail = "; ".join(
            f"rank {failed_rank}: {message}" for failed_rank, message in errors
        )
        raise SharedSegmentError(f"Shared segment {phase} failed: {detail}")


def _all_gather_blob(blob: bytes, world_size: int, comm_group: Any) -> list[bytes]:
    local = torch.frombuffer(bytearray(blob), dtype=torch.uint8)
    gathered = [torch.empty_like(local) for _ in range(world_size)]
    dist.all_gather(gathered, local, group=_resolve_cpu_group(comm_group))
    return [bytes(tensor.numpy()) for tensor in gathered]


def _contiguous_strides(shape: Sequence[int]) -> tuple[int, ...]:
    strides: list[int] = [1] * len(shape)
    for i in range(len(shape) - 2, -1, -1):
        strides[i] = strides[i + 1] * shape[i + 1]
    return tuple(strides)


def _tensor_from_device_ptr(
    device_ptr: int,
    nbytes: int,
    shape: tuple[int, ...],
    dtype: torch.dtype,
    device_id: int,
    holder: Any,
) -> torch.Tensor:
    """Wrap a device-accessible VA (HostRegister or Ascend VMM) as an NPU tensor."""
    try:
        import torch_npu
    except ImportError as exc:
        raise SharedSegmentError(
            "torch_npu is required to expose device-mapped shared-segment tensors"
        ) from exc

    device = torch.device(f"npu:{device_id}")
    storage = torch_npu._C._construct_storage_from_data_pointer(
        int(device_ptr), device, int(nbytes)
    )
    view = torch.empty(0, dtype=dtype, device=device)
    view.set_(storage, 0, shape, _contiguous_strides(shape))
    # Attach to the wrapped storage so detached views and other derived tensors
    # keep the segment alive; a raw StorageBase may not allow instance attrs.
    view.untyped_storage()._mooncake_segment = holder
    view._mooncake_segment = holder
    return view


def _tensor_from_host_addr(
    host_addr: int, nbytes: int, shape: tuple[int, ...], dtype: torch.dtype, holder: Any
) -> torch.Tensor:
    buffer = (ctypes.c_int8 * nbytes).from_address(host_addr)
    view = torch.frombuffer(buffer, dtype=dtype).view(shape)
    # Keep the segment alive through the shared storage so detached views and
    # other derived tensors cannot outlive the mapping.
    view.untyped_storage()._mooncake_segment = holder
    view._mooncake_segment = holder
    return view
