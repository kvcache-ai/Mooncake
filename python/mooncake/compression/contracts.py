"""Capability declarations and Host vs Paged KV codec contracts."""

from __future__ import annotations

import ctypes
from dataclasses import dataclass, field, replace
from typing import Any, Literal, Protocol, runtime_checkable

MemoryDomain = Literal["host", "device"]
LayoutMode = Literal["raw_bytes", "tensor_structured", "kv_paged"]
WireFraming = Literal["self_framed", "manifest_inline"]
ExecutionRole = Literal["both", "encode", "decode"]
BufferSpan = tuple[int, int]

_DTYPE_BYTES = {
    "bf16": 2,
    "bfloat16": 2,
    "fp16": 2,
    "float16": 2,
    "fp32": 4,
    "float32": 4,
    "int32": 4,
    "fp8": 1,
    "fp8_e4m3fn": 1,
    "float8_e4m3fn": 1,
    "int8": 1,
    "uint8": 1,
}


def element_nbytes(dtype: str) -> int:
    size = _DTYPE_BYTES.get(dtype.strip().lower().removeprefix("torch."))
    if size is None:
        raise ValueError(f"Unsupported element dtype: {dtype!r}")
    return size


def validate_execution_role(role: str) -> ExecutionRole:
    if role not in ("both", "encode", "decode"):
        raise ValueError(f"Invalid P/D execution role: {role!r}")
    return role  # type: ignore[return-value]


def _byte_view(data: Any, *, writable: bool = False) -> memoryview:
    mv = memoryview(data)
    if not mv.c_contiguous or (writable and mv.readonly):
        raise ValueError(
            "Buffer must be C-contiguous" + (" and writable" if writable else "")
        )
    return mv if mv.format == "B" and mv.ndim == 1 else mv.cast("B")


@dataclass(frozen=True)
class CodecCapabilities:
    format_id: str
    supported_paths: frozenset[str]
    memory_domain: MemoryDomain
    layout_mode: LayoutMode
    wire_framing: WireFraming
    supports_decode_into: bool = False
    requires_registered_slots: bool = False
    requires_layout_metadata: bool = False

    def __post_init__(self) -> None:
        if not self.format_id or any(c.isspace() for c in self.format_id):
            raise ValueError(f"Invalid format_id: {self.format_id!r}")
        paths = frozenset(self.supported_paths)
        if not paths or not paths.issubset({"pd", "store"}):
            raise ValueError(f"Invalid supported_paths: {self.supported_paths!r}")
        object.__setattr__(self, "supported_paths", paths)
        if self.layout_mode == "raw_bytes" and self.requires_layout_metadata:
            raise ValueError("raw_bytes codecs cannot require KV layout metadata")

    def supports_path(self, path: str) -> bool:
        return path in self.supported_paths


@dataclass(frozen=True)
class TensorViewSpec:
    dtype: str
    element_count: int
    shape: tuple[int, ...] = ()
    group_size: int | None = None

    def __post_init__(self) -> None:
        if self.element_count <= 0 or (
            self.group_size is not None and self.group_size <= 0
        ):
            raise ValueError("element_count and group_size must be positive")
        element_nbytes(self.dtype)

    @property
    def nbytes(self) -> int:
        return self.element_count * element_nbytes(self.dtype)


@dataclass(frozen=True)
class HostBufferView:
    data: bytes | bytearray | memoryview | int
    nbytes: int | None = None
    tensor_spec: TensorViewSpec | None = None
    writable: bool = False
    owner: Any = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        if isinstance(self.data, int):
            if self.data <= 0 or self.nbytes is None or self.nbytes < 0:
                raise ValueError("Pointer view requires addr > 0 and nbytes >= 0")
            return
        if not isinstance(self.data, (bytes, bytearray, memoryview)):
            raise TypeError(
                "HostBufferView expects bytes, bytearray, memoryview, or int"
            )
        mv = _byte_view(self.data, writable=self.writable)
        if self.nbytes is not None and self.nbytes != mv.nbytes:
            raise ValueError(f"HostBufferView nbytes ({self.nbytes}) != {mv.nbytes}")
        object.__setattr__(self, "nbytes", mv.nbytes)

    @property
    def byte_length(self) -> int:
        assert self.nbytes is not None
        return self.nbytes

    def as_memoryview(self, *, writable: bool = False) -> memoryview:
        if isinstance(self.data, int):
            assert self.nbytes is not None
            buf = (ctypes.c_ubyte * self.nbytes).from_address(self.data)
            # The exported view may outlive this descriptor.
            buf._owner = self.owner
            return _byte_view(buf, writable=writable)
        return _byte_view(self.data, writable=writable)

    def snapshot_bytes(self) -> bytes:
        if type(self.data) is bytes:
            return self.data
        return (
            ctypes.string_at(self.data, self.byte_length)
            if isinstance(self.data, int)
            else bytes(self.as_memoryview())
        )


def writable_bytes_view(
    dst: bytearray | memoryview | HostBufferView | BufferSpan,
) -> memoryview:
    if isinstance(dst, HostBufferView):
        return dst.as_memoryview(writable=True)
    if isinstance(dst, tuple):
        addr, size = dst
        if addr <= 0 and size > 0:
            raise ValueError("Destination pointer must be non-null when size > 0")
        return _byte_view(
            (ctypes.c_ubyte * int(size)).from_address(int(addr)), writable=True
        )
    return _byte_view(dst, writable=True)


def coerce_host_view(
    value: Any, *, writable: bool = False, tensor_spec: TensorViewSpec | None = None
) -> HostBufferView:
    if isinstance(value, HostBufferView):
        return (
            value
            if (tensor_spec is None or value.tensor_spec is not None)
            else replace(
                value, tensor_spec=tensor_spec, writable=value.writable or writable
            )
        )
    if isinstance(value, (bytes, bytearray, memoryview)):
        return HostBufferView(value, tensor_spec=tensor_spec, writable=writable)
    dev = getattr(value, "device", None)
    if (dev is not None and getattr(dev, "type", "cpu") != "cpu") or bool(
        getattr(value, "is_cuda", False)
    ):
        raise TypeError("Host path rejected non-CPU buffer")
    if hasattr(value, "is_contiguous") and not value.is_contiguous():
        raise ValueError("Host tensor/buffer must be contiguous")
    try:
        return HostBufferView(
            memoryview(value), tensor_spec=tensor_spec, writable=writable
        )
    except TypeError:
        if all(hasattr(value, a) for a in ("data_ptr", "numel", "element_size")):
            return HostBufferView(
                int(value.data_ptr()),
                int(value.numel()) * int(value.element_size()),
                tensor_spec,
                writable,
                owner=value,
            )
    raise TypeError(f"Unsupported host buffer object: {type(value).__name__}")


@dataclass(frozen=True)
class ResourceRequirements:
    reserved_bytes: int = 0
    workspace_bytes: int = 0
    slot_count: int = 0
    requires_registration: bool = False


@dataclass(frozen=True)
class CompressedChunkResult:
    buffers: tuple[BufferSpan, ...]
    descriptor: bytes
    decoded_bytes: int = 0
    event: Any = None


@runtime_checkable
class HostCodecProvider(Protocol):
    capabilities: CodecCapabilities

    def format_id(self) -> str: ...
    def encoded_bound(
        self, raw_bytes: int, spec: TensorViewSpec | None = None
    ) -> int: ...
    def encode(self, src: HostBufferView) -> bytes: ...
    def decode(
        self,
        frame: bytes | bytearray | memoryview,
        max_output: int | None = None,
        spec: TensorViewSpec | None = None,
    ) -> bytes: ...
    def decode_into(
        self,
        frame: bytes | bytearray | memoryview,
        dst: bytearray | memoryview | HostBufferView | BufferSpan,
        spec: TensorViewSpec | None = None,
    ) -> int: ...


@runtime_checkable
class PagedKVCodecProvider(Protocol):
    """Independent slots may execute concurrently. Callers must serialize
    restores to the same target blocks. An encode without an event must be
    complete on return. A failed slot fence must raise to prevent reuse.
    """

    capabilities: CodecCapabilities
    wire_profile: str
    alternatives: tuple[str, ...]

    def resource_requirements(
        self, cache_spec: Any, profile: dict[str, Any], limits: Any = None
    ) -> ResourceRequirements: ...
    def bind_kv_caches(
        self,
        kv_caches: Any,
        group_indices: dict[str, int],
        *,
        execution: ExecutionRole = "both",
    ) -> Any: ...
    def registered_memory(self) -> list[BufferSpan]: ...
    def slot_count(self) -> int: ...
    def slot_buffers(self, slot_id: int) -> tuple[BufferSpan, ...]: ...
    def plan_chunk(
        self,
        slot_id: int,
        blocks: list[list[int]],
        component: int | str,
        valid_tokens: dict[int, int],
    ) -> Any: ...
    def compress(
        self, plan: Any, *, output_bank: Any = None
    ) -> CompressedChunkResult: ...
    def decompress(
        self,
        plan: Any,
        lengths: tuple[int, ...],
        descriptor: bytes,
        *,
        synchronize: bool = False,
    ) -> Any: ...
    def synchronize_slot(self, slot_id: int) -> None: ...
    def shutdown(self) -> None: ...
