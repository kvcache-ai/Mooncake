"""Built-in SIMD (AVX-512 / AVX2 / scalar) transform-free Group64 asymmetric INT4 host codec with 1-outlier protection."""

from __future__ import annotations

from collections.abc import Sequence
from importlib import import_module
from typing import Any

from ..contracts import (
    BufferSpan,
    CodecCapabilities,
    HostBufferView,
    TensorViewSpec,
    writable_bytes_view,
)
from ..errors import (
    CapacityExceededError,
    FormatMismatchError,
    UnsupportedCapabilityError,
)
from ..formats import CPU_INT4_G64_FORMAT_ID


def _import_native_cpu_int4() -> Any:
    try:
        return import_module("mooncake._cpu_int4")
    except ModuleNotFoundError as exc:
        raise UnsupportedCapabilityError(
            "Built-in CPU SIMD INT4 extension 'mooncake._cpu_int4' is not available "
            "in this Mooncake build"
        ) from exc


def _translate_native_error(exc: Exception, native_mod: Any) -> Exception:
    invalid_cls = getattr(native_mod, "InvalidFrameError", None)
    too_small_cls = getattr(native_mod, "BufferTooSmallError", None)
    if invalid_cls is not None and isinstance(exc, invalid_cls):
        return FormatMismatchError(str(exc))
    if too_small_cls is not None and isinstance(exc, too_small_cls):
        return CapacityExceededError(str(exc))
    return exc


class CpuInt4HostProvider:
    """HostCodecProvider backed by the native transform-free Group64 INT4 extension."""

    capabilities = CodecCapabilities(
        format_id=CPU_INT4_G64_FORMAT_ID,
        supported_paths=frozenset({"store"}),
        memory_domain="host",
        layout_mode="tensor_structured",
        wire_framing="self_framed",
        supports_decode_into=True,
        requires_registered_slots=False,
        requires_layout_metadata=True,
    )

    def __init__(
        self,
        *,
        threads: int | None = None,
        isa: str = "auto",
        payload_offset: int = 64,
        validate_crc: bool = True,
        native_module: Any = None,
    ) -> None:
        self._mod = (
            native_module if native_module is not None else _import_native_cpu_int4()
        )
        req_threads = 0 if threads is None else int(threads)
        self._codec = self._mod.CpuInt4HostCodec(threads=req_threads, isa=str(isa))
        self.threads = int(self._codec.threads)
        self.isa = str(self._codec.isa)
        self.payload_offset = int(payload_offset)
        self.validate_crc = bool(validate_crc)

    def format_id(self) -> str:
        return CPU_INT4_G64_FORMAT_ID

    def supported_isas(self) -> list[str]:
        return list(self._mod.supported_isas())

    def encoded_bound(self, raw_bytes: int, spec: TensorViewSpec | None = None) -> int:
        if raw_bytes < 0:
            raise ValueError("raw_bytes must be non-negative")
        elems = spec.element_count if spec is not None else (raw_bytes + 1) // 2
        return int(self._mod.encoded_size(elems, self.payload_offset))

    def encode(self, src: HostBufferView) -> bytes:
        """Encode one contiguous BF16/FP16/FP32 host buffer into an ``MCINT4`` v1 frame."""
        if src.tensor_spec is None:
            raise ValueError("CpuInt4HostProvider.encode requires TensorViewSpec")
        try:
            return bytes(
                self._codec.encode(
                    src.as_memoryview(),
                    src.tensor_spec.dtype,
                    payload_offset=self.payload_offset,
                    compute_crc=self.validate_crc,
                )
            )
        except Exception as exc:
            raise _translate_native_error(exc, self._mod) from exc

    def encode_batch(self, srcs: Sequence[HostBufferView]) -> list[bytes]:
        """Encode multiple host views using Mooncake's std::thread worker pool."""
        if not srcs:
            return []
        views: list[memoryview] = []
        dtypes: list[str] = []
        for idx, src in enumerate(srcs):
            if src.tensor_spec is None:
                raise ValueError(
                    f"CpuInt4HostProvider.encode_batch requires TensorViewSpec at {idx}"
                )
            views.append(src.as_memoryview())
            dtypes.append(src.tensor_spec.dtype)
        try:
            encoded = self._codec.encode_batch(
                views,
                dtypes,
                payload_offset=self.payload_offset,
                compute_crc=self.validate_crc,
            )
            return [bytes(item) for item in encoded]
        except Exception as exc:
            raise _translate_native_error(exc, self._mod) from exc

    def decode(
        self,
        frame: bytes | bytearray | memoryview,
        max_output: int | None = None,
        spec: TensorViewSpec | None = None,
    ) -> bytes:
        exp_dtype = "" if spec is None else spec.dtype
        exp_count = 0 if spec is None else spec.element_count
        try:
            return bytes(
                self._codec.decode(
                    frame,
                    max_output=max_output,
                    validate_crc=self.validate_crc,
                    expected_dtype=exp_dtype,
                    expected_element_count=exp_count,
                )
            )
        except Exception as exc:
            raise _translate_native_error(exc, self._mod) from exc

    def decode_into(
        self,
        frame: bytes | bytearray | memoryview,
        dst: bytearray | memoryview | HostBufferView | BufferSpan,
        spec: TensorViewSpec | None = None,
    ) -> int:
        exp_dtype = "" if spec is None else spec.dtype
        exp_count = 0 if spec is None else spec.element_count
        try:
            if isinstance(dst, tuple):
                addr, size = dst
                return int(
                    self._codec.decode_into_ptr(
                        frame,
                        int(addr),
                        int(size),
                        validate_crc=self.validate_crc,
                        expected_dtype=exp_dtype,
                        expected_element_count=exp_count,
                    )
                )
            return int(
                self._codec.decode_into(
                    frame,
                    writable_bytes_view(dst),
                    validate_crc=self.validate_crc,
                    expected_dtype=exp_dtype,
                    expected_element_count=exp_count,
                )
            )
        except Exception as exc:
            raise _translate_native_error(exc, self._mod) from exc

    def decode_into_batch(
        self,
        frames: Sequence[bytes | bytearray | memoryview],
        dsts: Sequence[bytearray | memoryview | HostBufferView | BufferSpan],
        *,
        specs: Sequence[TensorViewSpec | None] | None = None,
    ) -> list[tuple[bool, int, Exception | None]]:
        if len(frames) != len(dsts):
            raise ValueError("frames and dsts length mismatch")
        if specs is not None and len(specs) != len(frames):
            raise ValueError("specs length mismatch")
        if not frames:
            return []
        selected = [None] * len(frames) if specs is None else specs
        try:
            dst_views = [writable_bytes_view(d) for d in dsts]
        except (ValueError, TypeError, BufferError):
            # No writes have started. Isolate invalid destinations on the slow path.
            results = []
            for frame, dst, spec in zip(frames, dsts, selected, strict=True):
                try:
                    results.append((True, self.decode_into(frame, dst, spec), None))
                except Exception as exc:
                    results.append((False, 0, exc.with_traceback(None)))
            return results
        exp_dtypes = ["" if spec is None else spec.dtype for spec in selected]
        exp_counts = [0 if spec is None else spec.element_count for spec in selected]
        raw_results = self._codec.decode_into_batch(
            list(frames),
            dst_views,
            validate_crc=self.validate_crc,
            expected_dtypes=exp_dtypes,
            expected_element_counts=exp_counts,
        )
        out: list[tuple[bool, int, Exception | None]] = []
        for ok, written, kind, msg in raw_results:
            if ok:
                out.append((True, int(written), None))
            elif kind == 2:
                out.append((False, 0, CapacityExceededError(msg)))
            elif kind == 1:
                out.append((False, 0, FormatMismatchError(msg)))
            else:
                out.append((False, 0, ValueError(msg)))
        return out
