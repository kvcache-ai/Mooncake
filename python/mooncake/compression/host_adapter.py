"""Host Store execution for native DEFLATE and self-framed codecs."""

from __future__ import annotations

import ctypes
from collections.abc import Sequence
from concurrent.futures import Future
from dataclasses import replace
from typing import Any

from .contracts import (
    CodecCapabilities,
    HostBufferView,
    HostCodecProvider,
    TensorViewSpec,
    coerce_host_view,
    writable_bytes_view,
)
from .errors import (
    BatchItemResult,
    CapacityExceededError,
    CompressionError,
    FormatMismatchError,
    PartialBatchError,
    UnsupportedCapabilityError,
    clear_traceback,
)
from .formats import (
    DEFLATE_RAW_FORMAT_ID,
    format_storage_key,
)
from .store_adapter import (
    StoreCompressionAdapter,
    _admitted,
    _drain,
    _write_config,
    ensure_store_supports_codec,
)

# ErrorCode values returned by the native Store (mooncake-store/include/types.h).
_OBJECT_NOT_FOUND = -704
_DECODE_ERRORS = {-10: CapacityExceededError, -801: FormatMismatchError}


def plan_host_views(
    values: Sequence[Any],
    *,
    capabilities: CodecCapabilities,
    tensor_specs: Sequence[TensorViewSpec | None] | None = None,
) -> tuple[HostBufferView, ...]:
    if capabilities.memory_domain != "host":
        raise UnsupportedCapabilityError("plan_host_views requires host domain")
    if tensor_specs is not None and len(tensor_specs) != len(values):
        raise ValueError("tensor_specs length must match values length")
    out: list[HostBufferView] = []
    for idx, val in enumerate(values):
        sp = None if tensor_specs is None else tensor_specs[idx]
        view = coerce_host_view(val, tensor_spec=sp)
        if capabilities.requires_layout_metadata and view.tensor_spec is None:
            raise ValueError(f"{capabilities.format_id!r} requires TensorViewSpec")
        if capabilities.layout_mode == "raw_bytes" and view.tensor_spec is not None:
            view = replace(view, tensor_spec=None)
        out.append(view)
    return tuple(out)


class HostDeflateProvider:
    """Thin descriptor delegating ``deflate-raw-v1`` (MCKD v1) to PR #6029."""

    capabilities = CodecCapabilities(
        DEFLATE_RAW_FORMAT_ID, frozenset({"store"}), "host", "raw_bytes", "self_framed"
    )

    def __init__(self, *, backend: str = "cpu") -> None:
        if backend not in ("cpu", "qat"):
            raise ValueError(f"Unsupported deflate backend: {backend!r}")
        self.backend = backend

    def format_id(self) -> str:
        return DEFLATE_RAW_FORMAT_ID

    def encoded_bound(self, raw_bytes: int, spec: TensorViewSpec | None = None) -> int:
        if raw_bytes < 0:
            raise ValueError("raw_bytes must be non-negative")
        return 16 + ((raw_bytes + 32767) // 32768) * 5 + raw_bytes

    def encode(self, src: HostBufferView) -> bytes:
        raise UnsupportedCapabilityError(
            "deflate-raw-v1 delegates to PR #6029 bindings"
        )

    decode = decode_into = encode  # type: ignore[assignment]


def _statuses(res: Any, count: int) -> list[int]:
    if isinstance(res, int):
        return [res] * count
    if isinstance(res, Sequence) and len(res) == count:
        return [int(x) for x in res]
    raise CompressionError(f"Unexpected Store put return: {type(res).__name__}")


def _fail(key: str, exc: Exception) -> BatchItemResult:
    return BatchItemResult(key=key, ok=False, error=clear_traceback(exc))


def _put_ok(key: str, rc: int, op: str) -> BatchItemResult:
    return BatchItemResult(
        key, rc == 0, error=None if rc == 0 else CompressionError(f"{op}: {rc}")
    )


def _read_ok(key: str, val: bytes | None, target: Any) -> BatchItemResult:
    if val is None:
        return BatchItemResult(key, True)
    if target is None:
        return BatchItemResult(key, True, val, len(val))
    try:
        mv = writable_bytes_view(target)
        if len(val) > mv.nbytes:
            raise CapacityExceededError(f"Decoded {len(val)} B > {mv.nbytes} B")
        mv[: len(val)] = val
        return BatchItemResult(key, True, bytes_read=len(val))
    except Exception as exc:
        return _fail(key, exc)


class HostStoreAdapter(StoreCompressionAdapter):
    def __init__(
        self,
        store,
        provider: HostCodecProvider | None = None,
        *,
        format_tag=None,
        slicer=None,
        deflate_backend="cpu",
    ):
        if provider is None:
            provider = HostDeflateProvider(backend=deflate_backend)
        super().__init__(store, provider, format_tag=format_tag, slicer=slicer)
        if self.capabilities.memory_domain != "host" or not self.is_self_framed:
            raise UnsupportedCapabilityError("self_framed requires host provider")
        self._native = self.capabilities.format_id == DEFLATE_RAW_FORMAT_ID
        self.deflate_backend = getattr(provider, "backend", deflate_backend)
        ensure_store_supports_codec(
            store, self.capabilities, require_native_deflate=self._native
        )

    def storage_key(self, logical_key: str) -> str:
        if self._native:
            return str(self.store.compressed_storage_key(logical_key))
        return format_storage_key(self.capabilities.format_id, logical_key)

    def key_for_part(
        self,
        logical_key: str,
        part: int | str,
        *,
        profile_tag: str | None = None,
    ) -> str:
        return self.storage_key(logical_key)

    @_admitted
    def batch_is_exist(
        self, keys: Sequence[str], *, parts: Sequence[int | str] = (0, 1)
    ) -> list[int]:
        if not keys:
            return []
        if not callable(getattr(self.store, "batch_is_exist", None)):
            raise UnsupportedCapabilityError("Store lacks batch_is_exist")
        return self._exists([self.storage_key(k) for k in keys])

    @_admitted
    def put_batch(
        self,
        keys: Sequence[str],
        values: Sequence[Any],
        *,
        tensor_specs: Sequence[TensorViewSpec | None] | None = None,
        replicate_config: Any = None,
        per_item_fallback: bool = True,
    ) -> list[BatchItemResult]:
        if len(keys) != len(values):
            raise ValueError("keys and values length must match")
        if not keys:
            return []
        planned = plan_host_views(
            values, capabilities=self.capabilities, tensor_specs=tensor_specs
        )
        select = _write_config(replicate_config, len(keys))
        if self._native:
            phys = list(keys)
            sizes = [v.byte_length for v in planned]
            batch, single = self.store.put_compressed_batch, self.store.put_compressed
        else:
            phys = [self.storage_key(k) for k in keys]
            encode = getattr(self.provider, "encode_batch", None)
            payloads = (
                list(encode(planned))
                if callable(encode)
                else [self.provider.encode(v) for v in planned]
            )
            sizes = [len(p) for p in payloads]
            batch = getattr(self.store, "put_batch", None) or getattr(
                self.store, "batch_put", None
            )
            single = getattr(self.store, "put", None)

        def submit(fn, k, v, indices):
            cfg = select(indices)
            if self._native:
                kwargs = {} if cfg is None else {"config": cfg}
                return fn(k, v, backend=self.deflate_backend, **kwargs)
            return fn(k, v) if cfg is None else fn(k, v, cfg)

        out: list[BatchItemResult] = []
        for s, e in self.slicer.iter_ranges(len(keys), sizes):
            indices = range(s, e)
            values_slice = (
                [v.snapshot_bytes() for v in planned[s:e]]
                if self._native
                else payloads[s:e]
            )
            if callable(batch):
                result = submit(batch, phys[s:e], values_slice, indices)
                # A scalar error may hide partial success. Only replay idempotent puts.
                if not (
                    per_item_fallback
                    and len(indices) > 1
                    and callable(single)
                    and isinstance(result, int)
                    and result
                ):
                    out.extend(
                        _put_ok(keys[i], rc, "Store put")
                        for i, rc in zip(indices, _statuses(result, e - s), strict=True)
                    )
                    continue
            for i, value in zip(indices, values_slice, strict=True):
                try:
                    rc = submit(single, phys[i], value, [i])
                    out.append(_put_ok(keys[i], int(rc), "Store put"))
                except Exception as exc:
                    out.append(_fail(keys[i], exc))
        return out

    @_admitted
    def get_batch(
        self,
        keys: Sequence[str],
        *,
        dsts: Sequence[Any] | None = None,
        max_output: int | None = None,
        tensor_specs: Sequence[TensorViewSpec | None] | None = None,
        strict: bool = False,
    ) -> tuple[BatchItemResult, ...]:
        """Only consume a destination on success. A late checksum error may modify it."""
        if (dsts is not None and len(dsts) != len(keys)) or (
            tensor_specs is not None and len(tensor_specs) != len(keys)
        ):
            raise ValueError("dsts and tensor_specs lengths must match keys")
        if not keys:
            return ()
        res = (
            self._get_native(keys, dsts, max_output)
            if self._native
            else self._get_host(keys, dsts, max_output, tensor_specs)
        )
        if strict and (bad := tuple(i for i, r in enumerate(res) if not r.ok)):
            raise PartialBatchError(
                f"Batch decode failed at {list(bad)}: {res[bad[0]].error}", res, bad
            )
        return res

    def _get_into(self, keys, dsts, limit):
        # The native API validates all keys before reading. Exclude invalid
        # entries so they cannot fail unrelated writes in the same batch.
        out = [None] * len(keys)
        indices, views = [], []
        for i, (key, dst) in enumerate(zip(keys, dsts, strict=True)):
            try:
                if not isinstance(key, str) or not key.encode():
                    raise ValueError("KV key must be nonempty")
                views.append(writable_bytes_view(dst))
                indices.append(i)
            except (ValueError, TypeError, BufferError) as exc:
                out[i] = _fail(key, exc)
        if not indices:
            return out
        # Keep the exports pinned until the native call releases the pointers.
        ptrs = [
            ctypes.addressof(ctypes.c_char.from_buffer(v)) if v.nbytes else 0
            for v in views
        ]
        caps = [min(limit, v.nbytes) for v in views]
        try:
            sizes = self.store.batch_get_compressed_into(
                [keys[i] for i in indices], ptrs, caps, backend=self.deflate_backend
            )
            if len(sizes) != len(indices):
                raise CompressionError("Native Store batch get length mismatch")
        except Exception as exc:
            # Never replay: a late checksum failure may have modified a buffer.
            for i in indices:
                out[i] = _fail(keys[i], exc)
            return out
        for i, n, cap in zip(indices, sizes, caps, strict=True):
            if n == _OBJECT_NOT_FOUND:
                out[i] = BatchItemResult(keys[i], True)
            elif 0 <= n <= cap:
                out[i] = BatchItemResult(keys[i], True, bytes_read=n)
            else:
                error = _DECODE_ERRORS.get(n, CompressionError)
                out[i] = _fail(keys[i], error(f"Store decode into: {n}"))
        return out

    def _get_native(self, keys, dsts, max_output) -> tuple[BatchItemResult, ...]:
        lim = (256 * 1024 * 1024) if max_output is None else int(max_output)
        out: list[BatchItemResult] = []
        for s, e in self.slicer.iter_ranges(len(keys)):
            sk = list(keys[s:e])
            sd = [None] * len(sk) if dsts is None else dsts[s:e]
            if (
                lim >= 0
                and all(t is not None for t in sd)
                and callable(getattr(self.store, "batch_get_compressed_into", None))
            ):
                out.extend(self._get_into(sk, sd, lim))
                continue
            try:
                vals = self.store.get_compressed_batch(
                    sk, max_output=lim, backend=self.deflate_backend
                )
                if len(vals) != len(sk):
                    raise CompressionError("Native Store batch get length mismatch")
                out.extend(
                    _read_ok(k, v, t) for k, v, t in zip(sk, vals, sd, strict=True)
                )
            except Exception as exc:
                for k, t in zip(sk, sd, strict=True):
                    if len(sk) == 1:
                        out.append(_fail(k, exc))
                    else:
                        try:
                            out.append(
                                _read_ok(
                                    k,
                                    self.store.get_compressed(
                                        k, max_output=lim, backend=self.deflate_backend
                                    ),
                                    t,
                                )
                            )
                        except Exception as iexc:
                            out.append(_fail(k, iexc))
        return tuple(out)

    def _dec_slice(self, sk, handles, off, dsts, max_output, specs):
        if len(handles) != len(sk):
            raise CompressionError("Store batch get length mismatch")
        prov: HostCodecProvider = self.provider  # type: ignore[assignment]
        dec_b = getattr(prov, "decode_into_batch", None)
        out: list[BatchItemResult | None] = [None] * len(sk)
        mvs, bpos, bfrm, bdst, bsp = [], [], [], [], []
        try:
            for i, key in enumerate(sk):
                h, handles[i] = handles[i], None
                try:
                    if h is None or (mv := memoryview(h)).nbytes == 0:
                        if h is not None:
                            mv.release()
                        out[i] = BatchItemResult(key, True)
                        continue
                    mvs.append(mv)
                    sp = None if specs is None else specs[off + i]
                    dst = None if dsts is None else dsts[off + i]
                    if dst is not None and self.capabilities.supports_decode_into:
                        # Validate per item before dispatching a native batch.
                        dst = writable_bytes_view(dst)
                        if max_output is not None:
                            if max_output < 0:
                                raise ValueError("max_output must be non-negative")
                            dst = dst[:max_output]
                        if callable(dec_b):
                            bpos.append(i)
                            bfrm.append(mv)
                            bdst.append(dst)
                            bsp.append(sp)
                        else:
                            out[i] = BatchItemResult(
                                key, True, bytes_read=prov.decode_into(mv, dst, spec=sp)
                            )
                    else:
                        out[i] = _read_ok(
                            key, prov.decode(mv, max_output=max_output, spec=sp), dst
                        )
                except Exception as exc:
                    out[i] = _fail(key, exc)
            if bpos and callable(dec_b):
                for i, (ok, n, err) in zip(
                    bpos, dec_b(bfrm, bdst, specs=bsp), strict=True
                ):
                    out[i] = (
                        BatchItemResult(sk[i], True, bytes_read=n)
                        if ok
                        else _fail(sk[i], err or CompressionError("decode failed"))
                    )
        finally:
            for mv in mvs:
                mv.release()
        return [r for r in out if r is not None]

    def _get_host(self, keys, dsts, max_output, specs) -> tuple[BatchItemResult, ...]:
        phys = [self.storage_key(k) for k in keys]
        gfn = (
            getattr(self.store, "batch_get_buffer", None)
            or getattr(self.store, "get_batch", None)
            or getattr(self.store, "batch_get", None)
        )
        assert callable(gfn)
        ranges = list(self.slicer.iter_ranges(len(keys)))
        if len(ranges) == 1:
            s, e = ranges[0]
            return tuple(
                self._dec_slice(
                    keys[s:e], list(gfn(phys[s:e])), s, dsts, max_output, specs
                )
            )
        ex, out = self._io_pool(), []
        pend: Future[list[Any]] | None = ex.submit(
            lambda r=ranges[0]: list(gfn(phys[r[0] : r[1]]))
        )
        try:
            for i, (s, e) in enumerate(ranges):
                hs = pend.result()  # type: ignore[union-attr]
                pend = (
                    ex.submit(lambda r=ranges[i + 1]: list(gfn(phys[r[0] : r[1]])))
                    if i + 1 < len(ranges)
                    else None
                )
                out.extend(self._dec_slice(keys[s:e], hs, s, dsts, max_output, specs))
        finally:
            _drain(pend)
        return tuple(out)
