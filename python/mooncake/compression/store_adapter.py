"""Store compression adapter: self_framed host and manifest_split device paths."""

from __future__ import annotations

from collections.abc import Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import ctypes
import os
import threading
from typing import Any

from .contracts import (
    BufferSpan,
    CodecCapabilities,
    HostBufferView,
    HostCodecProvider,
    PagedKVCodecProvider,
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
    QuarantinedSlotError,
    UnsupportedCapabilityError,
    clear_traceback,
)
from .formats import (
    DEFLATE_RAW_FORMAT_ID,
    MANIFEST_HEADER_BYTES,
    StoreManifest,
    format_partition_key,
    format_storage_key,
    normalize_component,
)
from .slots import BatchSlicer, BoundedSlotPool

_NATIVE_API = (
    "put_compressed",
    "get_compressed",
    "put_compressed_batch",
    "get_compressed_batch",
    "compressed_storage_key",
)


def _has(obj: Any, *names: str) -> bool:
    return all(callable(getattr(obj, n, None)) for n in names)


def ensure_store_supports_codec(
    store: Any, caps: CodecCapabilities, *, require_native_deflate: bool = False
) -> None:
    backend = os.environ.get("MOONCAKE_STORE_BACKEND", "cpp")
    if not caps.supports_path("store"):
        raise UnsupportedCapabilityError(f"{caps.format_id!r} does not support Store")
    has_native = _has(store, *_NATIVE_API)
    if require_native_deflate and not has_native:
        raise UnsupportedCapabilityError(
            f"Native #6029 APIs unavailable ({backend!r}); refusing silent fallback"
        )
    if caps.wire_framing == "manifest_split":
        if not _has(
            store, "batch_put_from_multi_buffers", "batch_get_into_multi_buffers"
        ):
            raise UnsupportedCapabilityError("manifest_split needs multi-buffer APIs")
        return
    if has_native:
        return
    has_p = any(
        callable(getattr(store, n, None)) for n in ("put_batch", "batch_put", "put")
    )
    has_g = any(
        callable(getattr(store, n, None))
        for n in ("batch_get_buffer", "get_batch", "batch_get")
    )
    if not (has_p and has_g):
        raise UnsupportedCapabilityError(
            f"Store {type(store).__name__} lacks batch I/O"
        )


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
            view = HostBufferView(view.data, nbytes=view.nbytes, writable=view.writable)
        out.append(view)
    return tuple(out)


class HostDeflateProvider:
    """Thin descriptor delegating ``deflate-raw-v1`` (MCKD v1) to PR #6029."""

    capabilities = CodecCapabilities(
        DEFLATE_RAW_FORMAT_ID, frozenset({"store"}), "host", "raw_bytes", "self_framed"
    )

    def __init__(self, *, level: int = 1, backend: str = "cpu") -> None:
        if backend not in ("cpu", "qat"):
            raise ValueError(f"Unsupported deflate backend: {backend!r}")
        self.level, self.backend = int(level), backend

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


def _span(buf: bytearray) -> BufferSpan:
    return ctypes.addressof((ctypes.c_uint8 * len(buf)).from_buffer(buf)), len(buf)


def _sync_all(evs: list[tuple[int, Any]], paged: Any) -> None:
    while evs:
        sid, ev = evs.pop(0)
        if ev is not None and hasattr(ev, "synchronize"):
            ev.synchronize()
        else:
            paged.synchronize_slot(sid)


def _drain(fut: Future[Any] | None) -> None:
    if fut is not None:
        try:
            fut.result()
        except BaseException:
            pass


class StoreCompressionAdapter:
    """Unified Store adapter with bounded slots, alternates, and wave overlap."""

    def __init__(
        self,
        store: Any,
        provider: HostCodecProvider | PagedKVCodecProvider | None = None,
        *,
        format_tag: str | None = None,
        slicer: BatchSlicer | None = None,
        deflate_backend: str = "cpu",
    ) -> None:
        self.store = store
        self.provider: HostCodecProvider | PagedKVCodecProvider = (
            provider
            if provider is not None
            else HostDeflateProvider(backend=deflate_backend)
        )
        self.capabilities = self.provider.capabilities
        self.slicer = slicer if slicer is not None else BatchSlicer()
        self._format_tag = format_tag or self.capabilities.format_id
        self.deflate_backend = getattr(self.provider, "backend", deflate_backend)
        self._native = self.capabilities.format_id == DEFLATE_RAW_FORMAT_ID
        self._slot_pool: BoundedSlotPool | None = None
        self._header_arena = bytearray()
        self._hdr_addr: int | None = None
        self._io_exec: ThreadPoolExecutor | None = None
        self._closed = False
        self._lock = threading.RLock()
        if self.is_self_framed and self.capabilities.memory_domain != "host":
            raise UnsupportedCapabilityError("self_framed requires host provider")
        ensure_store_supports_codec(
            store, self.capabilities, require_native_deflate=self._native
        )
        if not self.is_self_framed:
            self._slot_pool = BoundedSlotPool(int(self.provider.slot_count()))  # type: ignore[union-attr]
            self._header_arena = bytearray(
                MANIFEST_HEADER_BYTES * self.slicer.max_items
            )

    @property
    def is_self_framed(self) -> bool:
        return self.capabilities.wire_framing == "self_framed"

    def _io_pool(self) -> ThreadPoolExecutor:
        if self._io_exec is None:
            self._io_exec = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="mc-io"
            )
        return self._io_exec

    def storage_key(self, logical_key: str) -> str:
        if self._native:
            return str(self.store.compressed_storage_key(logical_key))
        return format_storage_key(self.capabilities.format_id, logical_key)

    def key_for_part(
        self,
        logical_key: str,
        part: int | str,
        *,
        manifest: bool = False,
        profile_tag: str | None = None,
    ) -> str:
        if self.is_self_framed:
            return self.storage_key(logical_key)
        if profile_tag is None:
            wp = getattr(self.provider, "wire_profile", None)
            if not isinstance(wp, str) or len(wp) != 64:
                raise CompressionError(
                    "manifest_split requires 64-char hex wire_profile"
                )
            profile_tag = wp[:16]
        return format_partition_key(
            self._format_tag,
            logical_key,
            profile_tag=profile_tag,
            part=part,
            manifest=manifest,
        )

    def register_header_buffers(self) -> list[BufferSpan]:
        if self.is_self_framed or self._hdr_addr is not None:
            return []
        addr, size = _span(self._header_arena)
        reg = getattr(self.store, "register_buffer", None)
        if callable(reg):
            rc = int(reg(addr, size))
            if rc != 0:
                raise CompressionError(f"register_buffer failed: {rc}")
            self._hdr_addr = addr
        return [(addr, size)]

    def unregister_header_buffers(self) -> None:
        addr, self._hdr_addr = self._hdr_addr, None
        unreg = getattr(self.store, "unregister_buffer", None)
        if addr is not None and callable(unreg):
            unreg(addr)

    def batch_is_exist(
        self, keys: Sequence[str], *, parts: Sequence[int | str] = (0, 1)
    ) -> list[int]:
        if not keys:
            return []
        if not callable(getattr(self.store, "batch_is_exist", None)):
            raise UnsupportedCapabilityError("Store lacks batch_is_exist")
        if self.is_self_framed:
            objs, stride = [self.storage_key(k) for k in keys], 1
        elif parts:
            objs = [
                self.key_for_part(k, p, manifest=m)
                for k in keys
                for p in parts
                for m in (False, True)
            ]
            stride = 2 * len(parts)
        else:
            raise ValueError("Paged operations require at least one component")
        raw: list[int] = []
        for s, e in self.slicer.iter_ranges(len(objs)):
            res = self.store.batch_is_exist(objs[s:e])
            if len(res) != e - s:
                raise CompressionError("Store batch_is_exist length mismatch")
            raw.extend(int(v) for v in res)
        if stride == 1:
            return raw
        return [
            next(
                (c for c in raw[i : i + stride] if c < 0),
                int(all(c == 1 for c in raw[i : i + stride])),
            )
            for i in range(0, len(raw), stride)
        ]

    def put_batch(
        self,
        keys: Sequence[str],
        values: Sequence[Any],
        *,
        tensor_specs: Sequence[TensorViewSpec | None] | None = None,
        replicate_config: Any = None,
        per_item_fallback: bool = True,
    ) -> list[BatchItemResult]:
        if not self.is_self_framed:
            raise UnsupportedCapabilityError("put_batch requires self_framed")
        if len(keys) != len(values):
            raise ValueError("keys and values length must match")
        if not keys:
            return []
        planned = plan_host_views(
            values, capabilities=self.capabilities, tensor_specs=tensor_specs
        )
        out: list[BatchItemResult] = []
        if self._native:
            kw: dict[str, Any] = {"backend": self.deflate_backend}
            if replicate_config is not None:
                kw["config"] = replicate_config
            for s, e in self.slicer.iter_ranges(
                len(keys), [v.byte_length for v in planned]
            ):
                sk = list(keys[s:e])
                cs = _statuses(
                    self.store.put_compressed_batch(
                        sk, [v.snapshot_bytes() for v in planned[s:e]], **kw
                    ),
                    len(sk),
                )
                out.extend(
                    _put_ok(k, c, "put_compressed_batch")
                    for k, c in zip(sk, cs, strict=True)
                )
            return out
        prov: HostCodecProvider = self.provider  # type: ignore[assignment]
        eb = getattr(prov, "encode_batch", None)
        payloads = (
            list(eb(planned)) if callable(eb) else [prov.encode(v) for v in planned]
        )
        phys = [self.storage_key(k) for k in keys]
        pb = getattr(self.store, "put_batch", None) or getattr(
            self.store, "batch_put", None
        )
        p1 = getattr(self.store, "put", None)
        cfg = () if replicate_config is None else (replicate_config,)
        for s, e in self.slicer.iter_ranges(len(keys), [len(p) for p in payloads]):
            sk, sp, sv = keys[s:e], phys[s:e], payloads[s:e]
            cs = (
                _statuses(pb(sp, sv, *cfg), len(sk))
                if callable(pb)
                else [int(p1(pk, pv, *cfg)) for pk, pv in zip(sp, sv)]
            )
            if per_item_fallback and len(sk) > 1 and any(cs) and callable(p1):
                for k, pk, pv in zip(sk, sp, sv, strict=True):
                    try:
                        out.append(_put_ok(k, int(p1(pk, pv, *cfg)), "put"))
                    except Exception as exc:
                        out.append(_fail(k, exc))
            else:
                out.extend(
                    _put_ok(k, c, "Store put") for k, c in zip(sk, cs, strict=True)
                )
        return out

    def get_batch(
        self,
        keys: Sequence[str],
        *,
        dsts: Sequence[Any] | None = None,
        max_output: int | None = None,
        tensor_specs: Sequence[TensorViewSpec | None] | None = None,
        strict: bool = False,
    ) -> tuple[BatchItemResult, ...]:
        if not self.is_self_framed:
            raise UnsupportedCapabilityError("get_batch requires self_framed")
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

    def _get_native(self, keys, dsts, max_output) -> tuple[BatchItemResult, ...]:
        lim = (256 * 1024 * 1024) if max_output is None else int(max_output)
        out: list[BatchItemResult] = []
        for s, e in self.slicer.iter_ranges(len(keys)):
            sk = list(keys[s:e])
            sd = [None] * len(sk) if dsts is None else dsts[s:e]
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

    def _paged_ok(self, keys, blocks, valid, parts):
        if self._slot_pool is None:
            raise UnsupportedCapabilityError("Paged ops require manifest_split")
        if self._closed:
            raise RuntimeError("Compression adapter is closed")
        if not (len(keys) == len(blocks) == len(valid)) or not parts:
            raise ValueError("Invalid paged batch dimensions or empty parts")
        return self._slot_pool, self.provider

    def _hdr_span(self, j: int) -> BufferSpan:
        base, _ = _span(self._header_arena)
        return base + j * MANIFEST_HEADER_BYTES, MANIFEST_HEADER_BYTES

    def _buf_batches(self, op, keys, spans, *args):
        sizes = [[n for _, n in obj] for obj in spans]
        for s, e in self.slicer.iter_ranges(len(keys), [sum(x) for x in sizes]):
            res = op(
                keys[s:e],
                [[a for a, _ in obj] for obj in spans[s:e]],
                sizes[s:e],
                *args,
            )
            if len(res) != e - s:
                raise CompressionError("Unexpected multi-buffer result length")
            yield from res

    @contextmanager
    def _lease(self, count: int, pool: BoundedSlotPool, paged: Any):
        with ExitStack() as st:
            yield [
                st.enter_context(
                    pool.lease(timeout=60.0, on_error_drain=paged.synchronize_slot)
                )
                for _ in range(count)
            ]

    def put_paged_blocks(
        self,
        keys: Sequence[str],
        block_ids_by_group: Sequence[list[list[int]]],
        *,
        valid_tokens_by_group: Sequence[dict[int, int]],
        parts: Sequence[int | str] = (0, 1),
        replicate_config: Any = None,
    ) -> tuple[list[int], int]:
        cfg = () if replicate_config is None else (replicate_config,)
        with self._lock:
            pool, paged = self._paged_ok(
                keys, block_ids_by_group, valid_tokens_by_group, parts
            )
            st, total = [0] * len(keys), 0
            w = min(
                pool.slot_count - len(pool.quarantined_slots()), self.slicer.max_items
            )
            if keys and w <= 0:
                raise QuarantinedSlotError("All compression slots are quarantined")
            for begin in range(0, len(keys), w or 1):
                idxs = list(range(begin, min(begin + w, len(keys))))
                with self._lease(len(idxs), pool, paged) as sids:
                    for part in parts:
                        act = [
                            (i, sid)
                            for i, sid in zip(idxs, sids, strict=True)
                            if st[i] == 0
                        ]
                        if not act:
                            continue
                        objs, sps = [], []
                        for j, (i, sid) in enumerate(act):
                            enc = paged.compress(
                                paged.plan_chunk(
                                    sid,
                                    block_ids_by_group[i],
                                    part,
                                    valid_tokens_by_group[i],
                                )
                            )
                            if getattr(enc, "event", None) is not None and hasattr(
                                enc.event, "synchronize"
                            ):
                                enc.event.synchronize()
                            if len(enc.descriptor) != MANIFEST_HEADER_BYTES:
                                raise FormatMismatchError(
                                    f"Expected {MANIFEST_HEADER_BYTES} B hdr"
                                )
                            o = j * MANIFEST_HEADER_BYTES
                            self._header_arena[o : o + MANIFEST_HEADER_BYTES] = (
                                enc.descriptor
                            )
                            objs.extend(
                                (
                                    self.key_for_part(keys[i], part),
                                    self.key_for_part(keys[i], part, manifest=True),
                                )
                            )
                            sps.extend(
                                (
                                    [(a, n) for a, n in enc.buffers if n > 0],
                                    [self._hdr_span(j)],
                                )
                            )
                        rcs = list(
                            self._buf_batches(
                                self.store.batch_put_from_multi_buffers, objs, sps, *cfg
                            )
                        )
                        for j, (i, _) in enumerate(act):
                            st[i] = min(0, *rcs[2 * j : 2 * j + 2])
                        total += sum(
                            sum(n for _, n in sp)
                            for sp, rc in zip(sps, rcs, strict=True)
                            if rc >= 0
                        )
            return st, total

    def _probe_manifests(self, keys, targets, tag, accepted):
        objs = [
            self.key_for_part(keys[i], p, manifest=True, profile_tag=tag)
            for i, p in targets
        ]
        found, miss, total = {}, [], 0
        for s, e in self.slicer.iter_ranges(
            len(objs), [MANIFEST_HEADER_BYTES] * len(objs)
        ):
            sps = [[self._hdr_span(j)] for j in range(e - s)]
            for j, rc in enumerate(
                self._buf_batches(
                    self.store.batch_get_into_multi_buffers, objs[s:e], sps
                )
            ):
                i, part = targets[s + j]
                if rc != MANIFEST_HEADER_BYTES:
                    miss.append((i, part, min(-1, rc)))
                    continue
                total += rc
                try:
                    o = j * MANIFEST_HEADER_BYTES
                    desc = bytes(self._header_arena[o : o + MANIFEST_HEADER_BYTES])
                    m = StoreManifest.from_bytes(desc)
                    cid, _ = normalize_component(part)
                    if (
                        cid >= 0 and m.component_id != cid
                    ) or m.profile not in accepted:
                        raise FormatMismatchError(
                            f"Manifest mismatch: {keys[i]}:{part}"
                        )
                    found[i, part] = (m, desc, tag)
                except (CompressionError, ValueError):
                    miss.append((i, part, -1))
        return found, miss, total

    def _wave_io(self, keys, chunk, sids, part, manifests, st, paged):
        items, fk, fs = [], [], []
        for i, sid in zip(chunk, sids):
            if st[i] != 0:
                continue
            m, desc, tag = manifests[i, part]
            bufs = paged.slot_buffers(sid)
            if len(m.lengths) != len(bufs) or any(
                n > c or (n and not a) for (a, c), n in zip(bufs, m.lengths)
            ):
                st[i] = -1
                continue
            sp = [(a, n) for (a, _), n in zip(bufs, m.lengths, strict=True) if n]
            items.append((i, sid, m, desc, sp))
            if sp:
                fk.append(self.key_for_part(keys[i], part, profile_tag=tag))
                fs.append(sp)
        return items, fk, fs

    def _launch(self, items, res, blocks, valid, part, st, paged):
        total, pos = 0, 0
        for it in items:
            if it[-1]:
                rc, pos = res[pos], pos + 1
                exp = sum(n for _, n in it[-1])
                total += rc if rc == exp else 0
                if rc != exp:
                    st[it[0]] = min(-1, rc)
        return total, [
            (
                sid,
                paged.decompress(
                    paged.plan_chunk(sid, blocks[i], part, valid[i]),
                    m.lengths,
                    d,
                    synchronize=False,
                ),
            )
            for i, sid, m, d, _ in items
            if st[i] == 0
        ]

    def get_paged_blocks(
        self,
        keys: Sequence[str],
        block_ids_by_group: Sequence[list[list[int]]],
        *,
        valid_tokens_by_group: Sequence[dict[int, int]],
        parts: Sequence[int | str] = (0, 1),
    ) -> tuple[list[int], int]:
        with self._lock:
            pool, paged = self._paged_ok(
                keys, block_ids_by_group, valid_tokens_by_group, parts
            )
            prim = paged.wire_profile
            alts = tuple(
                a
                for a in getattr(paged, "alternatives", ())
                if isinstance(a, str) and len(a) == 64 and a != prim
            )
            accepted = (bytes.fromhex(prim), *(bytes.fromhex(a) for a in alts))
            st, total = [0] * len(keys), 0
            mw = max(
                1,
                min(
                    self.slicer.max_items,
                    max(1, self.slicer.max_bytes // MANIFEST_HEADER_BYTES),
                )
                // len(parts),
            )
            for begin in range(0, len(keys), mw):
                idxs = list(range(begin, min(begin + mw, len(keys))))
                manifests, miss, read = self._probe_manifests(
                    keys, [(i, p) for i in idxs for p in parts], prim[:16], accepted
                )
                total += read
                for alt in alts:
                    if not miss:
                        break
                    af, miss, ar = self._probe_manifests(
                        keys, [(i, p) for i, p, _ in miss], alt[:16], accepted
                    )
                    manifests.update(af)
                    total += ar
                for i, _, rc in miss:
                    st[i] = min(-1, rc)
                ready = [i for i in idxs if st[i] == 0]
                if not ready:
                    continue
                avail = min(
                    pool.slot_count - len(pool.quarantined_slots()),
                    self.slicer.max_items,
                )
                if avail <= 0:
                    raise QuarantinedSlotError("All compression slots are quarantined")
                pipe = avail >= 2 and (len(ready) > 1 or len(parts) > 1)
                bw = (avail // 2) if pipe else avail
                tasks = [
                    (ready[p : p + bw], part)
                    for p in range(0, len(ready), bw)
                    for part in parts
                ]
                lease_n = (2 * bw) if (pipe and len(tasks) > 1) else min(avail, bw)
                with self._lease(lease_n, pool, paged) as sids:
                    if lease_n <= bw or len(tasks) == 1:
                        for ch, part in tasks:
                            it, fk, fs = self._wave_io(
                                keys, ch, sids, part, manifests, st, paged
                            )
                            res = (
                                list(
                                    self._buf_batches(
                                        self.store.batch_get_into_multi_buffers, fk, fs
                                    )
                                )
                                if fk
                                else []
                            )
                            rb, evs = self._launch(
                                it,
                                res,
                                block_ids_by_group,
                                valid_tokens_by_group,
                                part,
                                st,
                                paged,
                            )
                            total += rb
                            _sync_all(evs, paged)
                        continue
                    banks, ex, pevs = (
                        (sids[:bw], sids[bw : 2 * bw]),
                        self._io_pool(),
                        [[], []],
                    )

                    def _sub(ti: int):
                        ch, pt = tasks[ti]
                        it, fk, fs = self._wave_io(
                            keys, ch, banks[ti & 1], pt, manifests, st, paged
                        )
                        return it, ex.submit(
                            lambda k=fk, sp=fs: list(
                                self._buf_batches(
                                    self.store.batch_get_into_multi_buffers, k, sp
                                )
                            )
                        ) if fk else None

                    cit, cfut = _sub(0)
                    try:
                        for ti, (_, part) in enumerate(tasks):
                            b = ti & 1
                            res = cfut.result() if cfut is not None else []
                            cfut = None
                            if ti + 1 < len(tasks):
                                _sync_all(pevs[b ^ 1], paged)
                                nit, nfut = _sub(ti + 1)
                            else:
                                nit, nfut = [], None
                            rb, evs = self._launch(
                                cit,
                                res,
                                block_ids_by_group,
                                valid_tokens_by_group,
                                part,
                                st,
                                paged,
                            )
                            total += rb
                            pevs[b], cit, cfut = evs, nit, nfut
                    finally:
                        _drain(cfut)
                        for evs in pevs:
                            _sync_all(evs, paged)
            return st, total

    def close(self, *, drain_timeout: float = 30.0) -> None:
        if not self._lock.acquire(timeout=max(0.0, drain_timeout)):
            raise TimeoutError("Timed out waiting for paged Store I/O to finish")
        try:
            if self._closed:
                return
            try:
                if self._io_exec is not None:
                    self._io_exec.shutdown(wait=True)
                    self._io_exec = None
                if self._slot_pool is not None:
                    self._slot_pool.begin_close(drain_timeout=drain_timeout)
                self.unregister_header_buffers()
                if hasattr(self.provider, "shutdown"):
                    self.provider.shutdown()
            finally:
                self._closed = True
        finally:
            self._lock.release()
