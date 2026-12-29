"""Store compression adapter: self_framed host and manifest_inline device paths."""

from __future__ import annotations

import os
import threading
from concurrent.futures import Future, ThreadPoolExecutor
from copy import copy
from functools import wraps
from typing import Any

from .contracts import CodecCapabilities
from .errors import CompressionError, UnsupportedCapabilityError
from .slots import BatchSlicer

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
    if caps.wire_framing == "manifest_inline":
        if not _has(
            store,
            "batch_put_from_multi_buffers",
            "batch_get_into_multi_buffers",
            "get_into_ranges",
        ):
            raise UnsupportedCapabilityError(
                "manifest_inline needs multi-buffer I/O and get_into_ranges"
            )
        return
    if require_native_deflate:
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


def _write_config(config, count):
    """Project logical per-key hints onto physical writes, including retries."""
    fields = (
        "group_ids",
        "session_ids",
        "prefix_positions",
        "kv_cache_kinds",
        "residency_affinity_ids",
        "per_key_preferred_hca_names",
    )
    hints = {}
    for name in fields:
        values = getattr(config, name, None)
        if values is not None:
            if len(values) != count:
                raise ValueError(f"{name} length must match keys")
            hints[name] = values

    def select(indices):
        if not hints or indices == range(count):
            return config
        try:
            result = copy(config)
        except TypeError:
            # Nanobind exposes writable properties but no copy constructor.
            result = type(config)()
            for name, prop in vars(type(config)).items():
                if isinstance(prop, property) and prop.fset and name not in hints:
                    setattr(result, name, getattr(config, name))
        for name, values in hints.items():
            setattr(result, name, [values[i] for i in indices])
        return result

    return select


def _drain(fut: Future[Any] | None) -> None:
    # An interrupted wait is not proof that the worker stopped writing.
    interrupted = None
    while fut is not None and not fut.done():
        try:
            fut.exception()  # Wait without re-raising an earlier worker failure.
        except BaseException as exc:
            if not fut.cancelled():
                interrupted = exc
    if interrupted is not None:
        raise interrupted


def _admitted(fn):
    @wraps(fn)
    def call(self, *args, **kwargs):
        with self._idle:
            if self._state != "open":
                raise RuntimeError(f"Compression adapter is {self._state}")
            self._active += 1
        try:
            return fn(self, *args, **kwargs)
        finally:
            with self._idle:
                self._active -= 1
                if not self._active:
                    self._idle.notify_all()

    return call


class StoreCompressionAdapter:
    """Select a Store adapter once, based on the provider's wire framing."""

    def __new__(cls, store, provider=None, **kwargs):
        if cls is StoreCompressionAdapter:
            if provider is None or provider.capabilities.wire_framing == "self_framed":
                from .host_adapter import HostStoreAdapter

                cls = HostStoreAdapter
            else:
                from .paged_adapter import PagedStoreAdapter

                cls = PagedStoreAdapter
        return super().__new__(cls)

    def __init__(self, store, provider, *, slicer=None, format_tag=None):
        self.store = store
        self.provider = provider
        self.capabilities = provider.capabilities
        self.slicer = slicer if slicer is not None else BatchSlicer()
        self._format_tag = format_tag or self.capabilities.format_id
        self._io_exec: ThreadPoolExecutor | None = None
        self._idle = threading.Condition()
        self._active = 0
        self._state = "open"
        self._cleanup = []
        if hasattr(provider, "shutdown"):
            self._cleanup.append(provider.shutdown)

    @property
    def is_self_framed(self) -> bool:
        return self.capabilities.wire_framing == "self_framed"

    def _io_pool(self) -> ThreadPoolExecutor:
        with self._idle:
            if self._io_exec is None:
                self._io_exec = ThreadPoolExecutor(
                    max_workers=1, thread_name_prefix="mc-io"
                )
                self._cleanup.insert(0, self._io_exec.shutdown)
            return self._io_exec

    def _exists(self, objs):
        raw = []
        for s, e in self.slicer.iter_ranges(len(objs)):
            res = self.store.batch_is_exist(objs[s:e])
            if len(res) != e - s:
                raise CompressionError("Store batch_is_exist length mismatch")
            raw.extend(int(v) for v in res)
        return raw

    def close(self, *, drain_timeout: float = 30.0) -> None:
        with self._idle:
            if self._state in ("open", "registering"):
                self._state = "draining"
            if not self._idle.wait_for(
                lambda: not self._active and self._state != "closing",
                timeout=drain_timeout,
            ):
                raise TimeoutError("Timed out waiting for Store operations to finish")
            if self._state == "closed":
                return
            self._state = "closing"
            self._drain_timeout = drain_timeout
        errors = []
        try:
            for cleanup in self._cleanup.copy():
                try:
                    cleanup()
                except Exception as exc:
                    errors.append(exc)
                else:
                    self._cleanup.remove(cleanup)
        finally:
            with self._idle:
                # Successful steps are never repeated, even after a partial failure.
                self._state = "draining" if self._cleanup else "closed"
                self._idle.notify_all()
        if errors:
            raise CompressionError(
                "Store cleanup failed: " + "; ".join(map(str, errors))
            ) from errors[0]
