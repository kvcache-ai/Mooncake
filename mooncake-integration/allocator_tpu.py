# Copyright 2026 KVCache.AI
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Allocate synthetic addresses for PyTorch or JAX TPU buffers in Mooncake TENT.

TENT's TPU adapter, ``libmooncake_tpu_pjrt.so``, delegates device copies to a
*TPU buffer provider* built with the ML framework, such as tpu-sync's PyTorch
(default) or JAX provider. See ``tent/include/tent/platform/tpu_buffer_provider.h``
for the C contract.

A Python provider object exposes two things:

* ``library_path() -> str``: path of the shared library exporting
  ``mc_tpu_buffer_provider_get``.
* ``export_shards(array) -> list[int]``: one provider handle per addressable
  shard of ``array`` (a 1-element list for a single-device torch tensor).
  Ownership of the handles passes to Mooncake.

Typical use, in the process that owns the tensors/arrays (requires Mooncake
built with ``-DUSE_TENT=ON -DUSE_TPU=ON``)::

    import os
    from mooncake import allocator_tpu

    # Before creating the engine, which reads the TPU topology only once.
    # Defaults to tpu-sync's PyTorch provider; pass framework="jax" for JAX.
    shards = allocator_tpu.prepare(kv_caches)

    os.environ["MC_USE_TENT"] = "1"
    from mooncake.engine import TransferEngine
    engine = TransferEngine()
    engine.initialize(...)

    allocator_tpu.register_with_engine(engine, shards)
"""

import ctypes
import dataclasses
import importlib
import os
import threading
from typing import Any, Iterator, List, Optional, Sequence, Union

# Environment variable TENT's TpuPjrtShim reads to locate the adapter.
ADAPTER_LIB_ENV = "MC_TPU_PJRT_LIB"
ADAPTER_LIB_NAME = "libmooncake_tpu_pjrt.so"

# Framework selector for tpu-sync's default Mooncake provider.
DEFAULT_FRAMEWORK = "torch"
FRAMEWORK_ENV = "MC_TPU_FRAMEWORK"
_PROVIDER_MODULES = {
    "torch": "tpu_sync.solutions.mooncake.torch.mooncake_provider",
    "jax": "tpu_sync.solutions.mooncake.jax.mooncake_provider",
}


@dataclasses.dataclass(frozen=True)
class TpuShard:
    """One registered device buffer, e.g. one addressable shard of an array."""

    fake_addr: int  # Address to register with the TransferEngine. Never deref.
    size: int  # Bytes of the buffer's on-device representation.
    device: int  # Local device ordinal; TENT records it as "tpu:<device>".


def default_adapter_path() -> str:
    """The adapter shipped in the mooncake package (USE_TPU builds)."""
    return os.path.join(os.path.dirname(os.path.abspath(__file__)), ADAPTER_LIB_NAME)


def _has_path_sep(path: str) -> bool:
    return os.sep in path or (bool(os.altsep) and os.altsep in path)


def _normalize_adapter_path(path: str) -> str:
    """Keep bare library names unprefixed so dlopen searches LD_LIBRARY_PATH."""
    return os.path.abspath(path) if _has_path_sep(path) else path


def _canonical_adapter_id(path: str) -> str:
    """Resolve symlinks for filesystem paths while leaving bare names intact."""
    return os.path.realpath(path) if _has_path_sep(path) else path


def _load_adapter(path: str) -> ctypes.CDLL:
    lib = ctypes.CDLL(path)
    lib.mc_tpu_adapter_load_provider.argtypes = [ctypes.c_char_p]
    lib.mc_tpu_adapter_load_provider.restype = ctypes.c_int
    lib.mc_tpu_adapter_register.argtypes = [
        ctypes.c_uint64,
        ctypes.POINTER(ctypes.c_uint64),
        ctypes.POINTER(ctypes.c_uint64),
        ctypes.POINTER(ctypes.c_int),
    ]
    lib.mc_tpu_adapter_register.restype = ctypes.c_int
    lib.mc_tpu_adapter_unregister.argtypes = [ctypes.c_uint64]
    lib.mc_tpu_adapter_unregister.restype = ctypes.c_int
    lib.mc_tpu_adapter_release_buffer.argtypes = [ctypes.c_uint64]
    lib.mc_tpu_adapter_release_buffer.restype = ctypes.c_int
    return lib


class TpuAdapter:
    """Thin wrapper over the adapter's control API (tpu_pjrt_adapter.h)."""

    def __init__(self, path: Optional[str] = None):
        self.path = _normalize_adapter_path(path or default_adapter_path())
        self._lib = _load_adapter(self.path)

    def load_provider(self, provider_path: str) -> None:
        if self._lib.mc_tpu_adapter_load_provider(provider_path.encode()) != 0:
            raise RuntimeError(
                f"Mooncake TPU adapter could not bind buffer provider "
                f"{provider_path!r}; see stderr for details"
            )

    def register(self, handle: int) -> TpuShard:
        """Registers a provider handle. The adapter owns it from now on."""
        fake_addr = ctypes.c_uint64()
        size = ctypes.c_uint64()
        device = ctypes.c_int()
        try:
            rc = self._lib.mc_tpu_adapter_register(
                handle,
                ctypes.byref(fake_addr),
                ctypes.byref(size),
                ctypes.byref(device),
            )
            if rc != 0:
                raise RuntimeError(
                    f"Mooncake TPU adapter could not register buffer handle {handle}; "
                    "see stderr for details"
                )
            shard = TpuShard(fake_addr.value, size.value, device.value)
            with _adapter_lock:
                _live_shards[shard.fake_addr] = shard
            return shard
        except BaseException:
            # ctypes can deliver an interrupt after the adapter wrote the address
            # but before prepare() received the shard to include in its rollback.
            if fake_addr.value:
                self.unregister(fake_addr.value)
            raise

    def unregister(
        self, fake_addr: int, *, expected: Optional[TpuShard] = None
    ) -> None:
        # Claim the registration before releasing the GIL in the native call.
        # mmap can recycle the address for a shard with identical size and device.
        claimed = None
        try:
            with _adapter_lock:
                if expected is not None and _live_shards.get(fake_addr) is not expected:
                    raise ValueError(f"stale or unknown TPU shard at {fake_addr:#x}")
                claimed = _live_shards.pop(fake_addr, None)
            if self._lib.mc_tpu_adapter_unregister(fake_addr) != 0:
                raise ValueError(f"unknown TPU fake address {fake_addr:#x}")
        except BaseException:
            if claimed is not None:
                # Allow retry without replacing a newer registration at this address.
                with _adapter_lock:
                    _live_shards.setdefault(fake_addr, claimed)
            raise

    def release_buffer(self, handle: int) -> None:
        self._lib.mc_tpu_adapter_release_buffer(handle)


_adapter: Optional[TpuAdapter] = None
_adapter_lock = threading.Lock()
# Wrappers for the same shared library use one registry, guarded by _adapter_lock.
_live_shards: dict[int, TpuShard] = {}


def _validate_adapter_path_locked(path: str) -> None:
    """Validates ``path`` against the loaded adapter and ``MC_TPU_PJRT_LIB``.

    Caller must hold ``_adapter_lock``.
    """
    if _adapter is not None and _canonical_adapter_id(path) != _canonical_adapter_id(
        _adapter.path
    ):
        raise RuntimeError(f"the TPU adapter is already loaded from {_adapter.path!r}")
    configured = os.environ.get(ADAPTER_LIB_ENV)
    if configured and _canonical_adapter_id(configured) != _canonical_adapter_id(path):
        raise RuntimeError(
            f"{ADAPTER_LIB_ENV} is {configured!r} but the requested adapter "
            f"is {path!r}; TENT must load the same library."
        )


def _bind_adapter(adapter: TpuAdapter) -> None:
    """Validates ``MC_TPU_PJRT_LIB`` and binds ``adapter`` for TENT."""
    global _adapter
    with _adapter_lock:
        _validate_adapter_path_locked(adapter.path)
        if _adapter is None:
            _adapter = adapter
        os.environ[ADAPTER_LIB_ENV] = _adapter.path


def get_adapter(path: Optional[str] = None) -> TpuAdapter:
    """Loads the adapter once per process and points TENT at the same file.

    Raises if MC_TPU_PJRT_LIB already names a different file, since TENT would
    then not see the buffers registered here.
    """
    global _adapter
    with _adapter_lock:
        if _adapter is None:
            candidate = _normalize_adapter_path(
                path or os.environ.get(ADAPTER_LIB_ENV) or default_adapter_path()
            )
            _validate_adapter_path_locked(candidate)
            _adapter = TpuAdapter(candidate)
        else:
            target = _normalize_adapter_path(path) if path else _adapter.path
            _validate_adapter_path_locked(target)
        os.environ[ADAPTER_LIB_ENV] = _adapter.path
        return _adapter


def _default_provider(framework: Optional[str] = None) -> Any:
    selected = (
        (
            framework
            if framework is not None
            else os.environ.get(FRAMEWORK_ENV, "").strip() or DEFAULT_FRAMEWORK
        )
        .strip()
        .lower()
    )
    module_path = _PROVIDER_MODULES.get(selected)
    if module_path is None:
        supported = ", ".join(sorted(_PROVIDER_MODULES))
        raise ValueError(
            f"unsupported TPU framework {selected!r}; expected one of: {supported}"
        )
    try:
        return importlib.import_module(module_path)
    except ImportError as exc:
        raise ImportError(
            f"No TPU buffer provider was given and tpu-sync's {selected} Mooncake "
            f"provider ({module_path}) is not installed. "
            "Pass provider=... or install tpu-sync."
        ) from exc


def prepare(
    arrays: Sequence[Any],
    *,
    provider: Any = None,
    framework: Optional[str] = None,
    adapter: Optional[TpuAdapter] = None,
) -> List[List[TpuShard]]:
    """Allocate a synthetic address for each shard of an existing TPU buffer.

    Call this before creating the TransferEngine. Each shard refers to the buffer
    at export time. If an operation replaces it, unregister and re-export before
    the next transfer.

    If preparation fails or is cancelled, roll back the registrations and
    release the exported handles before propagating the error.

    Args:
      arrays: Device tensors or arrays, e.g. the per-layer KV cache buffers.
      provider: TPU buffer provider (see module docstring). Defaults to
        tpu-sync's provider for ``framework``.
      framework: Framework name (``"torch"`` or ``"jax"``) selecting tpu-sync's
        provider when ``provider`` is omitted. Falls back to
        ``MC_TPU_FRAMEWORK`` and then ``"torch"``.
      adapter: Adapter to use. Defaults to the process-wide one.

    Returns:
      For each array, one TpuShard per handle the provider exported.
    """
    if provider is not None and framework is not None:
        raise ValueError("pass either provider=... or framework=..., not both")
    provider = provider if provider is not None else _default_provider(framework)
    if adapter is None:
        adapter = get_adapter()
    else:
        _bind_adapter(adapter)
    adapter.load_provider(provider.library_path())

    out: List[List[TpuShard]] = []
    pending: Iterator[int] = iter(())
    try:
        for array in arrays:
            pending = map(int, provider.export_shards(array))
            shards: List[TpuShard] = []
            out.append(shards)
            for handle in pending:
                # Only the unconsumed handles still belong to this call.
                shards.append(adapter.register(handle))
    except BaseException:
        for handle in pending:
            adapter.release_buffer(handle)
        unregister(out, adapter=adapter)
        raise
    return out


def _flatten_shards(
    shards: Union[Sequence[TpuShard], Sequence[Sequence[TpuShard]]],
) -> List[TpuShard]:
    flat: List[TpuShard] = []
    for item in shards:
        if isinstance(item, TpuShard):
            flat.append(item)
        else:
            flat.extend(item)
    return flat


def unregister(
    shards: Union[Sequence[TpuShard], Sequence[Sequence[TpuShard]]],
    *,
    adapter: Optional[TpuAdapter] = None,
) -> None:
    """Unregisters shards from the adapter; unregister them from the engine first.

    Pass the original shards from ``prepare()``, either flat or grouped by array.
    A stale shard raises ``ValueError`` even if its address has been reused.
    """
    adapter = adapter if adapter is not None else get_adapter()
    for shard in _flatten_shards(shards):
        adapter.unregister(shard.fake_addr, expected=shard)


def register_with_engine(engine: Any, shards: Sequence[Sequence[TpuShard]]) -> None:
    """Registers every shard's fake address with a TransferEngine."""
    flat = _flatten_shards(shards)
    if not flat:
        return
    rc = engine.batch_register_memory(
        [shard.fake_addr for shard in flat], [shard.size for shard in flat]
    )
    if rc != 0:
        raise RuntimeError(
            f"batch_register_memory failed with {rc} for {len(flat)} TPU shard(s)"
        )
