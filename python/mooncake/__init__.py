"""Public Python package for Mooncake."""

from __future__ import annotations

from importlib.util import find_spec
from pkgutil import extend_path

__path__ = extend_path(__path__, __name__)

_BUFFER_POOL_EXPORTS = {"BufferPool", "RegisteredBufferPool"}
__all__ = sorted(_BUFFER_POOL_EXPORTS)


def __getattr__(name: str):
    if name == "tpu" and find_spec("mooncake.allocator_tpu") is not None:
        # Existing connectors use `from mooncake import tpu`.
        from . import allocator_tpu

        return allocator_tpu
    if name == "BufferPool":
        from .store import BufferPool

        return BufferPool
    if name == "RegisteredBufferPool":
        from .buffer_pool import RegisteredBufferPool

        return RegisteredBufferPool
    raise AttributeError(name)


def __dir__() -> list[str]:
    return sorted(set(globals()) | _BUFFER_POOL_EXPORTS)
