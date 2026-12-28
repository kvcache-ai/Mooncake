"""Minimal compression provider registry with lazy entry-point discovery."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from importlib.metadata import entry_points
import threading
from typing import Any

from .errors import UnsupportedCapabilityError
from .formats import CPU_INT4_G64_FORMAT_ID, DEFLATE_RAW_FORMAT_ID

ENTRY_POINT_GROUP = "mooncake.compression.providers"
ProviderFactory = Callable[..., Any]


def _make_ep_factory(ep: Any) -> ProviderFactory:
    def _factory(**kw: Any) -> Any:
        loaded = ep.load()
        return loaded(**kw) if callable(loaded) else loaded

    return _factory


def _norm(name: str) -> str:
    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"Provider name must be a non-empty string, got {name!r}")
    return name.strip().lower()


@dataclass(frozen=True)
class ProviderRegistration:
    name: str
    factory: ProviderFactory
    aliases: tuple[str, ...] = ()
    source: str = "manual"
    description: str = ""


class CodecRegistry:
    """Thread-safe registry decoupling Mooncake from concrete codec backends."""

    def __init__(self, *, register_defaults: bool = True) -> None:
        self._lock = threading.RLock()
        self._providers: dict[str, ProviderRegistration] = {}
        self._aliases: dict[str, str] = {}
        self._discovered: set[str] = set()
        self._scanning: set[str] = set()
        self._ready = threading.Condition(self._lock)
        if register_defaults:
            self.register(
                DEFLATE_RAW_FORMAT_ID,
                lambda **kw: _load_deflate(**kw),
                aliases=("deflate", "host-deflate"),
                source="builtin",
                description="Native PR #6029 raw-DEFLATE (MCKD v1) Store bridge",
            )
            self.register(
                CPU_INT4_G64_FORMAT_ID,
                lambda **kw: _load_cpu_int4(**kw),
                aliases=("cpu-int4", "int4-g64"),
                source="builtin",
                description="Built-in transform-free SIMD Group64 INT4 host codec",
            )
            self.register(
                "kvserve",
                lambda **kw: _load_kvserve(**kw),
                aliases=("kvserve-v1",),
                source="optional-lazy",
                description="Optional external KVServe GPU/composite runtime adapter",
            )

    def register(
        self,
        name: str,
        factory: ProviderFactory,
        *,
        aliases: tuple[str, ...] = (),
        source: str = "manual",
        description: str = "",
        overwrite: bool = False,
    ) -> None:
        key = _norm(name)
        if not callable(factory):
            raise TypeError("Provider factory must be callable")
        norm_aliases = tuple(_norm(a) for a in aliases)
        with self._lock:
            if not overwrite and key in self._providers:
                raise ValueError(f"Compression provider {key!r} already exists")
            for alias in norm_aliases:
                if not overwrite and self._aliases.get(alias, key) != key:
                    raise ValueError(
                        f"Alias {alias!r} already maps to {self._aliases[alias]!r}"
                    )
            self._providers[key] = ProviderRegistration(
                key, factory, norm_aliases, source, description
            )
            self._aliases.update(dict.fromkeys((key, *norm_aliases), key))

    def unregister(self, name: str) -> bool:
        with self._lock:
            target = self._aliases.get(_norm(name), _norm(name))
            if self._providers.pop(target, None) is None:
                return False
            for k in [k for k, owner in self._aliases.items() if owner == target]:
                del self._aliases[k]
            return True

    def discover_entry_points(self, group: str = ENTRY_POINT_GROUP) -> list[str]:
        with self._ready:
            self._ready.wait_for(lambda: group not in self._scanning)
            if group in self._discovered:
                return []
            self._scanning.add(group)
        try:
            # Enumerate outside the lock. Publish only a complete scan.
            entries = [(_norm(ep.name), ep) for ep in entry_points(group=group)]
            found = []
            with self._lock:
                for name, ep in entries:
                    if name not in self._aliases:
                        self.register(
                            name,
                            _make_ep_factory(ep),
                            source=f"entry_point:{group}",
                            description=f"Entry point {ep.value}",
                        )
                        found.append(name)
                self._discovered.add(group)
            return found
        finally:
            with self._ready:
                self._scanning.remove(group)
                self._ready.notify_all()

    def list_providers(
        self, *, discover: bool = True
    ) -> dict[str, ProviderRegistration]:
        if discover:
            self.discover_entry_points()
        with self._lock:
            return dict(self._providers)

    def resolve(self, name: str, *, discover: bool = True, **config: Any) -> Any:
        if discover:
            self.discover_entry_points()
        key = _norm(name)
        with self._lock:
            canonical = self._aliases.get(key)
            if canonical is None:
                raise UnsupportedCapabilityError(
                    f"Unknown provider {name!r}; registered: {sorted(self._providers)}"
                )
            reg = self._providers[canonical]
        return reg.factory(**config)


def _load_deflate(**config: Any) -> Any:
    from .store_adapter import HostDeflateProvider

    return HostDeflateProvider(
        level=int(config.get("level", 1)), backend=str(config.get("backend", "cpu"))
    )


def _load_cpu_int4(**config: Any) -> Any:
    from .providers.cpu_int4 import CpuInt4HostProvider

    return CpuInt4HostProvider(**config)


def _load_kvserve(**config: Any) -> Any:
    from .providers.kvserve import create_kvserve_provider

    return create_kvserve_provider(**config)


_DEFAULT_REGISTRY = CodecRegistry()


def get_default_registry() -> CodecRegistry:
    return _DEFAULT_REGISTRY


def register_provider(
    name: str,
    factory: ProviderFactory,
    *,
    aliases: tuple[str, ...] = (),
    description: str = "",
    overwrite: bool = False,
) -> None:
    _DEFAULT_REGISTRY.register(
        name, factory, aliases=aliases, description=description, overwrite=overwrite
    )


def create_codec(name: str, **config: Any) -> Any:
    return _DEFAULT_REGISTRY.resolve(name, **config)


def list_codecs() -> dict[str, ProviderRegistration]:
    return _DEFAULT_REGISTRY.list_providers()
