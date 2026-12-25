"""Row-sharded Engram tables backed by MemFabric SHARED Host memory."""

from dataclasses import dataclass, replace
from types import MappingProxyType
from urllib.parse import urlsplit

from ..rendezvous import fingerprint


@dataclass(frozen=True)
class HostOptions:
    store_url: str
    contribute: bool

    def __post_init__(self):
        if not isinstance(self.store_url, str):
            raise ValueError("Expected a TCP store URL")
        endpoint = urlsplit(self.store_url)
        if endpoint.scheme != "tcp" or not endpoint.hostname or not endpoint.port:
            raise ValueError("Host offload requires tcp://host:port")
        if type(self.contribute) is not bool:
            raise ValueError("Host offload requires contribute=True or False")


class MemFabricBackend:
    """Join Master at construction, defer collective allocation until loading."""

    retry_close = True

    def __init__(self, config, tables, namespace):
        from ..control import Assignment

        try:
            self.options = HostOptions(**config.backend_options)
        except TypeError as exc:
            raise ValueError(f"Invalid MemFabric backend_options: {exc}") from exc
        self.config = config
        self.tables = tables
        self.namespace = namespace
        self.pool = None
        if len({spec["row_bytes"] for spec in tables.values()}) != 1:
            raise ValueError("MemFabric requires equal byte-row widths")
        # Include the native endpoint in pool identity, but never the worker's
        # contributor flag. Readers and writers share the same assignment.
        key = fingerprint([config.model_key, self.options.store_url])
        self.assignment = Assignment(replace(config, model_key=key))

    def _host_pool(self):
        from .host import HostBackend

        self.assignment.check()
        if self.pool is None:
            self.pool = HostBackend(
                self.config, self.tables, self.assignment, self.namespace, self.options
            )
        return self.pool

    def local_row_range(self, name):
        return self._host_pool().local_range(name)

    def populate_and_sync(self, local_tables, *, table_owners):
        if table_owners is not None:
            raise ValueError("Host offload assigns rows through contribute")
        pool = self._host_pool()
        pool.populate(local_tables)
        # Optional borrowed mappings for fused kernels. A read-only view
        # reflects invalidation when the shared pool closes.
        return MappingProxyType(pool.views)

    def lookup(self, names, ids, output, stream, offsets):
        if self.pool is None:
            raise RuntimeError("Call populate_and_sync before remote lookup")
        self.pool.lookup(names, ids, output, stream, offsets)

    def close(self):
        if self.pool is not None:
            self.pool.close()
            self.pool = None
