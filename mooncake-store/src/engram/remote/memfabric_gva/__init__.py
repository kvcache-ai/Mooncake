"""MemFabric placement and lifecycle. Native libraries load on first use."""

from dataclasses import dataclass
from urllib.parse import urlsplit


@dataclass(frozen=True)
class HostOptions:
    store_url: str
    contribute: bool


@dataclass(frozen=True)
class BmOptions:
    store_url: str
    bm_id: int
    bm_direct_access: bool
    start_store: bool = False


def validate_options(backend, options):
    if not isinstance(options, dict):
        raise ValueError("MemFabric requires backend_options")
    kind = HostOptions if backend == "memfabric" else BmOptions
    try:
        opts = kind(**options)
    except TypeError as exc:
        raise ValueError(f"Invalid {backend} options: {exc}") from exc
    if not isinstance(opts.store_url, str):
        raise ValueError("Expected a MemFabric config-store URL")
    endpoint = urlsplit(opts.store_url)
    if isinstance(opts, HostOptions):
        if endpoint.scheme != "tcp" or not endpoint.hostname or not endpoint.port:
            raise ValueError("Host offload requires tcp://host:port")
        if type(opts.contribute) is not bool:
            raise ValueError("Host offload requires contribute=True or False")
    else:
        if endpoint.scheme not in ("tcp", "etcd") or not endpoint.netloc:
            raise ValueError("BM requires a MemFabric config-store URL")
        if type(opts.bm_id) is not int or not 0 <= opts.bm_id < 64:
            raise ValueError("bm_id must be in [0,64)")
        if opts.bm_direct_access is not True or type(opts.start_store) is not bool:
            raise ValueError(
                "BM requires bm_direct_access=True and boolean start_store"
            )
    return opts
