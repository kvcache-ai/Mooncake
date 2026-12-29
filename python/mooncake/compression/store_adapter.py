"""Store adapter selection by provider framing."""

from .host_adapter import HostStoreAdapter
from .paged_adapter import PagedStoreAdapter


def StoreCompressionAdapter(
    store, provider=None, **kwargs
) -> HostStoreAdapter | PagedStoreAdapter:
    """Construct the concrete adapter for callers that select a codec at runtime."""
    if provider is None or provider.capabilities.wire_framing == "self_framed":
        return HostStoreAdapter(store, provider, **kwargs)
    return PagedStoreAdapter(store, provider, **kwargs)
