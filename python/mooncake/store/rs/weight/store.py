"""Select the RS backend for shared weight snapshot orchestration."""

from mooncake.reshard.weight._store.store import WeightStore as SharedWeightStore
from .backend import StoreBackend, default_config_factory


class WeightStore(SharedWeightStore):
    _backend_factory = StoreBackend
    _default_config_factory = staticmethod(default_config_factory)
