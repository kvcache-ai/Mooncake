"""Expose the selected P2P extension to the public Store facade."""

import json

import mooncake._store_p2p as _native


class MooncakeDistributedStore(_native.MooncakeDistributedStore):
    def _structured_object_backend(self):
        raise NotImplementedError("P2P Store does not support structured objects")

    def setup(self, config: dict) -> int:
        """Set up a P2P Real client using the common Store entry point."""
        if not isinstance(config, dict):
            raise TypeError("P2P Store setup requires a configuration dictionary")

        # The native configuration accepts JSON text for nested values.
        native_config = {
            key: json.dumps(value) if isinstance(value, (dict, list)) else value
            for key, value in config.items()
        }
        return self.setup_p2p_real_client(native_config)


def __getattr__(name: str):
    return getattr(_native, name)
