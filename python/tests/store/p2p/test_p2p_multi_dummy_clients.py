"""Exercise two Python Dummies connected to the same Store-P2P Real."""

import argparse
import os
import sys
import time
import unittest

from mooncake.store import MooncakeDistributedStore, _BACKEND


class TestP2PMultiDummyClients(unittest.TestCase):
    client_id = None

    @classmethod
    def setUpClass(cls):
        if _BACKEND != "p2p":
            raise RuntimeError("The multi-Dummy test requires Store-P2P")
        if cls.client_id is None:
            raise RuntimeError("Start the multi-Dummy test with --client-id")

        cls.store = MooncakeDistributedStore()
        result = cls.store.setup_dummy(
            int(os.getenv("MOONCAKE_TEST_DUMMY_POOL_BYTES", 3200 << 20)),
            int(os.getenv("MOONCAKE_TEST_DUMMY_LOCAL_BYTES", 512 << 20)),
            os.environ["MOONCAKE_REAL_CLIENT_ADDRESS"],
        )
        if result != 0:
            raise RuntimeError(f"Failed to set up a P2P Dummy client: {result}")

    def read_and_remove_peer_key(self, key: str, value: bytes) -> None:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            time.sleep(0.1)
            if self.store.is_exist(key):
                self.assertEqual(self.store.get_size(key), len(value))
                self.assertEqual(self.store.get(key), value)
                self.assertEqual(self.store.put(key, value), 0)
                lease_ms = int(os.getenv("DEFAULT_KV_LEASE_TTL", "5000"))
                time.sleep(lease_ms / 1000)
                self.assertEqual(self.store.remove(key), 0)
                return
        self.fail(f"Timed out waiting for the peer Dummy to publish {key}")

    def test_client_interaction(self):
        value = b"Hello, World!"
        key1 = "test_multi_dummy_client_interaction_client1"
        key2 = "test_multi_dummy_client_interaction_client2"

        if self.client_id == "client1":
            self.assertEqual(self.store.put(key1, value), 0)
            self.read_and_remove_peer_key(key2, value)
        else:
            self.read_and_remove_peer_key(key1, value)
            self.assertEqual(self.store.put(key2, value), 0)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--client-id", choices=("client1", "client2"), required=True)
    args, remaining = parser.parse_known_args()
    TestP2PMultiDummyClients.client_id = args.client_id
    unittest.main(argv=[sys.argv[0], *remaining], verbosity=2, failfast=True)
