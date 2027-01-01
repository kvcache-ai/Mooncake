"""Run with an embedded Master, or set REAL_CLIENT_ADDRESS for DummyClient."""

import os
import unittest

from mooncake.store import MooncakeDistributedStore

INVALID_PARAMS = -600
OBJECT_NOT_FOUND = -704


class TestBatchUpdateSoftPin(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.store = MooncakeDistributedStore()
        cls.addClassCleanup(cls.store.close)
        daemon = os.getenv("REAL_CLIENT_ADDRESS")
        if daemon:
            status = cls.store.setup_dummy(16 << 20, 16 << 20, daemon)
        else:
            status = cls.store.setup(
                "127.0.0.1",
                "P2PHANDSHAKE",
                32 << 20,
                16 << 20,
                "tcp",
                "",
                "",
                enable_embedded_master=True,
            )
        if status:
            raise RuntimeError(f"Store setup failed with status {status}")

    def test_update_and_clear_preserve_payload(self):
        key = f"soft-pin-{os.getpid()}"
        payload = b"prefix\x00page"
        self.assertEqual(self.store.put(key, payload), 0)
        self.addCleanup(self.store.remove, key, True)
        self.assertEqual(
            self.store.batch_update_soft_pin(
                [key, key + "-missing", "", key], ttl_ms=30_000
            ),
            [0, OBJECT_NOT_FOUND, INVALID_PARAMS, 0],
        )
        self.assertEqual(self.store.batch_update_soft_pin([key], ttl_ms=0), [0])
        self.assertEqual(self.store.get(key), payload)

    def test_empty_batch(self):
        self.assertEqual(self.store.batch_update_soft_pin([], 0), [])

    def test_batches_larger_than_http_limit(self):
        missing = f"soft-pin-missing-{os.getpid()}"
        self.assertEqual(
            self.store.batch_update_soft_pin([missing] * 4097, 1),
            [OBJECT_NOT_FOUND] * 4097,
        )

    def test_ttl_outside_uint64_is_rejected_before_dispatch(self):
        for ttl in (-1, 1 << 64):
            with self.subTest(ttl=ttl), self.assertRaises(TypeError):
                self.store.batch_update_soft_pin(["missing"], ttl)

    def test_uint64_max_reaches_master_validation(self):
        self.assertEqual(
            self.store.batch_update_soft_pin(["missing"], (1 << 64) - 1),
            [INVALID_PARAMS],
        )


if __name__ == "__main__":
    unittest.main()
