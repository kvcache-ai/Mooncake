"""Direct SDK -> Master prefix deletion, using the Store test environment."""

import unittest
from uuid import uuid4

from mooncake.store import MooncakeDistributedStore
from test_distributed_object_store import get_config_dict


class TestRemoveByPrefixes(unittest.TestCase):
    def test_uninitialized_client(self):
        store = MooncakeDistributedStore()
        self.addCleanup(store.close)
        self.assertLess(store.remove_by_prefixes(["session/"]), 0)

    def test_literal_prefix_union_and_invalid_input(self):
        store = MooncakeDistributedStore()
        self.addCleanup(store.close)
        self.assertEqual(store.setup(get_config_dict("16MB", "16MB")), 0)
        root = f"prefix-delete-{uuid4().hex}/"
        self.addCleanup(store.remove_by_prefixes, [root], force=True)
        target = root + "session.[1]/"
        keep = root + "session.[10]/chunk"
        for key in (target + "a/chunk", target + "b/chunk", keep):
            self.assertEqual(store.put(key, b"value"), 0)
        self.assertEqual(store.remove_by_prefixes([], force=True), 0)
        self.assertLess(store.remove_by_prefixes([target, ""], force=True), 0)
        self.assertLess(store.remove_by_prefixes([target] * 4097, force=True), 0)
        self.assertLess(
            store.remove_by_prefixes([target, "x" * (1 << 20)], force=True), 0
        )
        self.assertEqual(store.get(target + "a/chunk"), b"value")
        self.assertEqual(
            store.remove_by_prefixes([target + "a/", target, target], force=True),
            2,
        )
        self.assertFalse(store.is_exist(target + "a/chunk"))
        self.assertFalse(store.is_exist(target + "b/chunk"))
        self.assertEqual(store.get(keep), b"value")
        self.assertEqual(store.remove_by_prefixes([target], force=True), 0)
