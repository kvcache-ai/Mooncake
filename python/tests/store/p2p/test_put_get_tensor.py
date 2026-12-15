"""P2P tensor I/O against a running master."""

import ctypes
import os
import time
import unittest

from mooncake.store import MooncakeDistributedStore


DEFAULT_KV_LEASE_TTL = 5000
default_kv_lease_ttl = int(os.getenv("DEFAULT_KV_LEASE_TTL", DEFAULT_KV_LEASE_TTL))


def get_client(store):
    """Start a P2P Real client for the tensor tests."""
    result = store.setup_p2p_real_client(
        local_hostname=os.getenv("LOCAL_HOSTNAME", "localhost"),
        metadata_server=os.getenv("MC_METADATA_SERVER", "127.0.0.1:2379"),
        tiered_backend_config_json=os.environ["MOONCAKE_TIERED_BACKEND_CONFIG"],
        local_buffer_size=512 * 1024 * 1024,
        protocol=os.getenv("PROTOCOL", "tcp"),
        rdma_devices=os.getenv("DEVICE_NAME", "ibp6s0"),
        master_server_addr=os.getenv("MASTER_SERVER", "127.0.0.1:50051"),
        client_rpc_port=0,
        enable_http_server=False,
        enable_metric_collection=False,
    )
    if result != 0:
        raise RuntimeError(f"Failed to set up P2P Store: {result}")


class TestDictionarySetup(unittest.TestCase):
    def test_p2p_real_client_setup_from_dict(self):
        store = MooncakeDistributedStore()
        self.addCleanup(lambda: self.assertEqual(store.close(), 0))
        config = {
            "local_hostname": os.getenv("LOCAL_HOSTNAME", "localhost"),
            "metadata_server": os.getenv("MC_METADATA_SERVER", "127.0.0.1:2379"),
            "tiered_backend_config": os.environ["MOONCAKE_TIERED_BACKEND_CONFIG"],
            "local_buffer_size": 16 * 1024 * 1024,
            "protocol": os.getenv("PROTOCOL", "tcp"),
            "rdma_devices": os.getenv("DEVICE_NAME", "ibp6s0"),
            "master_server_addr": os.getenv("MASTER_SERVER", "127.0.0.1:50051"),
            "client_rpc_port": 0,
            "enable_http_server": False,
            "enable_metric_collection": False,
        }
        self.assertEqual(store.setup_p2p_real_client(config), 0)

        key = f"p2p_setup_dict_{os.getpid()}"
        payload = b"p2p dictionary setup"
        self.assertEqual(store.put(key, payload), 0)
        self.assertEqual(store.get(key), payload)


class TestDistributedObjectStore(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        """Initialize the store once for all tests."""
        cls.store = MooncakeDistributedStore()
        get_client(cls.store)

    def test_put_get_tensor(self):
        """Test storing and retrieving PyTorch tensors using put_tensor/get_tensor."""
        import torch

        # Float tensor
        tensor = torch.tensor([1.0, 2.0, 3.0, 4.0], dtype=torch.float32)
        key = "test_tensor_float"
        result = self.store.put_tensor(key, tensor)
        self.assertEqual(result, 0)
        retrieved = self.store.get_tensor(key)
        self.assertIsNotNone(retrieved)
        # self.assertEqual(tuple(retrieved.shape), tuple(tensor.shape))
        self.assertEqual(retrieved.dtype, tensor.dtype)
        self.assertTrue(torch.allclose(tensor, retrieved))

        # Int tensor
        tensor_int = torch.tensor([1, 2, 3, 4], dtype=torch.int32)
        key_int = "test_tensor_int"
        result = self.store.put_tensor(key_int, tensor_int)
        self.assertEqual(result, 0)
        retrieved_int = self.store.get_tensor(key_int)
        self.assertIsNotNone(retrieved_int)
        # self.assertEqual(tuple(retrieved_int.shape), tuple(tensor_int.shape))
        self.assertEqual(retrieved_int.dtype, tensor_int.dtype)
        self.assertTrue(torch.equal(tensor_int, retrieved_int))

        # Bool tensor
        tensor_bool = torch.tensor([True, False, False, True], dtype=torch.bool)
        key_bool = "test_tensor_bool"
        result = self.store.put_tensor(key_bool, tensor_bool)
        self.assertEqual(result, 0)
        retrieved_bool = self.store.get_tensor(key_bool)
        self.assertIsNotNone(retrieved_bool)
        # self.assertEqual(tuple(retrieved_bool.shape), tuple(tensor_bool.shape))
        self.assertEqual(retrieved_bool.dtype, tensor_bool.dtype)
        self.assertTrue(torch.equal(tensor_bool, retrieved_bool))

        # Bool tensor
        tensor_rand = torch.rand(1000, dtype=torch.float32)
        key_rand = "test_tensor_rand"
        result = self.store.put_tensor(key_rand, tensor_rand)
        self.assertEqual(result, 0)
        retrieved_rand = self.store.get_tensor(key_rand)
        self.assertIsNotNone(retrieved_rand)
        # self.assertEqual(tuple(retrieved_bool.shape), tuple(tensor_bool.shape))
        self.assertEqual(retrieved_rand.dtype, tensor_rand.dtype)
        self.assertTrue(torch.equal(tensor_rand, retrieved_rand))

        # Clean up
        time.sleep(default_kv_lease_ttl / 1000)
        self.assertEqual(self.store.remove(key), 0)
        self.assertEqual(self.store.remove(key_int), 0)
        self.assertEqual(self.store.remove(key_bool), 0)
        self.assertEqual(self.store.remove(key_rand), 0)

    def test_put_get_tensor_with_metadata(self):
        """Test storing and retrieving PyTorch tensors with metadata using put_tensor_with_metadata/get_tensor_with_metadata."""
        import torch

        # Test with 2D float tensor
        tensor_2d = torch.tensor([[1.0, 2.0], [3.0, 4.0]], dtype=torch.float32)
        key_2d = "test_tensor_with_metadata_2d"
        result = self.store.put_tensor(key_2d, tensor_2d)
        self.assertEqual(result, 0)

        retrieved_tensor = self.store.get_tensor(key_2d)
        self.assertIsNotNone(retrieved_tensor)
        self.assertEqual(retrieved_tensor.shape, tensor_2d.shape)
        self.assertEqual(retrieved_tensor.dtype, tensor_2d.dtype)
        self.assertTrue(torch.allclose(tensor_2d, retrieved_tensor))

        # Test with 3D int tensor
        tensor_3d = torch.tensor(
            [[[1, 2], [3, 4]], [[5, 6], [7, 8]]], dtype=torch.int64
        )
        key_3d = "test_tensor_with_metadata_3d"

        result = self.store.put_tensor(key_3d, tensor_3d)
        self.assertEqual(result, 0)

        retrieved_tensor_3d = self.store.get_tensor(key_3d)
        self.assertIsNotNone(retrieved_tensor_3d)
        self.assertEqual(retrieved_tensor_3d.shape, tensor_3d.shape)
        self.assertEqual(retrieved_tensor_3d.dtype, tensor_3d.dtype)
        self.assertTrue(torch.equal(tensor_3d, retrieved_tensor_3d))

        # Clean up
        time.sleep(default_kv_lease_ttl / 1000)
        self.assertEqual(self.store.remove(key_2d), 0)
        self.assertEqual(self.store.remove(key_3d), 0)

    def test_batch_tensor_default_config(self):
        import torch

        prefix = f"test_batch_tensor_default_{os.getpid()}"
        keys = [f"{prefix}_{i}" for i in range(2)]
        tensors = [
            torch.arange(16, dtype=torch.float32).reshape(4, 4),
            torch.arange(24, dtype=torch.int64).reshape(2, 3, 4),
        ]
        self.assertEqual(self.store.batch_put_tensor(keys, tensors), [0, 0])
        for key, tensor in zip(keys, tensors):
            self.assertTrue(torch.equal(self.store.get_tensor(key), tensor))
            self.store.remove(key)

    def test_batch_tensor_preserves_positions_after_invalid_input(self):
        import torch

        keys = [f"p2p_mixed_tensor_{os.getpid()}_{i}" for i in range(3)]
        first = torch.arange(8, dtype=torch.int32)
        last = torch.empty((0, 4), dtype=torch.float32)
        for key in (keys[0], keys[2]):
            self.addCleanup(self.store.remove, key)
        results = self.store.batch_put_tensor(keys, [first, None, last])
        self.assertEqual(results, [0, -600, 0])
        self.assertTrue(torch.equal(self.store.get_tensor(keys[0]), first))
        self.assertEqual(self.store.is_exist(keys[1]), 0)
        self._assert_empty_tensor_equal(last, self.store.get_tensor(keys[2]))

    def _assert_empty_tensor_equal(self, expected, actual):
        import torch

        self.assertIsNotNone(actual)
        self.assertEqual(tuple(actual.shape), tuple(expected.shape))
        self.assertEqual(actual.dtype, expected.dtype)
        self.assertEqual(actual.numel(), 0)
        self.assertTrue(torch.equal(actual, expected))

    def test_put_get_zero_tensor(self):
        """Test storing and retrieving zero-sized PyTorch tensors."""
        import torch

        tensors = [
            torch.empty((0,), dtype=torch.float32),
            torch.empty((0, 4096), dtype=torch.float16),
            torch.empty((2, 0, 3), dtype=torch.bfloat16),
            torch.empty((1, 0), dtype=torch.int64),
        ]
        keys = [f"test_zero_tensor_{os.getpid()}_{i}" for i in range(len(tensors))]

        for key, tensor in zip(keys, tensors):
            self.assertEqual(self.store.put_tensor(key, tensor), 0)
            self._assert_empty_tensor_equal(tensor, self.store.get_tensor(key))

        batch_results = self.store.batch_get_tensor(keys)
        self.assertEqual(len(batch_results), len(tensors))
        for tensor, retrieved in zip(tensors, batch_results):
            self._assert_empty_tensor_equal(tensor, retrieved)

        for key in keys:
            self.store.remove(key)

    def test_zero_tensor_into(self):
        """Test metadata-only zero tensor get_into."""
        import torch

        tensor = torch.empty((2, 0, 3), dtype=torch.float32)
        key = f"test_zero_tensor_into_{os.getpid()}"
        self.assertEqual(self.store.put_tensor(key, tensor), 0)

        buffer_size = 4096
        buffer = (ctypes.c_ubyte * buffer_size)()
        buffer_ptr = ctypes.addressof(buffer)
        self.assertEqual(self.store.register_buffer(buffer_ptr, buffer_size), 0)
        try:
            total_length = self.store.get_size(key)
            self.assertGreater(total_length, 0)
            self.assertLess(total_length, buffer_size)
            retrieved = self.store.get_tensor_into(key, buffer_ptr, buffer_size)
            self._assert_empty_tensor_equal(tensor, retrieved)
        finally:
            self.store.unregister_buffer(buffer_ptr)
            self.store.remove(key)

    def test_zero_tensor_with_tp(self):
        """Test zero-sized tensors through legacy tensor-parallel APIs."""
        import torch

        tensor = torch.empty((2, 0, 3), dtype=torch.float32)
        key = f"test_zero_tensor_tp_{os.getpid()}"
        tp_size = 2
        split_dim = 0

        self.assertEqual(
            self.store.put_tensor_with_tp(
                key, tensor, tp_size=tp_size, split_dim=split_dim
            ),
            0,
        )
        for rank in range(tp_size):
            shard = self.store.get_tensor_with_tp(key, tp_rank=rank, tp_size=tp_size)
            expected = tensor.narrow(split_dim, rank, 1).contiguous()
            self._assert_empty_tensor_equal(expected, shard)

        for rank in range(tp_size):
            self.store.remove(f"{key}_tp_{rank}")

    def test_batch_put_get_into_with_tp(self):
        """Read each rank's shards in key order into registered buffers."""
        import torch

        keys = [f"test_batch_tp_into_{os.getpid()}_{i}" for i in range(2)]
        tensors = [
            torch.arange(8, dtype=torch.float32).reshape(2, 4),
            torch.arange(12, dtype=torch.int64).reshape(2, 6),
        ]
        tp_size = 2
        split_dim = 1
        results = self.store.batch_put_tensor_with_tp(
            keys, tensors, tp_size=tp_size, split_dim=split_dim
        )
        self.assertTrue(all(result == 0 for result in results))
        slot_size = 4096
        buffers = (ctypes.c_ubyte * (len(keys) * slot_size))()
        base_addr = ctypes.addressof(buffers)
        buffer_ptrs = [base_addr + i * slot_size for i in range(len(keys))]
        self.store.register_buffer(base_addr, len(buffers))
        try:
            sizes = [slot_size] * len(keys)
            for rank in range(tp_size):
                shards = self.store.batch_get_tensor_with_tp_into(
                    keys, buffer_ptrs, sizes, tp_rank=rank, tp_size=tp_size
                )
                self.assertEqual(len(shards), len(tensors))
                for tensor, shard in zip(tensors, shards):
                    expected = tensor.chunk(tp_size, dim=split_dim)[rank]
                    self.assertTrue(torch.equal(shard, expected))
        finally:
            self.store.unregister_buffer(base_addr)
            for key in keys:
                for rank in range(tp_size):
                    self.store.remove(f"{key}_tp_{rank}")


if __name__ == "__main__":
    unittest.main()
