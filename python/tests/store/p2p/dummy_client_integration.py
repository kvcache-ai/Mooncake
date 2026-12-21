"""Single-Dummy P2P I/O against a running Real client."""

import os
import time
import unittest
from array import array

from mooncake.store import MooncakeDistributedStore

# The lease time of the kv object, should be set equal to
# the master's value.
DEFAULT_DEFAULT_KV_LEASE_TTL = 5000  # 5000 milliseconds
# Use environment variable if set, otherwise use default
default_kv_lease_ttl = int(
    os.getenv("DEFAULT_KV_LEASE_TTL", DEFAULT_DEFAULT_KV_LEASE_TTL)
)


def get_client(store, local_buffer_size_param=None):
    """Initialize and setup the distributed store client."""
    mem_pool_size = int(os.getenv("MOONCAKE_TEST_DUMMY_POOL_BYTES", 3200 << 20))
    local_buffer_size = (
        local_buffer_size_param
        if local_buffer_size_param is not None
        else int(os.getenv("MOONCAKE_TEST_DUMMY_LOCAL_BYTES", 512 << 20))
    )
    real_client_address = os.getenv("MOONCAKE_REAL_CLIENT_ADDRESS", "127.0.0.1:50052")

    retcode = store.setup_dummy(mem_pool_size, local_buffer_size, real_client_address)

    if retcode:
        raise RuntimeError(f"Failed to setup store client. Return code: {retcode}")


class TestDistributedObjectStoreSingleStore(unittest.TestCase):
    """Test class for single store operations (no replication)."""

    @classmethod
    def setUpClass(cls):
        """Initialize the store once for all tests."""
        cls.store = MooncakeDistributedStore()
        get_client(cls.store)

    @classmethod
    def tearDownClass(cls):
        result = cls.store.close()
        if result != 0:
            raise RuntimeError(f"Failed to close the P2P Dummy: {result}")

    def test_safetensor_files_require_real_client(self):
        from unittest.mock import Mock, patch

        backend = Mock()
        with patch.dict("sys.modules", {"safetensors.torch": backend}):
            self.assertEqual(self.store.save_tensor_to_safetensor("weight"), -600)
            self.assertIsNone(
                self.store.load_tensor_from_safetensor("weight", "model.safetensors")
            )
        backend.save_file.assert_not_called()
        backend.load_file.assert_not_called()

    def test_typed_buffer_through_dummy_rpc(self):
        key = "dummy_typed_buffer"
        batch_keys = [f"{key}_0", f"{key}_1"]
        value = array("f", [1.5] * 1024)
        expected = value.tobytes()
        self.assertEqual(len(expected), 4 * len(value))
        self.assertEqual(self.store.put(key, value), 0)
        self.assertEqual(
            self.store.put_batch(batch_keys, [value, bytearray(expected)]), 0
        )
        for item in [key, *batch_keys]:
            self.assertEqual(self.store.get_size(item), len(expected))
            self.assertEqual(self.store.get(item), expected)
        with self.assertRaises(ValueError):
            self.store.put(key + "_strided", memoryview(expected)[::2])
        self.assertEqual(self.store.is_exist(key + "_strided"), 0)

    def test_basic_put_get_exist_operations(self):
        """Test basic Put/Get/Exist operations through the Python interface."""
        self.assertEqual(self.store.get_service_state(), "")
        test_data = b"Hello, World!"
        key = "test_basic_key"

        # Test Put operation
        self.assertEqual(self.store.put(key, test_data), 0)

        # Verify data through Get operation
        self.assertEqual(self.store.get_size(key), len(test_data))
        retrieved_data = self.store.get(key)
        self.assertEqual(retrieved_data, test_data)

        # Put again with the same key, should succeed
        self.assertEqual(self.store.put(key, test_data), 0)

        # Remove the key
        time.sleep(default_kv_lease_ttl / 1000)
        self.assertEqual(self.store.remove(key), 0)

    def test_batch_remove_through_dummy_rpc(self):
        prefix = f"dummy_batch_remove_{os.getpid()}"
        first, last = f"{prefix}_first", f"{prefix}_last"
        self.assertEqual(self.store.batch_remove([]), [])
        self.assertEqual(self.store.put_batch([first, last], [b"one", b"two"]), 0)
        self.assertEqual(self.store.batch_is_exist([first, last]), [1, 1])
        self.assertEqual(
            self.store.batch_remove([first, f"{prefix}_missing", "", last], True),
            [0, -704, -600, 0],
        )

        # The serving Real client may publish route removals asynchronously.
        deadline = time.monotonic() + 5
        while True:
            present = self.store.batch_is_exist([first, last])
            self.assertNotIn(-1, present)
            if present == [0, 0] or time.monotonic() >= deadline:
                break
            time.sleep(0.05)
        self.assertEqual(present, [0, 0])

    def test_batch_is_exist_operations(self):
        """Test batch is_exist operations through the Python interface."""
        batch_size = 20
        test_data = b"Hello, Batch World!"

        # Create test keys
        keys = [f"test_batch_exist_key_{i}" for i in range(batch_size)]

        # Put only the first half of the keys
        existing_keys = keys[: batch_size // 2]
        for key in existing_keys:
            self.assertEqual(self.store.put(key, test_data), 0)

        # Test batch_is_exist with mixed existing and non-existing keys
        results = self.store.batch_is_exist(keys)

        # Verify results
        self.assertEqual(len(results), len(keys))

        # First half should exist (result = 1)
        for i in range(batch_size // 2):
            self.assertEqual(
                results[i], 1, f"Key {keys[i]} should exist but got {results[i]}"
            )

        # Second half should not exist (result = 0)
        for i in range(batch_size // 2, batch_size):
            self.assertEqual(
                results[i], 0, f"Key {keys[i]} should not exist but got {results[i]}"
            )

        # Test with empty keys list
        empty_results = self.store.batch_is_exist([])
        self.assertEqual(len(empty_results), 0)

        # Test with single key
        single_result = self.store.batch_is_exist([existing_keys[0]])
        self.assertEqual(len(single_result), 1)
        self.assertEqual(single_result[0], 1)

        # Test with non-existent key
        non_existent_result = self.store.batch_is_exist(["non_existent_key"])
        self.assertEqual(len(non_existent_result), 1)
        self.assertEqual(non_existent_result[0], 0)

        # Clean up
        time.sleep(default_kv_lease_ttl / 1000)
        for key in existing_keys:
            self.assertEqual(self.store.remove(key), 0)

    def test_get_batch_returns_owned_bytes_in_key_order(self):
        first, second = "dummy_bytes_a", "dummy_bytes_b"
        values = [b"left\x00right", b"\xff\x00\x01"]
        self.assertEqual(self.store.put_batch([first, second], values), 0)
        for key in (first, second):
            self.addCleanup(self.store.remove, key)
        self.assertEqual(self.store.get(first), values[0])
        batch = self.store.get_batch([second, "dummy_bytes_missing", first, second])
        self.assertEqual(batch, [values[1], b"", values[0], values[1]])
        self.assertEqual(self.store.get_batch([first, second]), values)
        self.assertEqual(batch[0], values[1])

    def test_get_batch_preserves_missing_positions(self):
        first, second = "dummy_batch_missing_first", "dummy_batch_missing_second"
        self.assertEqual(self.store.get_batch([]), [])
        self.assertEqual(self.store.get_batch([first, second, first]), [b"", b"", b""])

    def test_get_into_registered_shm(self):
        import ctypes

        key = f"dummy_get_into_{os.getpid()}"
        value = b"dummy\x00payload"
        self.assertEqual(self.store.put(key, value), 0)
        self.addCleanup(lambda: self.assertEqual(self.store.remove(key), 0))

        offset, capacity = 8, 64
        size = offset + capacity
        base = self.store.alloc_from_mem_pool(size)
        self.assertNotEqual(base, 0)
        self.assertEqual(self.store.register_buffer(base, size), 0)
        ctypes.memset(base, 0x5A, size)
        target = base + offset
        self.assertEqual(self.store.get_into(key, target, capacity), len(value))
        expected = b"Z" * offset + value + b"Z" * (capacity - len(value))
        self.assertEqual(ctypes.string_at(base, size), expected)

        ctypes.memset(base, 0x5A, size)
        self.assertEqual(self.store.get_into(key, target, len(value) - 1), -600)
        missing = key + "_missing"
        self.assertEqual(self.store.get_into(missing, target, capacity), -704)
        self.assertEqual(ctypes.string_at(base, size), b"Z" * size)
        self.assertEqual(self.store.unregister_buffer(base), 0)
        self.assertEqual(self.store.get_into(key, target, capacity), -600)

    def test_batch_get_into_operations(self):
        """Test batch_get_into operations for multiple keys."""
        import ctypes

        # Test data
        batch_size = 3
        test_data = [
            b"Hello, Batch World 1! " * 100,  # ~2.3KB
            b"Hello, Batch World 2! " * 200,  # ~4.6KB
            b"Hello, Batch World 3! " * 150,  # ~3.5KB
        ]
        keys = [f"test_batch_get_into_key_{i}" for i in range(batch_size)]

        # First, put the test data using regular put operations
        for i, (key, data) in enumerate(zip(keys, test_data)):
            result = self.store.put(key, data)
            self.assertEqual(result, 0, f"Failed to put data for key {key}")

        # Use a large spacing between buffers to avoid any overlap detection
        buffer_spacing = 1024 * 1024  # 1MB spacing between buffers

        # Allocate one large buffer with significant spacing
        total_buffer_size = buffer_spacing * batch_size
        large_buffer_ptr = self.store.alloc_from_mem_pool(total_buffer_size)
        large_buffer = (ctypes.c_char * total_buffer_size).from_address(
            large_buffer_ptr
        )

        # Register the entire large buffer once
        result = self.store.register_buffer(large_buffer_ptr, total_buffer_size)
        self.assertEqual(result, 0, "Buffer registration should succeed")

        # Create individual buffer views within the large buffer with spacing
        buffers = []
        buffer_ptrs = []
        buffer_sizes = []

        for i, data in enumerate(test_data):
            # Calculate offset with large spacing to avoid any overlap issues
            offset = i * buffer_spacing
            buffer_ptr = large_buffer_ptr + offset

            buffers.append(large_buffer)  # Keep reference to prevent GC
            buffer_ptrs.append(buffer_ptr)
            buffer_sizes.append(buffer_spacing)  # Use full spacing as buffer size

        # Test batch_get_into
        results = self.store.batch_get_into(keys, buffer_ptrs, buffer_sizes)

        # Verify results
        self.assertEqual(len(results), batch_size, "Should return result for each key")

        for i, (expected_data, result) in enumerate(zip(test_data, results)):
            self.assertGreater(
                result, 0, f"batch_get_into should succeed for key {keys[i]}"
            )
            self.assertEqual(
                result,
                len(expected_data),
                f"Should read correct number of bytes for key {keys[i]}",
            )

            # Verify data integrity - read from the correct offset in the large buffer
            offset = i * buffer_spacing
            read_data = bytes(large_buffer[offset : offset + result])
            self.assertEqual(
                read_data, expected_data, f"Data should match for key {keys[i]}"
            )

        # Test error cases
        # Test with mismatched array sizes
        mismatched_results = self.store.batch_get_into(
            keys[:2], buffer_ptrs[:3], buffer_sizes[:3]
        )
        self.assertEqual(
            len(mismatched_results), 2, "Should return results for provided keys"
        )
        for result in mismatched_results:
            self.assertLess(result, 0, "Should fail with mismatched array sizes")

        # Test with empty arrays
        empty_results = self.store.batch_get_into([], [], [])
        self.assertEqual(
            len(empty_results), 0, "Should return empty results for empty input"
        )

        # Cleanup
        time.sleep(default_kv_lease_ttl / 1000)
        self.assertEqual(
            self.store.unregister_buffer(large_buffer_ptr),
            0,
            "Buffer unregistration should succeed",
        )
        for key in keys:
            self.assertEqual(self.store.remove(key), 0)

    def test_put_from_registered_shm(self):
        import ctypes

        key = f"dummy_put_from_{os.getpid()}"
        value = b"dummy\x00payload"
        size = 128
        base = self.store.alloc_from_mem_pool(size)
        self.assertNotEqual(base, 0)
        self.assertEqual(self.store.register_buffer(base, size), 0)
        source, target = base + 8, base + 64
        ctypes.memmove(source, value, len(value))
        self.assertEqual(self.store.put_from(key, source, 0), -600)
        self.assertEqual(self.store.is_exist(key), 0)
        self.assertEqual(self.store.put_from(key, source, len(value)), 0)
        self.addCleanup(lambda: self.assertEqual(self.store.remove(key), 0))
        self.assertEqual(self.store.get_into(key, target, 64), len(value))
        self.assertEqual(ctypes.string_at(target, len(value)), value)
        self.assertEqual(self.store.unregister_buffer(base), 0)
        self.assertEqual(self.store.put_from(key, source, len(value)), -600)

    def test_batch_put_from_operations(self):
        """Test batch_put_from operations for multiple keys."""
        import ctypes

        # Test data
        batch_size = 3
        test_data = [
            b"Batch Put Data 1! " * 100,  # ~1.8KB
            b"Batch Put Data 2! " * 200,  # ~3.6KB
            b"Batch Put Data 3! " * 150,  # ~2.7KB
        ]
        keys = [f"test_batch_put_from_key_{i}" for i in range(batch_size)]

        # Use a large spacing between buffers to avoid any overlap detection
        buffer_spacing = 1024 * 1024  # 1MB spacing between buffers

        # Allocate one large buffer with significant spacing
        total_buffer_size = buffer_spacing * batch_size
        large_buffer_ptr = self.store.alloc_from_mem_pool(total_buffer_size)
        large_buffer = (ctypes.c_char * total_buffer_size).from_address(
            large_buffer_ptr
        )

        # Register the entire large buffer once
        result = self.store.register_buffer(large_buffer_ptr, total_buffer_size)
        self.assertEqual(result, 0, "Buffer registration should succeed")

        # Create individual buffer views within the large buffer with spacing
        buffers = []
        buffer_ptrs = []
        buffer_sizes = []

        for i, data in enumerate(test_data):
            # Calculate offset with large spacing to avoid any overlap issues
            offset = i * buffer_spacing
            buffer_ptr = large_buffer_ptr + offset

            # Copy test data to buffer
            ctypes.memmove(ctypes.c_void_p(buffer_ptr), data, len(data))

            buffers.append(large_buffer)  # Keep reference to prevent GC
            buffer_ptrs.append(buffer_ptr)
            buffer_sizes.append(len(data))  # Use actual data size for put_from

        # Test batch_put_from
        results = self.store.batch_put_from(keys, buffer_ptrs, buffer_sizes)

        # Verify results
        self.assertEqual(len(results), batch_size, "Should return result for each key")

        for i, result in enumerate(results):
            self.assertEqual(
                result, 0, f"batch_put_from should succeed for key {keys[i]}"
            )

        # Verify data was stored correctly using regular get
        for i, (key, expected_data) in enumerate(zip(keys, test_data)):
            retrieved_data = self.store.get(key)
            self.assertEqual(
                retrieved_data,
                expected_data,
                f"Data should match after batch_put_from for key {key}",
            )

        # Test error cases
        # Test with mismatched array sizes
        mismatched_results = self.store.batch_put_from(
            keys[:2], buffer_ptrs[:3], buffer_sizes[:3]
        )
        self.assertEqual(
            len(mismatched_results), 2, "Should return results for provided keys"
        )
        for result in mismatched_results:
            self.assertLess(result, 0, "Should fail with mismatched array sizes")

        # Test with empty arrays
        empty_results = self.store.batch_put_from([], [], [])
        self.assertEqual(
            len(empty_results), 0, "Should return empty results for empty input"
        )

        # Cleanup
        time.sleep(default_kv_lease_ttl / 1000)
        self.assertEqual(
            self.store.unregister_buffer(large_buffer_ptr),
            0,
            "Buffer unregistration should succeed",
        )
        for key in keys:
            self.assertEqual(self.store.remove(key), 0)


if __name__ == "__main__":
    # Show which test is running; stop on first failure
    unittest.main(verbosity=2, failfast=True)
