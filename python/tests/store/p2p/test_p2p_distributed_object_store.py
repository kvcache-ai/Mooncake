"""Synchronous Python Store coverage using the P2P public entry point.

Run against a matching P2P master. Each test owns local DRAM storage and runs
with TE and memcpy; remote routing policies belong to separate tests.
"""

import ctypes
import json
import logging
import os
import socket
import unittest
import uuid
from array import array
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

from mooncake.engine import TransferEngine
from mooncake.store import MooncakeDistributedStore


class TestP2PUninitializedStore(unittest.TestCase):
    def assert_unavailable(self, store):
        keys = ["one", "two"]
        invalid_params = -600
        self.assertEqual(store.get_size("one"), invalid_params)
        self.assertEqual(store.put("one", b"value"), invalid_params)
        self.assertEqual(store.remove("one"), invalid_params)
        self.assertEqual(store.batch_remove(keys), [invalid_params] * len(keys))
        self.assertEqual(store.batch_remove([]), [])
        self.assertEqual(store.get_hostname(), "")
        self.assertEqual(store.get_service_state(), "")
        self.assertEqual(store.alloc_from_mem_pool(1), 0)
        self.assertIsNone(store.get_buffer("one"))
        self.assertEqual(store.batch_get_buffer(keys), [None, None])
        self.assertEqual(store.get_replica_desc("one"), [])
        self.assertEqual(store.batch_get_replica_desc(keys), {})
        self.assertEqual(store.batch_is_exist(keys), [invalid_params] * 2)
        self.assertEqual(store.batch_get_into(keys, [], []), [invalid_params] * 2)
        self.assertEqual(store.batch_put_from(keys, [], []), [invalid_params] * 2)
        self.assertEqual(store.batch_is_exist([]), [])

    def test_new_and_failed_setup(self):
        self.assertTrue(hasattr(MooncakeDistributedStore, "setup_p2p_real_client"))
        store = MooncakeDistributedStore()
        self.addCleanup(lambda: self.assertEqual(store.close(), 0))
        self.assert_unavailable(store)

        # Dictionary setup creates a Real client before validating the config.
        self.assertLess(store.setup({"heartbeat_rpc_timeout_ms": 0}), 0)
        self.assert_unavailable(store)
        self.assertEqual(store.close(), 0)

        # Reserve a local port without listening so Dummy setup cannot connect.
        with socket.socket() as unused:
            unused.bind(("127.0.0.1", 0))
            address = f"127.0.0.1:{unused.getsockname()[1]}"
            self.assertLess(store.setup_dummy(0, 0, address), 0)
        self.assert_unavailable(store)


class TestP2PStoreLifecycle(unittest.TestCase):
    def setUp(self):
        self.store = MooncakeDistributedStore()
        self.addCleanup(lambda: self.assertEqual(self.store.close(), 0))
        self.config = {
            "local_hostname": "127.0.0.1",
            "metadata_server": "P2PHANDSHAKE",
            "client_rpc_port": 0,
            "start_local_only": True,
            "enable_http_server": False,
            "enable_metric_collection": False,
            "tiered_backend_config": {
                "tiers": [{"type": "DRAM", "capacity": 64 << 20, "priority": 100}]
            },
        }

    def test_buffer_handle_survives_close(self):
        store = self.store
        self.assertEqual(store.setup(self.config), 0)
        self.assertEqual(store.get_service_state(), "LOCAL_ONLY")
        self.assertEqual(store.put("live", b"data"), 0)
        handle = store.get_buffer("live")
        self.assertIsNotNone(handle)
        self.assertEqual(store.close(), 0)
        self.assertEqual(bytes(handle), b"data")

    def test_batch_remove_local_only_preserves_order_and_duplicates(self):
        store = self.store
        self.assertEqual(store.setup(self.config), 0)
        self.assertEqual(store.batch_remove([]), [])
        keys = ["target.*", "target.keep", "last"]
        self.assertEqual(store.put_batch(keys, [b"one", b"keep", b"two"]), 0)
        self.assertEqual(
            store.batch_remove(["target.*", "missing", "target.*", "", "last"]),
            [0, -704, -704, -600, 0],
        )
        self.assertEqual(store.batch_is_exist(keys), [0, 1, 0])
        self.assertEqual(store.get("target.keep"), b"keep")

    def test_batch_remove_after_master_discovery_failure(self):
        # Fail discovery before connecting, even when Redis support is enabled.
        config = self.config | {
            "start_local_only": False,
            "master_server_addr": "redis://127.0.0.1:0",
            "redis_db_index": -1,
        }
        self.assertEqual(self.store.setup(config), 0)
        self.assertEqual(self.store.put("local", b"value"), 0)
        self.assertEqual(self.store.batch_remove(["missing", "local"], True), [-704, 0])
        self.assertEqual(self.store.is_exist("local"), 0)


class TestP2PDistributedObjectStore(unittest.TestCase):
    LOCAL_TRANSFER_MODE = "te"

    @classmethod
    def setUpClass(cls):
        if not hasattr(MooncakeDistributedStore, "setup_p2p_real_client"):
            logging.error("This test requires a P2P Store wheel")
            raise RuntimeError("This test requires a P2P Store wheel")

    def new_store(self, local_buffer_size=16 << 20, **options):
        store = MooncakeDistributedStore()

        def close():
            result = store.close()
            if result != 0:
                logging.error("Store close failed: return code %s", result)
                raise RuntimeError(f"Store close failed: return code {result}")

        self.addCleanup(close)
        result = store.setup_p2p_real_client(
            local_buffer_size=local_buffer_size, **(self.setup_options | options)
        )
        if result != 0:
            logging.error("P2P Store setup failed: return code %s", result)
            raise RuntimeError(f"P2P Store setup failed: return code {result}")
        return store

    def setUp(self):
        self.prefix = f"p2p_python_{uuid.uuid4().hex}"
        tier_capacity = 64 << 20
        if self._testMethodName == "test_concurrent_byte_roundtrips":
            tier_capacity = 1024 << 20
        self.setup_options = {
            "local_hostname": os.getenv("LOCAL_HOSTNAME", "127.0.0.1"),
            "metadata_server": os.getenv("MC_METADATA_SERVER", "P2PHANDSHAKE"),
            "tiered_backend_config_json": json.dumps(
                {
                    "tiers": [
                        {"type": "DRAM", "capacity": tier_capacity, "priority": 100}
                    ],
                }
            ),
            "protocol": os.getenv("PROTOCOL", "tcp"),
            "rdma_devices": os.getenv("DEVICE_NAME", ""),
            "master_server_addr": os.getenv("MASTER_SERVER", "127.0.0.1:50051"),
            "client_rpc_port": 0,
            "client_rpc_thread_num": 2,
            "local_transfer_mode": self.LOCAL_TRANSFER_MODE,
            "local_io_worker_num": 2,
            "te_async_poll_worker_num": 2,
            "business_coro_worker_num": 2,
            "async_sender_thread_count": 0,
            "enable_http_server": False,
            "enable_metric_collection": False,
            "p2p_transfer_direction_mode": "reverse",
            "runtime_config": json.dumps({"write": {"remote_weight": 0.0}}),
        }
        self.store = self.new_store()

    def key(self, suffix):
        return f"{self.prefix}_{suffix}"

    @contextmanager
    def registered_buffer(self, size):
        buffer = (ctypes.c_ubyte * size)()
        pointer = ctypes.addressof(buffer)
        self.assertEqual(self.store.register_buffer(pointer, size), 0)
        try:
            yield buffer, pointer
        finally:
            # Keep the ctypes owner alive until unregistration completes.
            result = self.store.unregister_buffer(pointer)
            if result != 0:
                logging.error(
                    "P2P buffer unregistration failed: return code %s", result
                )
                raise RuntimeError(
                    f"P2P buffer unregistration failed: return code {result}"
                )

    def test_zero_local_buffer_uses_default_pool(self):
        store = self.new_store(local_buffer_size=0)
        key = self.key("default_pool")
        value = b"zero selects the P2P default pool"
        self.assertEqual(store.put(key, value), 0)
        self.assertEqual(store.get(key), value)
        self.assertEqual(store.get_size(key), len(value))

    def test_explicit_none_keeps_the_default_engine_path_working(self):
        store = self.new_store(engine=None)
        key = self.key("none_engine")
        value = b"self-owned\x00engine"
        self.assertEqual(store.put(key, value), 0)
        self.assertEqual(store.get(key), value)

    def test_borrowed_engine_remains_usable_after_store_close(self):
        owner = TransferEngine()
        self.assertEqual(
            owner.initialize(
                "127.0.0.1:0", self.setup_options["metadata_server"], "tcp", ""
            ),
            0,
        )
        store = self.new_store(engine=owner.get_engine())
        try:
            key = self.key("borrowed_engine")
            value = b"borrowed\x00engine"
            self.assertEqual(store.put(key, value), 0)
            self.assertEqual(store.get(key), value)
        finally:
            self.assertEqual(store.close(), 0)
        region = ctypes.create_string_buffer(4096)
        address = ctypes.addressof(region)
        self.assertEqual(owner.register_memory(address, len(region)), 0)
        self.assertEqual(owner.unregister_memory(address), 0)

    def test_close_and_setup_again(self):
        self.assertEqual(self.store.get_service_state(), "ONLINE")
        before = self.key("before_close")
        self.assertEqual(self.store.put(before, b"before"), 0)
        self.assertEqual(self.store.get(before), b"before")
        result = self.store.close()
        if result != 0:
            logging.error("Store close failed: return code %s", result)
        self.assertEqual(result, 0)

        self.assertEqual(self.store.get_service_state(), "")
        self.assertLess(self.store.get_size(before), 0)
        self.assertEqual(self.store.get_replica_desc(before), [])
        self.assertEqual(self.store.batch_remove([before, "missing"]), [-600, -600])

        # Reuse the Python wrapper; setup creates a new native Real client.
        result = self.store.setup_p2p_real_client(
            local_buffer_size=16 << 20, **self.setup_options
        )
        if result != 0:
            logging.error("P2P Store setup failed: return code %s", result)
            raise RuntimeError(f"P2P Store setup failed: return code {result}")
        self.assertEqual(self.store.get_service_state(), "ONLINE")
        after = self.key("after_setup")
        self.assertEqual(self.store.put(after, b"after"), 0)
        self.assertEqual(self.store.get(after), b"after")

    def test_get_hostname_reports_endpoint(self):
        host, separator, port = self.store.get_hostname().rpartition(":")
        self.assertTrue(host)
        self.assertEqual(separator, ":")
        self.assertGreater(int(port), 0)
        self.assertLessEqual(int(port), 65535)

    def test_bytes_roundtrip(self):
        key = self.key("bytes")
        value = b"first\x00second\xff" * 31
        self.assertEqual(self.store.put(key, value), 0)
        self.assertEqual(self.store.is_exist(key), 1)
        self.assertEqual(self.store.get_size(key), len(value))
        self.assertEqual(self.store.get(key), value)
        self.assertEqual(self.store.put(key, value), 0)
        self.assertEqual(self.store.get(key), value)
        self.assertEqual(self.store.get(self.key("missing")), b"")

    def test_put_typed_buffer_stores_all_bytes(self):
        key = self.key("typed_buffer")
        batch_keys = [self.key("typed_batch"), self.key("byte_batch")]
        value = array("f", [1.5] * 1024)
        expected = value.tobytes()
        self.assertEqual(len(expected), 4 * len(value))

        self.assertEqual(self.store.put(key, value), 0)
        self.assertEqual(self.store.get_size(key), len(expected))
        self.assertEqual(self.store.get(key), expected)

        self.assertEqual(
            self.store.put_batch(batch_keys, [value, bytearray(expected)]), 0
        )
        for batch_key in batch_keys:
            self.assertEqual(self.store.get_size(batch_key), len(expected))
            self.assertEqual(self.store.get(batch_key), expected)

        strided_key = self.key("typed_strided")
        with self.assertRaises(ValueError):
            self.store.put(strided_key, memoryview(expected)[::2])
        self.assertEqual(self.store.is_exist(strided_key), 0)

    def test_put_parts_basic(self):
        key = self.key("put_parts")
        first, second = b"Hello, ", b"Parts!"
        expected = first + second

        self.assertEqual(self.store.put_parts(key, first, second), 0)

        handle = self.store.get_buffer(key)
        self.assertIsNotNone(handle)
        self.assertEqual(handle.size(), len(expected))
        self.assertEqual(bytes(handle), expected)

    def test_batch_remove_matches_single_remove(self):
        for force in (False, True):
            with self.subTest(force=force):
                single, first, missing, last = [
                    self.key(f"{name}_{force}")
                    for name in ("single", "first", "missing", "last")
                ]
                self.assertEqual(
                    self.store.put_batch([single, first, last], [b"a", b"b", b"c"]), 0
                )
                success = self.store.remove(single, force)
                absent = self.store.remove(missing, force)
                self.assertEqual((success, absent), (0, -704))
                self.assertEqual(
                    self.store.batch_remove([first, missing, last], force=force),
                    [success, absent, success],
                )
                self.assertEqual(self.store.batch_is_exist([first, last]), [0, 0])

    def test_batch_is_exist_preserves_order(self):
        first, second, missing = [
            self.key(name) for name in ("first", "second", "missing")
        ]
        self.assertEqual(self.store.put_batch([first, second], [b"one", b"second"]), 0)
        self.assertEqual(
            self.store.batch_is_exist([second, missing, first, second]), [1, 0, 1, 1]
        )
        self.assertEqual(self.store.batch_is_exist([]), [])

    def test_registered_buffer_roundtrip_and_short_read(self):
        key = self.key("registered")
        value = b"registered\x00payload" * 17
        capacity = len(value) + 32
        with self.registered_buffer(capacity) as (buffer, pointer):
            ctypes.memmove(pointer, value, len(value))
            self.assertEqual(self.store.put_from(key, pointer, len(value)), 0)
            self.assertEqual(self.store.get(key), value)

            ctypes.memset(pointer, 0x5A, capacity)
            self.assertEqual(self.store.get_into(key, pointer, capacity), len(value))
            self.assertEqual(bytes(buffer[: len(value)]), value)
            self.assertEqual(bytes(buffer[len(value) :]), b"Z" * 32)

            ctypes.memset(pointer, 0x5A, capacity)
            self.assertLess(self.store.get_into(key, pointer, len(value) - 1), 0)
            self.assertEqual(bytes(buffer), b"Z" * capacity)

    def test_batch_buffer_roundtrip_preserves_order(self):
        keys = [self.key("batch_first"), self.key("batch_second")]
        values = [b"first\x00value", b"a longer second value"]
        spacing = 4096
        with self.registered_buffer(2 * spacing) as (buffer, pointer):
            pointers = [pointer, pointer + spacing]
            sizes = [len(value) for value in values]
            for address, value in zip(pointers, values):
                ctypes.memmove(address, value, len(value))
            self.assertEqual(self.store.batch_put_from(keys, pointers, sizes), [0, 0])
            self.assertEqual(
                self.store.get_batch(list(reversed(keys))), list(reversed(values))
            )

            ctypes.memset(pointer, 0x5A, 2 * spacing)
            results = self.store.batch_get_into(
                list(reversed(keys)), pointers, [spacing] * 2
            )
            self.assertEqual(results, list(reversed(sizes)))
            for index, value in enumerate(reversed(values)):
                offset = index * spacing
                self.assertEqual(bytes(buffer[offset : offset + len(value)]), value)
                self.assertEqual(
                    bytes(buffer[offset + len(value) : offset + spacing]),
                    b"Z" * (spacing - len(value)),
                )

    def test_batch_read_keeps_successes_when_one_buffer_is_short(self):
        keys = [self.key("short"), self.key("fits")]
        values = [b"first value", b"second value"]
        self.assertEqual(self.store.put_batch(keys, values), 0)
        spacing = 4096
        with self.registered_buffer(2 * spacing) as (buffer, pointer):
            ctypes.memset(pointer, 0x5A, 2 * spacing)
            results = self.store.batch_get_into(
                keys, [pointer, pointer + spacing], [len(values[0]) - 1, spacing]
            )
            self.assertEqual(len(results), 2)
            self.assertLess(results[0], 0)
            self.assertEqual(results[1], len(values[1]))
            self.assertEqual(bytes(buffer[:spacing]), b"Z" * spacing)
            self.assertEqual(
                bytes(buffer[spacing : spacing + len(values[1])]), values[1]
            )
            self.assertEqual(
                bytes(buffer[spacing + len(values[1]) :]),
                b"Z" * (spacing - len(values[1])),
            )

    def test_get_batch_preserves_input_positions(self):
        first, second, missing = [
            self.key(name) for name in ("first", "second", "missing")
        ]
        first_value, second_value = b"first\x00value", b"second\xffvalue"
        self.assertEqual(
            self.store.put_batch([first, second], [first_value, second_value]), 0
        )

        self.assertEqual(self.store.get_batch([]), [])
        self.assertEqual(self.store.get_batch([first]), [first_value])
        self.assertEqual(
            self.store.get_batch([second, first]), [second_value, first_value]
        )
        self.assertEqual(self.store.get_batch([missing]), [b""])
        self.assertEqual(self.store.get_batch([missing, missing]), [b"", b""])
        self.assertEqual(
            self.store.get_batch([second, missing, first, second]),
            [second_value, b"", first_value, second_value],
        )

    def test_batch_get_buffer_preserves_missing_positions(self):
        first, second, missing = [
            self.key(name) for name in ("first", "second", "missing")
        ]
        self.assertEqual(
            self.store.put_batch([first, second], [b"first", b"second value"]), 0
        )
        results = self.store.batch_get_buffer([second, missing, first])
        self.assertEqual(len(results), 3)
        for index, value in ((0, b"second value"), (2, b"first")):
            self.assertIsNotNone(results[index])
            self.assertEqual(results[index].size(), len(value))
            self.assertEqual(bytes(results[index]), value)
        self.assertIsNone(results[1])
        self.assertEqual(self.store.batch_get_buffer([]), [])
        self.assertEqual(self.store.batch_get_buffer([missing]), [None])

    def test_mismatched_batch_arrays_have_no_side_effects(self):
        keys = [self.key("reject_first"), self.key("reject_second")]
        with self.registered_buffer(4096) as (buffer, pointer):
            ctypes.memset(pointer, 0x5A, len(buffer))
            results = self.store.batch_put_from(keys, [pointer], [16])
            self.assertEqual(len(results), len(keys))
            self.assertTrue(all(result < 0 for result in results), results)
            self.assertEqual(self.store.batch_is_exist(keys), [0, 0])

            self.assertEqual(self.store.put(keys[0], b"existing value"), 0)
            results = self.store.batch_get_into(keys, [pointer], [len(buffer)])
            self.assertEqual(len(results), len(keys))
            self.assertTrue(all(result < 0 for result in results), results)
            self.assertEqual(bytes(buffer), b"Z" * len(buffer))
            self.assertEqual(self.store.get(keys[0]), b"existing value")
            self.assertEqual(self.store.batch_put_from([], [], []), [])
            self.assertEqual(self.store.batch_get_into([], [], []), [])

    def test_concurrent_byte_roundtrips(self):
        num_threads = 8
        operations_per_thread = 100
        value_size = 1 << 20
        values = [os.urandom(value_size) for _ in range(num_threads)]

        def put_worker(worker_id):
            for index in range(operations_per_thread):
                key = self.key(f"thread_{worker_id}_{index}")
                self.assertEqual(self.store.put(key, values[worker_id]), 0)

        def get_worker(worker_id):
            for index in range(operations_per_thread):
                key = self.key(f"thread_{worker_id}_{index}")
                result = self.store.get(key)
                self.assertEqual(len(result), value_size)
                self.assertEqual(result, values[worker_id])

        # Finish every write before starting reads. The runner bounds execution;
        # the executor joins workers before fixture cleanup.
        with ThreadPoolExecutor(max_workers=num_threads) as executor:
            futures = [
                executor.submit(put_worker, index) for index in range(num_threads)
            ]
            for future in futures:
                future.result()
            futures = [
                executor.submit(get_worker, index) for index in range(num_threads)
            ]
            for future in futures:
                future.result()


class TestP2PDistributedObjectStoreMemcpy(TestP2PDistributedObjectStore):
    LOCAL_TRANSFER_MODE = "memcpy"


if __name__ == "__main__":
    unittest.main(verbosity=2, failfast=True)
