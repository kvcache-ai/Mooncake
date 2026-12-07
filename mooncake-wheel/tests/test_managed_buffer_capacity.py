"""CPU TCP coverage for managed-buffer pool refills."""

import os
import subprocess
import sys
import unittest

from mooncake.engine import TransferEngine

MIB = 1024 * 1024
CAPACITY_ENV = "MC_MANAGED_BUFFER_CAPACITY"
TCP_ARGS = ("127.0.0.1", "P2PHANDSHAKE", "tcp", "")


class TestManagedBufferCapacity(unittest.TestCase):
    def test_capacity(self):
        # GlobalConfig reads the environment once per process.
        cases = [
            (None, "check_lazy_initialization"),
            (str(8 * 1024), "check_lazy_initialization"),
            (str(768 * MIB), "check_lazy_initialization"),
            (str(2 * MIB), "check_allocations"),
        ]
        for value in ("0", "2097152x", "12288", str(257 * MIB), str(1 << 64)):
            cases.append((value, "check_invalid_capacity"))
        for value, case in cases:
            with self.subTest(value=value):
                env = dict(os.environ, MC_FORCE_TCP="1")
                for key in ("MC_USE_TENT", "MC_USE_TEV1", CAPACITY_ENV):
                    env.pop(key, None)
                if value is not None:
                    env[CAPACITY_ENV] = value
                result = subprocess.run(
                    [sys.executable, __file__, f"{type(self).__name__}.{case}"],
                    env=env,
                    capture_output=True,
                    text=True,
                    timeout=60,
                )
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def check_lazy_initialization(self):
        engine = TransferEngine()
        self.assertEqual(engine.initialize(*TCP_ARGS), 0)
        segment = f"127.0.0.1:{engine.get_rpc_port()}"
        self.assertEqual(engine.get_first_buffer_address(segment), 0)

    def check_invalid_capacity(self):
        self.assertNotEqual(TransferEngine().initialize(*TCP_ARGS), 0)
        self.assertNotEqual(TransferEngine().initialize_ext(*TCP_ARGS, ""), 0)

    def check_allocations(self):
        engine = TransferEngine()
        self.assertEqual(engine.initialize(*TCP_ARGS), 0)
        segment = f"127.0.0.1:{engine.get_rpc_port()}"
        capacity = 2 * MIB

        # A direct allocation is registered at its own address and free removes it.
        direct = engine.allocate_managed_buffer(capacity + 1)
        self.assertNotEqual(direct, 0)
        self.assertEqual(engine.get_first_buffer_address(segment), direct)
        self.assertEqual(engine.free_managed_buffer(direct, capacity + 1), 0)
        self.assertEqual(engine.get_first_buffer_address(segment), 0)

        whole = engine.allocate_managed_buffer(capacity)
        base = engine.get_first_buffer_address(segment)
        self.assertNotEqual(base, 0)
        self.assertEqual(whole, base)
        self.assertEqual(engine.free_managed_buffer(whole, capacity), 0)
        self.assertEqual(engine.get_first_buffer_address(segment), base)

        half1 = engine.allocate_managed_buffer(MIB - 1)
        half2 = engine.allocate_managed_buffer(MIB)
        self.assertEqual({half1, half2}, {base, base + MIB})

        # The first pool is full. The next full-size request needs another refill.
        full = engine.allocate_managed_buffer(capacity)
        self.assertNotEqual(full, 0)
        self.assertTrue(full + capacity <= base or base + capacity <= full)
        self.assertEqual(engine.free_managed_buffer(half1, MIB - 1), 0)
        self.assertEqual(engine.allocate_managed_buffer(MIB), half1)
        self.assertEqual(engine.free_managed_buffer(half1, MIB), 0)
        self.assertEqual(engine.free_managed_buffer(half2, MIB), 0)
        self.assertEqual(engine.free_managed_buffer(full, capacity), 0)
        self.assertEqual(engine.get_first_buffer_address(segment), base)


if __name__ == "__main__":
    unittest.main()
