"""Regression tests for TransferEngine calls made before initialize()."""

import ctypes
import gc
import os
import resource
import subprocess
import sys
import unittest

PEER = "127.0.0.1:1"


def calls(addr, size):
    scatter = (PEER, [addr], [size], [addr], [size], [[0]], [[0]], [[16]])
    return {
        "get_rpc_port": ((), -1),
        "register_memory": ((addr, size), -1),
        "unregister_memory": ((addr,), -1),
        "batch_register_memory": (([addr], [size]), -1),
        "batch_unregister_memory": (([addr],), -1),
        "allocate_managed_buffer": ((1024,), 0),
        # This object owns no managed buffer; only the failure value matters.
        "free_managed_buffer": ((addr, 1024), -1),
        "free_large_managed_buffer": ((addr, 1 << 30), -1),
        "get_notifies": ((), []),
        "get_first_buffer_address": ((PEER,), 0),
        "transfer_sync_write": ((PEER, addr, addr, 16), -1),
        "transfer_sync_read": ((PEER, addr, addr, 16), -1),
        "batch_transfer_sync_write": ((PEER, [addr], [addr], [16]), -1),
        "batch_transfer_sync_read": ((PEER, [addr], [addr], [16]), -1),
        "batch_transfer_async_write": ((PEER, [addr], [addr], [16]), 0),
        "batch_transfer_async_read": ((PEER, [addr], [addr], [16]), 0),
        "transfer_submit_write": ((PEER, addr, addr, 16), 0),
        "submit_scatter_write": (scatter, "failed ticket"),
        "submit_scatter_read": (scatter, "failed ticket"),
        "scatter_transfer_sync_write_with_ticket": (scatter, "failed ticket"),
        "scatter_transfer_sync_read_with_ticket": (scatter, "failed ticket"),
    }


def run_child(name):
    from mooncake.engine import TransferEngine

    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    engine = TransferEngine()
    if name != "destroy":
        buf = ctypes.create_string_buffer(4096)
        args, expected = calls(ctypes.addressof(buf), ctypes.sizeof(buf))[name]
        method = "free_managed_buffer" if name == "free_large_managed_buffer" else name
        result = getattr(engine, method)(*args)
        if expected == "failed ticket":
            assert result is not None, name
            assert int(result.status) == -1, (name, result.status)
            assert result.drained, name
        else:
            assert result == expected, (name, result, expected)
    del engine
    gc.collect()


class TestUninitializedTransferEngine(unittest.TestCase):
    def test_calls_before_initialize_return_failure(self):
        # Use a subprocess per call so that a regression that segfaults fails
        # this test without taking down the test runner.
        failures = []
        for name in [*calls(0, 0), "destroy"]:
            proc = subprocess.run(
                [sys.executable, os.path.abspath(__file__), "--child", name],
                capture_output=True,
                text=True,
                timeout=60,
            )
            if proc.returncode != 0:
                failures.append(
                    f"{name}: exit code {proc.returncode}\n{proc.stdout}{proc.stderr}"
                )
        self.assertEqual(failures, [], "\n".join(failures))

    def test_initialized_engine_still_works(self):
        from mooncake.engine import TransferEngine

        engine = TransferEngine()
        self.assertEqual(engine.initialize("127.0.0.1", "P2PHANDSHAKE", "tcp", ""), 0)
        self.assertGreater(engine.get_rpc_port(), 0)
        buf = ctypes.create_string_buffer(4096)
        addr = ctypes.addressof(buf)
        self.assertEqual(engine.register_memory(addr, ctypes.sizeof(buf)), 0)
        self.assertEqual(engine.unregister_memory(addr), 0)
        managed = engine.allocate_managed_buffer(1024)
        self.assertNotEqual(managed, 0)
        self.assertEqual(engine.free_managed_buffer(managed, 1024), 0)
        self.assertEqual(engine.get_notifies(), [])


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--child":
        run_child(sys.argv[2])
    else:
        unittest.main()
