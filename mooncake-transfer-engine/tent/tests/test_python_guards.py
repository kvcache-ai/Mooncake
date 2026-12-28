"""Check that guard exits return safely and preserve Python exceptions."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import tent


class PythonGuardTest(unittest.TestCase):
    def test_config_report_is_a_startup_snapshot(self):
        overrides = {
            "MC_TENT_CONF": '{"log_level":"info"}',
            "MC_BATCH_SUBMIT_THREADS": "2",
            "MC_BATCH_SUBMIT_MIN_SIZE": "8",
        }
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "tent.json"
            path.write_text(
                json.dumps(
                    {
                        "rpc_server_hostname": "127.0.0.1",
                        "batch_submit": {"min_descriptors": 4},
                        "metrics": {"enabled": False},
                    }
                )
            )
            with patch.dict(os.environ, overrides):
                engine = tent.TransferEngine(str(path))
            path.unlink()
            self.assertTrue(engine.available())
            report = engine.get_config_report()
            self.assertEqual(report["schema_version"], 1)
            settings = report["settings"]
            self.assertEqual(
                settings["mooncake.tent.rpc_server_port"]["effective"],
                engine.get_rpc_server_port(),
            )
            minimum = settings["mooncake.tent.batch_submit.min_descriptors"]
            self.assertEqual(minimum["source"], "MC_BATCH_SUBMIT_MIN_SIZE")
            self.assertEqual(minimum["effective"], 8)
            self.assertEqual(
                minimum["history"][-1], {"source": "caller_config", "value": 4}
            )
            snapshot = json.dumps(report, sort_keys=True)
            minimum["history"].clear()
            self.assertEqual(
                json.dumps(engine.get_config_report(), sort_keys=True), snapshot
            )

            failed = tent.TransferEngine(str(path))
            self.assertFalse(failed.available())
            with self.assertRaises(tent.TentException):
                failed.get_config_report()

    def test_context_manager_exits(self):
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory) / "tent.json"
            config.write_text(
                json.dumps(
                    {
                        "metadata_type": "p2p",
                        "rpc_server_hostname": "127.0.0.1",
                        "rpc_server_port": 0,
                        "transports": {
                            "tcp": {"enable": True},
                            "hp_tcp": {"enable": False},
                            "rdma": {"enable": False},
                            "shm": {"enable": False},
                        },
                    }
                )
            )
            engine = tent.TransferEngine(str(config))
            self.assertTrue(engine.available())
            for name, allocate in (
                ("memory", lambda: engine.allocate_memory_guard(4096)),
                ("batch", lambda: engine.allocate_batch_guard(1)),
            ):
                with self.subTest(guard=name, exit="normal"):
                    with allocate():
                        pass
                with self.subTest(guard=name, exit="exception"):
                    expected = ValueError("exception from the with body")
                    with self.assertRaises(ValueError) as raised:
                        with allocate():
                            raise expected
                    self.assertIs(raised.exception, expected)

    def test_memory_guard_can_retry_after_rdma_unregister(self):
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory) / "tent.json"
            config.write_text(
                json.dumps(
                    {
                        "metadata_type": "p2p",
                        "rpc_server_hostname": "127.0.0.1",
                        "rpc_server_port": 0,
                        "transports": {"rdma": {"enable": True}},
                    }
                )
            )
            engine = tent.TransferEngine(str(config))
            self.assertTrue(engine.available())
            if not json.loads(engine.get_local_topology())["nics"]:
                self.skipTest("requires an RDMA device")

            guard = engine.allocate_memory_guard(4096, "cpu:0")
            addr = guard.address()
            options = tent.MemoryOptions()
            options.type = tent.TransportType.RDMA
            try:
                engine.register_local_memory_ex(addr, guard.size(), options)
            except tent.InvalidArgumentError as exc:
                if "No available transport" in str(exc):
                    self.skipTest("requires an available RDMA transport")
                raise

            try:
                with self.assertRaisesRegex(
                    tent.InvalidArgumentError, "Unregister local memory"
                ):
                    with guard:
                        pass
                self.assertEqual(guard.address(), addr)

                expected = ValueError("exception from the with body")
                with self.assertRaises(ValueError) as raised:
                    with guard:
                        raise expected
                self.assertIs(raised.exception, expected)
                self.assertEqual(guard.address(), addr)
            finally:
                engine.unregister_local_memory(addr, guard.size())

            with guard as retry_addr:
                self.assertEqual(retry_addr, addr)
            self.assertEqual(guard.address(), 0)


if __name__ == "__main__":
    unittest.main()
