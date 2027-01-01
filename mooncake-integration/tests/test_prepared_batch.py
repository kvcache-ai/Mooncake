import ctypes
import gc
import os
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

import engine


class PreparedBatchTest(unittest.TestCase):
    def setUp(self):
        self.source = engine.TransferEngine()
        self.target = engine.TransferEngine()
        host = os.environ.get("MC_TEST_LOCAL_IP", "127.0.0.1")
        device = os.environ.get("MC_TEST_DEVICE_NAME", "")
        self.protocol = "rdma" if device else "tcp"
        for te in (self.source, self.target):
            self.assertEqual(
                te.initialize(host, "P2PHANDSHAKE", self.protocol, device), 0
            )
        self.peer = f"{host}:{self.target.get_rpc_port()}"
        self.local = ctypes.create_string_buffer(32)
        self.remote = ctypes.create_string_buffer(32)
        for te, buf in ((self.source, self.local), (self.target, self.remote)):
            addr = ctypes.addressof(buf)
            self.assertEqual(te.register_memory(addr, 32), 0)
            self.addCleanup(te.unregister_memory, addr)

    def wait(self, handle):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            status = self.source.check_prepared_batch_status(handle)
            if status != 0:
                self.assertEqual(status, 1)
                return
        self.fail("prepared transfer did not complete")

    def test_repeated_reads_and_writes(self):
        for op in (engine.TransferOpcode.Write, engine.TransferOpcode.Read):
            with self.subTest(op=op):
                local = [ctypes.addressof(self.local) + offset for offset in (1, 16)]
                peer = [ctypes.addressof(self.remote) + offset for offset in (4, 24)]
                lengths = [4, 3]
                self.local.raw = bytes([1]) * 32
                self.remote.raw = bytes([2]) * 32
                handle = self.source.prepare_batch(
                    self.peer, local, peer, lengths, op, transport_hint=self.protocol
                )
                self.assertIsInstance(handle, engine.PreparedBatch)
                self.assertIsInstance(handle, engine.PreparedTransferBatch)
                self.assertEqual(self.local.raw, bytes([1]) * 32)
                self.assertEqual(self.remote.raw, bytes([2]) * 32)
                local.clear()
                peer.clear()
                lengths.clear()
                self.assertEqual(self.source.check_prepared_batch_status(handle), -1)
                for value in range(1, 5):
                    write = op == engine.TransferOpcode.Write
                    src, dst = (
                        (self.local, self.remote)
                        if write
                        else (self.remote, self.local)
                    )
                    a, b = (1, 16) if write else (4, 24)
                    c, d = (4, 24) if write else (1, 16)
                    src.raw = bytes(range(value, value + 32))
                    dst.raw = bytes(32)
                    expected = bytearray(32)
                    expected[c : c + 4] = src.raw[a : a + 4]
                    expected[d : d + 3] = src.raw[b : b + 3]
                    self.assertEqual(self.source.submit_prepared_batch(handle), 0)
                    self.assertEqual(self.source.submit_prepared_batch(handle), -1)
                    self.assertEqual(self.source.free_prepared_batch(handle), -2)
                    self.wait(handle)
                    self.assertEqual(self.source.check_prepared_batch_status(handle), 1)
                    self.assertEqual(dst.raw, bytes(expected))
                self.assertEqual(self.source.free_prepared_batch(handle), 0)
                self.assertEqual(self.source.submit_prepared_batch(handle), -1)
                self.assertEqual(self.source.check_prepared_batch_status(handle), -1)
                self.assertEqual(self.source.free_prepared_batch(handle), -1)

    def test_replays_large_range(self):
        size = 1024 * 1024 + 7
        local, remote = (ctypes.create_string_buffer(size) for _ in range(2))
        for te, buf in ((self.source, local), (self.target, remote)):
            self.assertEqual(te.register_memory(ctypes.addressof(buf), size), 0)
            self.addCleanup(
                lambda te=te, buf=buf: te.unregister_memory(ctypes.addressof(buf))
            )
        handle = self.source.prepare_batch(
            self.peer,
            [ctypes.addressof(local)],
            [ctypes.addressof(remote)],
            [size],
            engine.TransferOpcode.Write,
            transport_hint=self.protocol,
            nic_hint=os.environ.get("MC_TEST_DEVICE_NAME", ""),
        )
        self.assertIsNotNone(handle)
        for value in (0x55, 0xAA):
            local.raw = bytes([value]) * size
            self.assertEqual(self.source.submit_prepared_batch(handle), 0)
            self.wait(handle)
            self.assertEqual(local.raw, remote.raw)
        self.assertEqual(self.source.free_prepared_batch(handle), 0)

    def test_one_submitter_and_engine_ownership(self):
        handle = self.source.prepare_batch(
            self.peer,
            [ctypes.addressof(self.local)],
            [ctypes.addressof(self.remote)],
            [32],
            engine.TransferOpcode.Write,
        )
        self.assertIsNotNone(handle)
        self.assertEqual(self.target.submit_prepared_batch(handle), -1)
        self.assertEqual(self.target.check_prepared_batch_status(handle), -1)
        self.assertEqual(self.target.free_prepared_batch(handle), -1)
        with ThreadPoolExecutor(4) as pool:
            results = list(pool.map(self.source.submit_prepared_batch, [handle] * 8))
        self.assertEqual(results.count(0), 1)
        self.assertEqual(results.count(-1), 7)
        self.wait(handle)
        self.assertEqual(self.source.free_prepared_batch(handle), 0)

    def test_reinitialize_with_live_handle(self):
        handle = self.source.prepare_batch(
            self.peer,
            [ctypes.addressof(self.local)],
            [ctypes.addressof(self.remote)],
            [32],
            engine.TransferOpcode.Write,
        )
        self.assertIsNotNone(handle)
        host = os.environ.get("MC_TEST_LOCAL_IP", "127.0.0.1")
        args = (
            host,
            "P2PHANDSHAKE",
            self.protocol,
            os.environ.get("MC_TEST_DEVICE_NAME", ""),
        )
        self.assertEqual(self.source.initialize(*args), -1)
        self.assertEqual(self.source.submit_prepared_batch(handle), 0)
        self.assertEqual(self.source.initialize_ext(*args, ""), -1)
        self.wait(handle)
        self.assertEqual(self.source.initialize(*args), -1)
        self.assertEqual(self.source.free_prepared_batch(handle), 0)

    def test_dropped_submission_drains_before_reinitialize(self):
        host = os.environ.get("MC_TEST_LOCAL_IP", "127.0.0.1")
        device = os.environ.get("MC_TEST_DEVICE_NAME", "")
        args = (host, "P2PHANDSHAKE", self.protocol, device)
        source = engine.TransferEngine()
        self.assertEqual(source.initialize(*args), 0)
        self.local.raw = bytes(range(32))
        addr = ctypes.addressof(self.local)
        self.assertEqual(source.register_memory(addr, 32), 0)
        handle = source.prepare_batch(
            self.peer,
            [addr],
            [ctypes.addressof(self.remote)],
            [32],
            engine.TransferOpcode.Write,
        )
        self.assertIsNotNone(handle)
        self.assertEqual(source.submit_prepared_batch(handle), 0)
        del handle
        gc.collect()
        deadline = time.monotonic() + 10
        while source.initialize(*args) != 0:
            if time.monotonic() >= deadline:
                self.fail("abandoned prepared batch was never reclaimed")
            time.sleep(0.001)
        self.assertEqual(self.remote.raw, self.local.raw)

    def test_invalid_and_unsubmitted_batches(self):
        a, b = ctypes.addressof(self.local), ctypes.addressof(self.remote)
        for local, peer, sizes in (([a], [], [32]), ([a], [b], [0]), ([0], [b], [32])):
            self.assertIsNone(
                self.source.prepare_batch(
                    self.peer, local, peer, sizes, engine.TransferOpcode.Read
                )
            )
        handle = self.source.prepare_batch(
            self.peer, [a], [b], [32], engine.TransferOpcode.Read
        )
        self.assertEqual(self.source.free_prepared_batch(handle), 0)
        empty = self.source.prepare_batch(
            self.peer, [], [], [], engine.TransferOpcode.Write
        )
        self.assertEqual(self.source.submit_prepared_batch(empty), 0)
        self.wait(empty)
        self.assertEqual(self.source.free_prepared_batch(empty), 0)


if __name__ == "__main__":
    unittest.main()
