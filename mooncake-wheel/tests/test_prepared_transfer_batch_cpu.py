"""Exercise prepared batch lifetimes against classic TCP using CPU buffers."""

import ctypes
import multiprocessing
import os
import signal
import unittest
from time import monotonic, sleep
from unittest.mock import patch

from mooncake.engine import Read, TransferEngine, Write


def _new_tcp_engine():
    engine = TransferEngine()
    if engine.initialize("127.0.0.1", "P2PHANDSHAKE", "tcp", "") != 0:
        raise RuntimeError("Failed to initialize TCP TransferEngine")
    return engine


def _serve_buffer(connection, size):
    engine = _new_tcp_engine()
    destination = ctypes.create_string_buffer(size)
    address = ctypes.addressof(destination)
    if engine.register_memory(address, size) != 0:
        raise RuntimeError("Failed to register TCP destination")
    connection.send((f"127.0.0.1:{engine.get_rpc_port()}", address))
    connection.recv()
    engine.unregister_memory(address)


class TestPreparedTransferBatchCPU(unittest.TestCase):
    def _poll(self, engine, batch, expected, timeout=8):
        end = monotonic() + timeout
        while monotonic() < end:
            status = engine.check_prepared_batch_status(batch)
            if status in expected:
                return status
            sleep(0.005)
        self.fail(f"prepared status did not reach {expected}, last status {status}")

    @patch.dict("os.environ", MC_FORCE_TCP="1")
    def test_read_and_write_twice_then_release(self):
        source, target = _new_tcp_engine(), _new_tcp_engine()
        peer = f"127.0.0.1:{target.get_rpc_port()}"
        local = ctypes.create_string_buffer(16)
        remote = ctypes.create_string_buffer(16)
        local_addr, remote_addr = ctypes.addressof(local), ctypes.addressof(remote)
        self.assertEqual(source.register_memory(local_addr, len(local)), 0)
        self.assertEqual(target.register_memory(remote_addr, len(remote)), 0)
        local_ranges = [local_addr, local_addr + 8]
        remote_ranges = [remote_addr + 8, remote_addr]
        for opcode in Read, Write:
            plan = source.prepare_batch(
                peer, local_ranges, remote_ranges, [8, 8], opcode
            )
            self.assertIsNotNone(plan)
            self.assertEqual(target.submit_prepared_batch(plan), -1)
            for byte in 42, 67:
                pattern = bytes([byte] * 8 + [byte + 1] * 8)
                expected = pattern[8:] + pattern[:8]
                src, dst = (remote, local) if opcode == Read else (local, remote)
                src.raw, dst.raw = pattern, bytes(16)
                self.assertEqual(source.submit_prepared_batch(plan), 0)
                # Even if TCP completes immediately, the owner must poll
                # and reap its BatchID before reusing or freeing the plan.
                self.assertEqual(source.submit_prepared_batch(plan), -1)
                self.assertEqual(source.free_prepared_batch(plan), -1)
                self.assertEqual(self._poll(source, plan, {-1, 1}), 1)
                self.assertEqual(source.check_prepared_batch_status(plan), 1)
                self.assertEqual(dst.raw, expected)
            self.assertEqual(source.free_prepared_batch(plan), 0)
            self.assertEqual(source.submit_prepared_batch(plan), -1)
        self.assertIsNone(
            source.prepare_batch(peer, local_ranges, remote_ranges, [8], Write)
        )
        self.assertIsNone(
            source.prepare_batch(peer, local_ranges, remote_ranges, [8, 0], Write)
        )
        self.assertEqual(source.unregister_memory(local_addr), 0)
        self.assertEqual(target.unregister_memory(remote_addr), 0)

    @unittest.skipUnless(hasattr(signal, "SIGSTOP"), "requires POSIX process stop")
    @patch.dict("os.environ", MC_FORCE_TCP="1", MC_TRANSFER_TIMEOUT="5")
    def test_timeout_keeps_batch_pollable_until_peer_drains(self):
        context = multiprocessing.get_context("spawn")
        parent, child = context.Pipe()
        local = ctypes.create_string_buffer(4096)
        address = ctypes.addressof(local)
        receiver = context.Process(target=_serve_buffer, args=(child, len(local)))
        receiver.start()
        child.close()
        stopped = False
        try:
            self.assertTrue(parent.poll(10))
            peer, remote_address = parent.recv()
            source = _new_tcp_engine()
            self.assertEqual(source.register_memory(address, len(local)), 0)
            plan = source.prepare_batch(
                peer, [address], [remote_address], [len(local)], Write
            )
            self.assertIsNotNone(plan)
            self.assertEqual(source.submit_prepared_batch(plan), 0)
            self.assertEqual(self._poll(source, plan, {-1, 1}), 1)
            os.kill(receiver.pid, signal.SIGSTOP)
            _, state = os.waitpid(receiver.pid, os.WUNTRACED)
            stopped = os.WIFSTOPPED(state)
            self.assertTrue(stopped)

            self.assertEqual(source.submit_prepared_batch(plan), 0)
            self.assertEqual(self._poll(source, plan, {-2, -1, 1}), -2)
            self.assertEqual(source.submit_prepared_batch(plan), -1)
            self.assertEqual(source.free_prepared_batch(plan), -1)

            os.kill(receiver.pid, signal.SIGCONT)
            stopped = False
            self.assertEqual(self._poll(source, plan, {-1, 1}), -1)
            self.assertEqual(source.free_prepared_batch(plan), 0)
            self.assertEqual(source.unregister_memory(address), 0)
        finally:
            if stopped:
                os.kill(receiver.pid, signal.SIGCONT)
            if receiver.is_alive():
                parent.send("close")
            receiver.join(10)
            if receiver.is_alive():
                receiver.kill()
                receiver.join()
            parent.close()


if __name__ == "__main__":
    unittest.main()
