"""Exercise prepared batch lifetimes against classic TCP using CPU buffers."""

import ctypes
import multiprocessing
import os
import signal
import unittest
from contextlib import contextmanager
from time import monotonic, sleep
from unittest.mock import patch

from mooncake.engine import Read, TransferEngine, Write

_TCP_INIT_ARGS = ("127.0.0.1", "P2PHANDSHAKE", "tcp", "")


def _new_tcp_engine():
    engine = TransferEngine()
    if engine.initialize(*_TCP_INIT_ARGS) != 0:
        raise RuntimeError("Failed to initialize TCP TransferEngine")
    return engine


def _serve_buffer(connection, size):
    engine = _new_tcp_engine()
    destination = ctypes.create_string_buffer(size)
    address = ctypes.addressof(destination)
    if engine.register_memory(address, size) != 0:
        raise RuntimeError("Failed to register TCP destination")
    connection.send((f"127.0.0.1:{engine.get_rpc_port()}", address))
    while connection.recv() == "read":
        connection.send_bytes(destination.raw)
    engine.unregister_memory(address)


@contextmanager
def _tcp_receiver(size):
    context = multiprocessing.get_context("spawn")
    parent, child = context.Pipe()
    receiver = context.Process(target=_serve_buffer, args=(child, size))
    receiver.start()
    child.close()
    try:
        if not parent.poll(10):
            raise TimeoutError("TCP receiver did not register its buffer")
        peer, address = parent.recv()
        yield receiver, parent, peer, address
    finally:
        if receiver.is_alive():
            parent.send("close")
        receiver.join(10)
        if receiver.is_alive():
            receiver.kill()
            receiver.join()
        parent.close()


@contextmanager
def _paused(receiver):
    os.kill(receiver.pid, signal.SIGSTOP)
    try:
        _, state = os.waitpid(receiver.pid, os.WUNTRACED)
        if not os.WIFSTOPPED(state):
            raise RuntimeError("TCP receiver did not stop")
        yield
    finally:
        os.kill(receiver.pid, signal.SIGCONT)


class TestPreparedTransferBatchCPU(unittest.TestCase):
    def _poll(self, engine, batch, expected, timeout=8):
        end = monotonic() + timeout
        while monotonic() < end:
            status = engine.check_prepared_batch_status(batch)
            if status in expected:
                return status
            sleep(0.005)
        self.fail(f"prepared status did not reach {expected}, last status {status}")

    def _check_payload(self, receiver, payload):
        receiver.send("read")
        self.assertTrue(receiver.poll(10), "TCP receiver did not return its buffer")
        self.assertEqual(receiver.recv_bytes(), payload)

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
        local = ctypes.create_string_buffer(4096)
        address = ctypes.addressof(local)
        with _tcp_receiver(len(local)) as (receiver, _, peer, remote_address):
            source = _new_tcp_engine()
            self.assertEqual(source.register_memory(address, len(local)), 0)
            plan = source.prepare_batch(
                peer, [address], [remote_address], [len(local)], Write
            )
            self.assertIsNotNone(plan)
            self.assertEqual(source.submit_prepared_batch(plan), 0)
            self.assertEqual(self._poll(source, plan, {-1, 1}), 1)
            with _paused(receiver):
                self.assertEqual(source.submit_prepared_batch(plan), 0)
                self.assertEqual(self._poll(source, plan, {-2, -1, 1}), -2)
                self.assertEqual(source.submit_prepared_batch(plan), -1)
                self.assertEqual(source.free_prepared_batch(plan), -1)
            self.assertEqual(self._poll(source, plan, {-1, 1}), -1)
            self.assertEqual(source.free_prepared_batch(plan), 0)
            self.assertEqual(source.unregister_memory(address), 0)

    @unittest.skipUnless(hasattr(signal, "SIGSTOP"), "requires POSIX process stop")
    @patch.dict("os.environ", MC_FORCE_TCP="1")
    def test_reinitialize_keeps_the_original_prepared_batch_pollable(self):
        local = ctypes.create_string_buffer(4096)
        address = ctypes.addressof(local)
        with _tcp_receiver(len(local)) as (receiver, connection, peer, remote):
            source = _new_tcp_engine()
            port = source.get_rpc_port()
            self.assertEqual(source.register_memory(address, len(local)), 0)
            plan = source.prepare_batch(peer, [address], [remote], [len(local)], Write)
            self.assertIsNotNone(plan)

            first = b"A" * len(local)
            local.raw = first
            self.assertEqual(source.submit_prepared_batch(plan), 0)
            self.assertEqual(self._poll(source, plan, {-1, 1}), 1)
            self._check_payload(connection, first)

            second = b"B" * len(local)
            with _paused(receiver):
                local.raw = second
                self.assertEqual(source.submit_prepared_batch(plan), 0)
                self.assertEqual(source.check_prepared_batch_status(plan), 0)
                self.assertEqual(source.initialize(*_TCP_INIT_ARGS), -1)
                self.assertEqual(source.initialize_ext(*_TCP_INIT_ARGS, ""), -1)
                self.assertEqual(source.get_rpc_port(), port)
                self.assertEqual(source.check_prepared_batch_status(plan), 0)
                self.assertEqual(source.free_prepared_batch(plan), -1)

            self.assertEqual(self._poll(source, plan, {-1, 1}), 1)
            self._check_payload(connection, second)
            self.assertEqual(source.initialize(*_TCP_INIT_ARGS), -1)
            self.assertEqual(source.free_prepared_batch(plan), 0)
            self.assertEqual(source.unregister_memory(address), 0)
            self.assertEqual(source.initialize(*_TCP_INIT_ARGS), 0)

    @unittest.skipUnless(hasattr(signal, "SIGSTOP"), "requires POSIX process stop")
    @patch.dict("os.environ", MC_FORCE_TCP="1")
    def test_drop_pending_handle_still_guards_reinitialize_until_drain(self):
        local = ctypes.create_string_buffer(4096)
        address = ctypes.addressof(local)
        with _tcp_receiver(len(local)) as (receiver, connection, peer, remote):
            source = _new_tcp_engine()
            self.assertEqual(source.register_memory(address, len(local)), 0)
            plan = source.prepare_batch(peer, [address], [remote], [len(local)], Write)
            self.assertIsNotNone(plan)
            self.assertEqual(source.submit_prepared_batch(plan), 0)
            self.assertEqual(self._poll(source, plan, {-1, 1}), 1)

            payload = b"Z" * len(local)
            with _paused(receiver):
                local.raw = payload
                self.assertEqual(source.submit_prepared_batch(plan), 0)
                self.assertEqual(source.check_prepared_batch_status(plan), 0)
                del plan
                self.assertEqual(source.initialize(*_TCP_INIT_ARGS), -1)

            deadline = monotonic() + 8
            while source.initialize(*_TCP_INIT_ARGS) != 0:
                if monotonic() >= deadline:
                    self.fail("reinitialize remained blocked after deferred cleanup")
                sleep(0.005)
            self._check_payload(connection, payload)


if __name__ == "__main__":
    unittest.main()
