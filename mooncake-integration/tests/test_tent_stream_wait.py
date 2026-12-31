import array
import ctypes
import os
import subprocess
import sys
import time
import unittest

import engine

ERR_INVALID_ARGUMENT = -1
ERR_NOT_IMPLEMENTED = -303
FAKE_NONZERO_PTR = 0x1000


def _wait_for_batch(
    te: engine.TransferEngine, batch_id: int, timeout_s: float = 10.0
) -> int:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        rc = te.transfer_check_status(batch_id)
        if rc != 0:
            return rc
        time.sleep(0.001)
    raise TimeoutError(f"timed out waiting for batch {batch_id}")


def _run_classic_child() -> None:
    target, initiator = engine.TransferEngine(), engine.TransferEngine()
    assert target.initialize("127.0.0.1", "P2PHANDSHAKE", "tcp", "") == 0
    assert initiator.initialize("127.0.0.1", "P2PHANDSHAKE", "tcp", "") == 0

    peer = f"127.0.0.1:{target.get_rpc_port()}"
    src = ctypes.create_string_buffer(b"classic-stream-wait", 64)
    dst = ctypes.create_string_buffer(64)
    src_addr, dst_addr = ctypes.addressof(src), ctypes.addressof(dst)
    assert target.register_memory(dst_addr, 64) == 0
    assert initiator.register_memory(src_addr, 64) == 0
    try:
        for args in (
            ([src_addr], [dst_addr], [64]),
            ([], [], []),
        ):
            assert (
                initiator.batch_transfer_async_write(
                    peer, *args, producer_event_ptr=FAKE_NONZERO_PTR
                )
                == 0
            )
        assert (
            initiator.transfer_submit_write(
                peer, src_addr, dst_addr, 64, producer_event_ptr=FAKE_NONZERO_PTR
            )
            == 0
        )

        batch_id = initiator.batch_transfer_async_write(
            peer, [src_addr], [dst_addr], [64]
        )
        assert batch_id != 0
        rc = initiator.wait_batch_on_stream(batch_id, FAKE_NONZERO_PTR)
        assert rc == ERR_NOT_IMPLEMENTED, f"expected {ERR_NOT_IMPLEMENTED}, got {rc}"
        assert initiator.get_batch_transfer_status([batch_id]) == 0
        assert dst.raw == src.raw
    finally:
        target.unregister_memory(dst_addr)
        initiator.unregister_memory(src_addr)


class TentStreamWaitTest(unittest.TestCase):
    def setUp(self) -> None:
        self.target, self.initiator = engine.TransferEngine(), engine.TransferEngine()
        for te in (self.target, self.initiator):
            self.assertEqual(te.initialize("127.0.0.1", "P2PHANDSHAKE", "tcp", ""), 0)

        self.peer = f"127.0.0.1:{self.target.get_rpc_port()}"
        self.src = ctypes.create_string_buffer(b"tent-stream-wait-payload", 128)
        self.dst = ctypes.create_string_buffer(128)
        self.src_addr, self.dst_addr = (
            ctypes.addressof(self.src),
            ctypes.addressof(self.dst),
        )
        self.assertEqual(self.target.register_memory(self.dst_addr, 128), 0)
        self.addCleanup(lambda: self.target.unregister_memory(self.dst_addr))
        self.assertEqual(self.initiator.register_memory(self.src_addr, 128), 0)
        self.addCleanup(lambda: self.initiator.unregister_memory(self.src_addr))

    def test_uninitialized_engine_guards(self) -> None:
        uninit = engine.TransferEngine()
        self.assertEqual(
            uninit.wait_batch_on_stream(1, FAKE_NONZERO_PTR), ERR_INVALID_ARGUMENT
        )
        self.assertEqual(
            uninit.batch_transfer_async_write(
                self.peer,
                [self.src_addr],
                [self.dst_addr],
                [128],
                producer_event_ptr=FAKE_NONZERO_PTR,
            ),
            0,
        )
        self.assertEqual(
            uninit.transfer_submit_write(
                self.peer,
                self.src_addr,
                self.dst_addr,
                128,
                producer_event_ptr=FAKE_NONZERO_PTR,
            ),
            0,
        )

    def test_tent_tcp_wait_batch_on_stream_guards(self) -> None:
        self.assertEqual(
            self.initiator.wait_batch_on_stream(0, FAKE_NONZERO_PTR),
            ERR_INVALID_ARGUMENT,
        )
        ctypes.memset(self.dst_addr, 0, 128)
        batch_id = self.initiator.batch_transfer_async_write(
            self.peer, [self.src_addr], [self.dst_addr], [128]
        )
        self.assertNotEqual(batch_id, 0)
        # Default stream and unsupported TCP transport reject without breaking the batch.
        self.assertEqual(
            self.initiator.wait_batch_on_stream(batch_id, 0), ERR_INVALID_ARGUMENT
        )
        self.assertEqual(
            self.initiator.wait_batch_on_stream(batch_id, FAKE_NONZERO_PTR),
            ERR_NOT_IMPLEMENTED,
        )
        self.assertEqual(_wait_for_batch(self.initiator, batch_id), 1)
        self.assertEqual(self.dst.raw, self.src.raw)

    def test_tent_tcp_producer_event_fails_closed(self) -> None:
        src_arr = array.array("Q", [self.src_addr])
        dst_arr = array.array("Q", [self.dst_addr])
        len_arr = array.array("Q", [128])
        cases = [
            (
                "write",
                lambda: self.initiator.batch_transfer_async_write(
                    self.peer,
                    [self.src_addr],
                    [self.dst_addr],
                    [128],
                    producer_event_ptr=FAKE_NONZERO_PTR,
                ),
            ),
            (
                "read",
                lambda: self.initiator.batch_transfer_async_read(
                    self.peer,
                    [self.src_addr],
                    [self.dst_addr],
                    [128],
                    producer_event_ptr=FAKE_NONZERO_PTR,
                ),
            ),
            (
                "write_arrays",
                lambda: self.initiator.batch_transfer_async_write_arrays(
                    self.peer,
                    src_arr,
                    dst_arr,
                    len_arr,
                    producer_event_ptr=FAKE_NONZERO_PTR,
                ),
            ),
            (
                "read_arrays",
                lambda: self.initiator.batch_transfer_async_read_arrays(
                    self.peer,
                    src_arr,
                    dst_arr,
                    len_arr,
                    producer_event_ptr=FAKE_NONZERO_PTR,
                ),
            ),
            (
                "generic",
                lambda: self.initiator.batch_transfer_async(
                    self.peer,
                    [self.src_addr],
                    [self.dst_addr],
                    [128],
                    engine.TransferOpcode.Write,
                    producer_event_ptr=FAKE_NONZERO_PTR,
                ),
            ),
            (
                "submit_write",
                lambda: self.initiator.transfer_submit_write(
                    self.peer,
                    self.src_addr,
                    self.dst_addr,
                    128,
                    producer_event_ptr=FAKE_NONZERO_PTR,
                ),
            ),
            (
                "empty_batch",
                lambda: self.initiator.batch_transfer_async_write(
                    self.peer, [], [], [], producer_event_ptr=FAKE_NONZERO_PTR
                ),
            ),
        ]
        for name, call in cases:
            with self.subTest(case=name):
                self.assertEqual(call(), 0)

    def test_classic_te_rejects_stream_wait_and_producer_event(self) -> None:
        env = os.environ.copy()
        env.pop("MC_USE_TENT", None)
        env.pop("MC_USE_TEV1", None)
        completed = subprocess.run(
            [sys.executable, __file__, "--classic-child"],
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)


if __name__ == "__main__":
    if "--classic-child" in sys.argv:
        _run_classic_child()
    else:
        unittest.main()
