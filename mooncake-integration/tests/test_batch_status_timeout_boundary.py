import ctypes
import os
import time
import unittest

import engine


class BatchStatusTimeoutBoundaryTest(unittest.TestCase):
    def test_completed_async_batch_succeeds_past_timeout_boundary(self):
        prev_timeout = os.environ.get("MC_TRANSFER_TIMEOUT")
        prev_force_tcp = os.environ.get("MC_FORCE_TCP")
        # TransferEnginePy clamps MC_TRANSFER_TIMEOUT to a minimum of 5 seconds.
        os.environ["MC_TRANSFER_TIMEOUT"] = "5"
        # Force TCP so CPU-only runners with USE_CUDA=ON do not auto-install
        # NVLink transport and fail register_memory() without a CUDA driver.
        os.environ["MC_FORCE_TCP"] = "1"

        def restore_env():
            if prev_timeout is None:
                os.environ.pop("MC_TRANSFER_TIMEOUT", None)
            else:
                os.environ["MC_TRANSFER_TIMEOUT"] = prev_timeout
            if prev_force_tcp is None:
                os.environ.pop("MC_FORCE_TCP", None)
            else:
                os.environ["MC_FORCE_TCP"] = prev_force_tcp

        self.addCleanup(restore_env)

        target = engine.TransferEngine()
        initiator = engine.TransferEngine()
        for te in (target, initiator):
            self.assertEqual(te.initialize("127.0.0.1", "P2PHANDSHAKE", "tcp", ""), 0)
        peer = f"127.0.0.1:{target.get_rpc_port()}"

        dst = ctypes.create_string_buffer(128)
        src = ctypes.create_string_buffer(b"batch-status-timeout-boundary", 128)
        dst_addr = ctypes.addressof(dst)
        src_addr = ctypes.addressof(src)

        self.assertEqual(target.register_memory(dst_addr, 128), 0)
        self.addCleanup(lambda: target.unregister_memory(dst_addr))
        self.assertEqual(initiator.register_memory(src_addr, 128), 0)
        self.addCleanup(lambda: initiator.unregister_memory(src_addr))

        submit_ts = time.monotonic()
        batch_id = initiator.batch_transfer_async_write(
            peer, [src_addr], [dst_addr], [128]
        )
        self.assertGreater(batch_id, 0)

        deadline = submit_ts + 5.15
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(remaining, 0.25))

        self.assertEqual(initiator.get_batch_transfer_status([batch_id]), 0)
        self.assertEqual(dst.raw, src.raw)


if __name__ == "__main__":
    unittest.main()
