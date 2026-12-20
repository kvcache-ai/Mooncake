import ctypes
import os
import time
import unittest

import engine


class RefreshAndAsyncStatusTest(unittest.TestCase):
    def _init_pair(self):
        target = engine.TransferEngine()
        initiator = engine.TransferEngine()
        for te in (target, initiator):
            self.assertEqual(
                te.initialize("127.0.0.1", "P2PHANDSHAKE", "tcp", ""), 0
            )
        peer = f"127.0.0.1:{target.get_rpc_port()}"
        return target, initiator, peer

    def test_refresh_session_updates_cached_descriptor(self):
        target, initiator, peer = self._init_pair()

        old_dst = ctypes.create_string_buffer(256)
        new_dst = ctypes.create_string_buffer(256)
        src = ctypes.create_string_buffer(b"tent-refresh-payload", 256)
        old_addr = ctypes.addressof(old_dst)
        new_addr = ctypes.addressof(new_dst)
        src_addr = ctypes.addressof(src)

        self.assertEqual(target.register_memory(old_addr, 256), 0)
        old_registered = True
        new_registered = False

        def cleanup_target():
            if old_registered:
                target.unregister_memory(old_addr)
            if new_registered:
                target.unregister_memory(new_addr)

        self.addCleanup(cleanup_target)
        self.assertEqual(initiator.register_memory(src_addr, 256), 0)
        self.addCleanup(lambda: initiator.unregister_memory(src_addr))

        # Invalid or uncached peers must fail.
        self.assertNotEqual(initiator.refresh_session(""), 0)
        self.assertNotEqual(initiator.refresh_session(peer), 0)

        # Open and cache peer via an initial transfer.
        self.assertEqual(
            initiator.transfer_sync_write(peer, src_addr, old_addr, 256), 0
        )
        self.assertEqual(old_dst.raw, src.raw)
        self.assertEqual(initiator.get_first_buffer_address(peer), old_addr)

        # Replace the target's registered buffer and refresh cached metadata.
        self.assertEqual(target.unregister_memory(old_addr), 0)
        old_registered = False
        self.assertEqual(target.register_memory(new_addr, 256), 0)
        new_registered = True

        self.assertEqual(initiator.refresh_session(peer), 0)
        self.assertEqual(initiator.get_first_buffer_address(peer), new_addr)
        self.assertEqual(
            initiator.transfer_sync_write(peer, src_addr, new_addr, 256), 0
        )
        self.assertEqual(new_dst.raw, src.raw)

        # Repeating refresh on unchanged metadata stays healthy; unreachable fails.
        self.assertEqual(initiator.refresh_session(peer), 0)
        self.assertNotEqual(initiator.refresh_session("127.0.0.1:1"), 0)

    def test_completed_async_batch_succeeds_past_timeout_boundary(self):
        prev_timeout = os.environ.get("MC_TRANSFER_TIMEOUT")
        # TransferEnginePy clamps MC_TRANSFER_TIMEOUT to a minimum of 5 seconds.
        os.environ["MC_TRANSFER_TIMEOUT"] = "5"

        def restore_env():
            if prev_timeout is None:
                os.environ.pop("MC_TRANSFER_TIMEOUT", None)
            else:
                os.environ["MC_TRANSFER_TIMEOUT"] = prev_timeout

        self.addCleanup(restore_env)

        target, initiator, peer = self._init_pair()

        dst = ctypes.create_string_buffer(128)
        src = ctypes.create_string_buffer(b"async-status-timeout-boundary", 128)
        read_back = ctypes.create_string_buffer(128)
        dst_addr = ctypes.addressof(dst)
        src_addr = ctypes.addressof(src)
        read_addr = ctypes.addressof(read_back)

        self.assertEqual(target.register_memory(dst_addr, 128), 0)
        self.addCleanup(lambda: target.unregister_memory(dst_addr))
        self.assertEqual(initiator.register_memory(src_addr, 128), 0)
        self.addCleanup(lambda: initiator.unregister_memory(src_addr))
        self.assertEqual(initiator.register_memory(read_addr, 128), 0)
        self.addCleanup(lambda: initiator.unregister_memory(read_addr))

        submit_ts = time.monotonic()
        batch_id = initiator.batch_transfer_async_write(
            peer, [src_addr], [dst_addr], [128]
        )
        self.assertGreater(batch_id, 0)

        # Advance past the 5s transfer timeout window from submit time before
        # polling status. A COMPLETED batch must return 0 instead of falling
        # through into the timeout check and failing with -1.
        deadline = submit_ts + 5.15
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(remaining, 0.25))

        self.assertEqual(initiator.get_batch_transfer_status([batch_id]), 0)
        self.assertEqual(dst.raw, src.raw)

        # Verify normal async read status polling and single-write status check.
        read_batch = initiator.batch_transfer_async_read(
            peer, [read_addr], [dst_addr], [128]
        )
        self.assertGreater(read_batch, 0)
        self.assertEqual(initiator.get_batch_transfer_status([read_batch]), 0)
        self.assertEqual(read_back.raw, src.raw)

        single_batch = initiator.transfer_submit_write(
            peer, src_addr, dst_addr, 128
        )
        self.assertGreater(single_batch, 0)
        poll_deadline = time.monotonic() + 5.0
        status = 0
        while status == 0 and time.monotonic() < poll_deadline:
            status = initiator.transfer_check_status(single_batch)
            if status == 0:
                time.sleep(0.005)
        self.assertEqual(status, 1)


if __name__ == "__main__":
    unittest.main()
