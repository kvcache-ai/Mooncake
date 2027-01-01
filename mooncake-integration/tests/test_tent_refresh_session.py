import ctypes
import unittest

import engine


class TentRefreshSessionTest(unittest.TestCase):
    def test_refresh_session_updates_cached_descriptor(self):
        target = engine.TransferEngine()
        initiator = engine.TransferEngine()
        for te in (target, initiator):
            self.assertEqual(te.initialize("127.0.0.1", "P2PHANDSHAKE", "tcp", ""), 0)
        peer = f"127.0.0.1:{target.get_rpc_port()}"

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
                target.unregister_memory(ctypes.addressof(old_dst))
            if new_registered:
                target.unregister_memory(ctypes.addressof(new_dst))

        self.addCleanup(cleanup_target)
        self.assertEqual(initiator.register_memory(src_addr, 256), 0)
        self.addCleanup(lambda: initiator.unregister_memory(ctypes.addressof(src)))

        self.assertNotEqual(initiator.refresh_session(""), 0)
        self.assertNotEqual(initiator.refresh_session(peer), 0)

        self.assertEqual(
            initiator.transfer_sync_write(peer, src_addr, old_addr, 256), 0
        )
        self.assertEqual(old_dst.raw, src.raw)
        self.assertEqual(initiator.get_first_buffer_address(peer), old_addr)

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

        self.assertEqual(initiator.refresh_session(peer), 0)
        self.assertNotEqual(initiator.refresh_session("127.0.0.1:1"), 0)


if __name__ == "__main__":
    unittest.main()
