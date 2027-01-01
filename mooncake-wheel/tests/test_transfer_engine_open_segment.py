#!/usr/bin/env python3
"""Verify that opening an unresponsive peer does not hold up other transfers."""

import select
import socket
import threading
import unittest
from unittest.mock import patch

from mooncake.engine import TransferEngine

LENGTH = 4096


class TestOpenSegmentDoesNotBlockTransfers(unittest.TestCase):
    @patch.dict("os.environ", MC_FORCE_TCP="1")
    def test_unresponsive_peer_does_not_block_open_peer(self) -> None:
        target = TransferEngine()
        self.assertEqual(target.initialize("127.0.0.1", "P2PHANDSHAKE", "tcp", ""), 0)
        target_buffer = target.allocate_managed_buffer(LENGTH)
        target_name = f"127.0.0.1:{target.get_rpc_port()}"

        engine = TransferEngine()
        self.assertEqual(engine.initialize("127.0.0.1", "P2PHANDSHAKE", "tcp", ""), 0)
        buffer = engine.allocate_managed_buffer(LENGTH)

        def write(name: str) -> int:
            return engine.transfer_sync_write(name, buffer, target_buffer, LENGTH)

        self.assertEqual(write(target_name), 0)

        # The kernel completes connections to a listening socket, but nothing
        # ever answers the handshake, so the first open of this peer waits.
        silent = socket.socket()
        silent.bind(("127.0.0.1", 0))
        silent.listen()
        silent_name = f"127.0.0.1:{silent.getsockname()[1]}"

        results: list[int] = []
        stuck = threading.Thread(target=write, args=(silent_name,), daemon=True)
        healthy = threading.Thread(
            target=lambda: results.append(write(target_name)), daemon=True
        )
        try:
            stuck.start()
            # Readable once the stuck open has connected, i.e. it is in progress.
            ready, _, _ = select.select([silent], [], [], 10)
            self.assertTrue(ready, "the open never reached the silent peer")
            healthy.start()
            healthy.join(timeout=2)
            blocked = healthy.is_alive()
        finally:
            silent.close()  # resets the pending handshake; the open returns
            stuck.join(timeout=10)
        healthy.join(timeout=10)
        self.assertFalse(blocked, "a transfer to an open peer waited for the open")
        self.assertEqual(results, [0])
        self.assertFalse(stuck.is_alive())


if __name__ == "__main__":
    unittest.main()
