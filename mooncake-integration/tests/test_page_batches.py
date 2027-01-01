import ctypes
import unittest
from array import array

import engine


def fields(*rows):
    data = array("q", (value for row in rows for value in row))
    return memoryview(data).cast("B").cast("q", shape=(len(rows), 5))


class PageBatchesTest(unittest.TestCase):
    def setUp(self):
        self.target = engine.TransferEngine()
        self.client = engine.TransferEngine()
        self.local = ctypes.create_string_buffer(64)
        self.remote = ctypes.create_string_buffer(64)
        for te, buf in [(self.target, self.remote), (self.client, self.local)]:
            self.assertEqual(te.initialize("127.0.0.1", "P2PHANDSHAKE", "tcp", ""), 0)
            addr = ctypes.addressof(buf)
            self.assertEqual(te.register_memory(addr, len(buf)), 0)
            self.addCleanup(te.unregister_memory, addr)
        self.peer = f"127.0.0.1:{self.target.get_rpc_port()}"
        self.a = ctypes.addressof(self.local)
        self.b = ctypes.addressof(self.remote)

    def test_batches_cross_field_boundaries(self):
        src = array("q", [3, 0, 2])
        dst = array("q", [1, 3, 0])
        rows = fields((self.a, 8, self.b, 7, 3), (self.a + 32, 6, self.b + 32, 8, 5))
        # Six descriptors. A limit of four splits the second field across batches.
        for limit in (0, 1, 2, 3, 4, 6, 7):
            for read in (False, True):
                with self.subTest(limit=limit, read=read):
                    self.local.raw = bytes(range(64))
                    self.remote.raw = bytes(range(64, 128))
                    expected = bytearray(self.local.raw if read else self.remote.raw)
                    for i, j in zip(src, dst):
                        for start, left, right, size in [(0, 8, 7, 3), (32, 6, 8, 5)]:
                            a, b = start + i * left, start + j * right
                            if read:
                                expected[a : a + size] = self.remote[b : b + size]
                            else:
                                expected[b : b + size] = self.local[a : a + size]
                    transfer = (
                        self.client.batch_transfer_sync_read_pages
                        if read
                        else self.client.batch_transfer_sync_write_pages
                    )
                    self.assertEqual(transfer(self.peer, src, dst, rows, limit), 0)
                    self.assertEqual(
                        self.local.raw if read else self.remote.raw, expected
                    )

    def test_validate_before_first_write(self):
        self.local.raw = b"x" * 64
        rows = fields((self.a, 8, self.b, 8, 8), (self.a, 8, self.b, 8, 0))
        pages = array("q", [0, 1])
        with self.assertRaises(ValueError):
            self.client.batch_transfer_sync_write_pages(
                self.peer, pages, pages, rows, 1
            )
        self.assertEqual(self.remote.raw, bytes(64))


if __name__ == "__main__":
    unittest.main()
