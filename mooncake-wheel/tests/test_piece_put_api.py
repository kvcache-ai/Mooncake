#!/usr/bin/env python3
"""Unit and standalone E2E tests for the PiecePut Python Store API."""

from __future__ import annotations

import array
from concurrent.futures import ThreadPoolExecutor
import ctypes
import os
import sys
import threading
import time
import unittest

from mooncake.store import (
    GetItem,
    MooncakeDistributedStore,
    PieceTarget,
    PutItem,
    ReplicateConfig,
)

try:
    import numpy as np
except Exception:  # pragma: no cover - optional in minimal test envs
    np = None

SEGMENT_SIZE = 64 * 1024 * 1024
LOCAL_BUFFER_SIZE = 32 * 1024 * 1024


class TestPiecePutDescriptors(unittest.TestCase):
    """Pure Python-binding validation tests for PieceTarget and PutItem."""

    def test_piece_target(self) -> None:
        pt = PieceTarget(offset=4096, total_size=8192, write_id="wid-1")
        self.assertEqual((pt.offset, pt.total_size, pt.write_id), (4096, 8192, "wid-1"))
        self.assertEqual(pt, PieceTarget(4096, 8192, "wid-1"))
        self.assertNotEqual(pt, PieceTarget(0, 8192, "wid-1"))
        self.assertFalse(pt == None)  # noqa: E711
        self.assertTrue(pt != None)  # noqa: E711
        self.assertFalse(pt == "wid-1")
        self.assertIn(pt, [None, pt])
        self.assertIn("PieceTarget(", repr(pt))
        self.assertIn("wid-1", repr(pt))

    def test_get_item_forms_and_validation(self) -> None:
        ptrs_u64 = array.array("Q", [0x1000, 0x2000])
        sizes_u64 = array.array("Q", [1024, 3072])
        forms = [
            (GetItem("k1", 0x1000, 4096), [0x1000], [4096], 0),
            (
                GetItem("k1", ptr=0x2000, size=2048, src_offset=512),
                [0x2000],
                [2048],
                512,
            ),
            (
                GetItem("k1", [0x1000, 0x2000], [1024, 3072], src_offset=128),
                [0x1000, 0x2000],
                [1024, 3072],
                128,
            ),
            (GetItem("k1", ptrs_u64, 2048), [0x1000, 0x2000], [2048, 2048], 0),
            (
                GetItem("k1", ptrs=ptrs_u64, size=2048, src_offset=64),
                [0x1000, 0x2000],
                [2048, 2048],
                64,
            ),
            (
                GetItem("k1", memoryview(ptrs_u64), sizes_u64, src_offset=16),
                [0x1000, 0x2000],
                [1024, 3072],
                16,
            ),
        ]
        for item, exp_ptrs, exp_sizes, exp_off in forms:
            self.assertIs(type(item), GetItem)
            self.assertEqual(item.ptrs, exp_ptrs)
            self.assertEqual(item.sizes, exp_sizes)
            self.assertEqual(item.num_slices, len(exp_ptrs))
            self.assertEqual(item.total_bytes, sum(exp_sizes))
            self.assertEqual(item.src_offset, exp_off)
            self.assertIn("GetItem(", repr(item))

        if np is not None:
            ptrs_np = np.array([0x4000, 0x5000], dtype=np.uint64)
            item = GetItem("np_g", ptrs_np, np.uint64(1024), src_offset=np.uint64(256))
            self.assertEqual(
                (item.ptrs, item.sizes, item.src_offset),
                ([0x4000, 0x5000], [1024, 1024], 256),
            )

        with self.assertRaises(TypeError):
            GetItem("k", 0x1000, 64, src_offset=True)
        with self.assertRaises(ValueError):
            GetItem("k", 0x1000, 64, src_offset=-1)
        with self.assertRaises(ValueError):
            GetItem("k", 0x1000, 64, src_offset=1 << 64)

    def test_put_item_forms_and_properties(self) -> None:
        pt = PieceTarget(0, 8192, "w1")
        ptrs_u64 = array.array("Q", [0x10000, 0x20000, 0x30000])
        sizes_u64 = array.array("Q", [512, 1024, 1536])
        ptrs_i64 = array.array("q", [0x40000, 0x50000])
        sizes_i64 = array.array("q", [4096, 8192])

        cases = [
            (
                "scalar",
                lambda: PutItem("k1", 0x1000, 4096, target=pt),
                [0x1000],
                [4096],
            ),
            (
                "kw_scalar",
                lambda: PutItem("k1", ptr=0x2000, size=2048, target=pt),
                [0x2000],
                [2048],
            ),
            (
                "list_pair",
                lambda: PutItem("k1", [0x1000, 0x2000], [1024, 3072], target=pt),
                [0x1000, 0x2000],
                [1024, 3072],
            ),
            (
                "u64_bcast",
                lambda: PutItem("k1", ptrs_u64, 2048, target=pt),
                [0x10000, 0x20000, 0x30000],
                [2048, 2048, 2048],
            ),
            (
                "u64_bcast_kw",
                lambda: PutItem("k1", ptrs=ptrs_u64, size=2048, target=pt),
                [0x10000, 0x20000, 0x30000],
                [2048, 2048, 2048],
            ),
            (
                "list_bcast_kw",
                lambda: PutItem("k1", [0x1000, 0x2000], size=1024, target=pt),
                [0x1000, 0x2000],
                [1024, 1024],
            ),
            (
                "i64_pair_kw",
                lambda: PutItem("k1", ptrs=ptrs_i64, sizes=sizes_i64, target=pt),
                [0x40000, 0x50000],
                [4096, 8192],
            ),
            (
                "mv_pair",
                lambda: PutItem("k1", memoryview(ptrs_u64), sizes_u64, target=pt),
                [0x10000, 0x20000, 0x30000],
                [512, 1024, 1536],
            ),
        ]

        first = None
        for label, build, exp_ptrs, exp_sizes in cases:
            with self.subTest(case=label):
                item = build()
                first = first or item
                self.assertIs(type(item), PutItem)
                self.assertTrue(issubclass(type(item), PutItem))
                self.assertEqual(item.key, "k1")
                self.assertEqual(item.target, pt)
                self.assertEqual(item.num_slices, len(exp_ptrs))
                self.assertEqual(item.total_bytes, sum(exp_sizes))
                self.assertEqual(item.ptrs, exp_ptrs)
                self.assertEqual(item.sizes, exp_sizes)

        assert first is not None
        item_repr = repr(first)
        self.assertIn("PutItem(", item_repr)
        self.assertIn("total_bytes=4096", item_repr)
        self.assertIn("PieceTarget(", item_repr)

        pt2 = PieceTarget(4096, 8192, "w2")
        first.target = pt2
        self.assertEqual(first.target, pt2)
        with self.assertRaises(TypeError):
            first.target = None  # type: ignore[assignment]

    @unittest.skipIf(np is None, "numpy is not installed")
    def test_numpy_buffers_and_scalars(self) -> None:
        pt = PieceTarget(0, 3072, "np-w1")
        ptrs_np = np.array([0x1000, 0x2000], dtype=np.uint64)
        sizes_np = np.array([1024, 2048], dtype=np.int64)
        item = PutItem("np_k", ptrs_np, sizes_np, target=pt)
        self.assertEqual(
            (item.ptrs, item.sizes, item.total_bytes),
            ([0x1000, 0x2000], [1024, 2048], 3072),
        )
        self.assertEqual(
            PutItem("np_k", ptrs_np, np.uint64(4096), target=pt).sizes, [4096, 4096]
        )
        self.assertEqual(
            PutItem("np_s", np.uint64(0x3000), np.uint64(512), target=pt).ptrs, [0x3000]
        )

        non_native = ">u8" if sys.byteorder == "little" else "<u8"
        with self.assertRaises(ValueError):
            PutItem("np_be", np.array([1, 2], dtype=non_native), 64, target=pt)

    def test_validation_errors(self) -> None:
        pt = PieceTarget(0, 64, "w")
        strided = memoryview(array.array("Q", [1, 2, 3, 4]))[::2]
        buf_2d = memoryview(array.array("Q", [1, 2, 3, 4])).cast("B").cast("Q", (2, 2))

        cases = [
            # Shape, dtype, and range errors.
            (
                "len_mismatch",
                ValueError,
                lambda: PutItem("k", [0x1000, 0x2000], [4096], target=pt),
            ),
            ("strided_buf", ValueError, lambda: PutItem("k", strided, 64, target=pt)),
            ("2d_buf", ValueError, lambda: PutItem("k", buf_2d, 64, target=pt)),
            (
                "bad_dtype_buf",
                ValueError,
                lambda: PutItem("k", array.array("I", [1, 2]), 64, target=pt),
            ),
            ("neg_scalar", ValueError, lambda: PutItem("k", -1, 64, target=pt)),
            ("overflow_u64", ValueError, lambda: PutItem("k", 1 << 64, 64, target=pt)),
            (
                "neg_i64_buf",
                ValueError,
                lambda: PutItem("k", array.array("q", [0x1000, -5]), 64, target=pt),
            ),
            # Disallowed types, argument mixing, and kw-only target enforcement.
            ("bytes_ptrs", TypeError, lambda: PutItem("k", b"01234567", 64, target=pt)),
            ("bool_scalar", TypeError, lambda: PutItem("k", True, 64, target=pt)),
            ("bool_in_list", TypeError, lambda: PutItem("k", [True], 64, target=pt)),
            ("dict_ptrs", TypeError, lambda: PutItem("k", {0: 0x1000}, 64, target=pt)),
            (
                "scalar_ptr_seq_sizes",
                TypeError,
                lambda: PutItem("k", 0x1000, [4096], target=pt),
            ),
            (
                "mix_ptr_and_ptrs",
                TypeError,
                lambda: PutItem("k", [0x1000], [64], ptr=0x2000, size=64, target=pt),
            ),
            (
                "mix_sizes_and_size",
                TypeError,
                lambda: PutItem("k", ptrs=[0x1000], sizes=[64], size=64, target=pt),
            ),
            (
                "non_scalar_kw_size",
                TypeError,
                lambda: PutItem("k", ptrs=[0x1000, 0x2000], size=[64, 64], target=pt),
            ),
            (
                "scalar_ptrs_with_kw_size",
                TypeError,
                lambda: PutItem("k", ptrs=0x1000, size=64, target=pt),
            ),
            (
                "partial_ptr_only",
                TypeError,
                lambda: PutItem("k", ptr=0x2000, target=pt),
            ),
            ("missing_buffers", TypeError, lambda: PutItem("k", target=pt)),
            ("missing_target", TypeError, lambda: PutItem("k", 0x1000, 64)),  # type: ignore[call-arg]
            ("none_target", TypeError, lambda: PutItem("k", 0x1000, 64, target=None)),  # type: ignore[arg-type]
            ("positional_target", TypeError, lambda: PutItem("k", 0x1000, 64, pt)),  # type: ignore[misc]
        ]

        for label, exc_type, fn in cases:
            with self.subTest(case=label):
                with self.assertRaises(exc_type):
                    fn()


class TestPiecePutE2E(unittest.TestCase):
    """End-to-end tests for PiecePut against EmbeddedMaster."""

    store: MooncakeDistributedStore

    @classmethod
    def setUpClass(cls) -> None:
        cls.store = MooncakeDistributedStore()
        ret = cls.store.setup(
            "localhost",
            "P2PHANDSHAKE",
            SEGMENT_SIZE,
            LOCAL_BUFFER_SIZE,
            os.getenv("PROTOCOL", "tcp"),
            os.getenv("DEVICE_NAME", ""),
            "",
            enable_embedded_master=True,
        )
        if ret != 0:
            raise RuntimeError(f"embedded-master setup failed: {ret}")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.store.close()

    def _alloc_registered(self, size: int) -> tuple[ctypes.Array, int]:
        buf = (ctypes.c_ubyte * size)()
        ptr = ctypes.addressof(buf)
        self.assertEqual(self.store.register_buffer(ptr, size), 0)
        # Retain `buf` until unregister_buffer completes in doCleanups().
        self.addCleanup(lambda _b=buf, p=ptr: self.store.unregister_buffer(p))
        return buf, ptr

    def _read_subrange(self, key: str, offset: int, size: int) -> bytes:
        buf, ptr = self._alloc_registered(size)
        res = self.store.get_into_ranges(
            [ptr], [[key]], [[[0]]], [[[offset]]], [[[size]]]
        )
        self.assertEqual(res, [[[size]]])
        return bytes(buf)

    def _unique_key(self, prefix: str) -> str:
        return f"piece_{prefix}_{os.getpid()}_{time.time_ns()}"

    def test_concurrent_multi_piece_and_multi_slice_put(self) -> None:
        piece_size = 4096
        num_pieces = 4
        total_size = piece_size * num_pieces
        multi_size = piece_size * 2
        src, src_ptr = self._alloc_registered(total_size + multi_size)
        dst, dst_ptr = self._alloc_registered(total_size + multi_size)
        # Non-256-periodic payload so src_offset bugs cannot alias across shards.
        payload = bytes(
            (i * 131 + (i >> 8) * 17 + 11) % 251 for i in range(total_size + multi_size)
        )
        ctypes.memmove(src_ptr, payload, len(payload))

        k_multi = self._unique_key("multi_slice")
        k_piece = self._unique_key("multi_piece")
        write_id = f"py-wid-{time.time_ns()}"
        multi_ptrs = array.array(
            "Q", [src_ptr + total_size, src_ptr + total_size + piece_size]
        )

        # Mix a complete multi-slice PutItem (array('Q') + scalar broadcast)
        # with piece 0 of a 4-piece assembly in one batch_piece_put call.
        rc_first = self.store.batch_piece_put(
            [
                PutItem(
                    k_multi,
                    multi_ptrs,
                    piece_size,
                    target=PieceTarget(0, multi_size, f"{write_id}-m"),
                ),
                PutItem(
                    k_piece,
                    src_ptr,
                    piece_size,
                    target=PieceTarget(0, total_size, write_id),
                ),
            ],
            ReplicateConfig(),
        )
        self.assertEqual(rc_first, [0, 0])
        self.assertEqual(self.store.batch_probe_key([k_multi, k_piece]), [1, 0])

        # Write remaining 3 pieces concurrently (verifies GIL release & thread safety).
        barrier = threading.Barrier(num_pieces - 1)

        def write_piece(idx: int) -> int:
            offset = idx * piece_size
            barrier.wait(timeout=10.0)
            return self.store.batch_piece_put(
                [
                    PutItem(
                        k_piece,
                        src_ptr + offset,
                        piece_size,
                        target=PieceTarget(offset, total_size, write_id),
                    )
                ]
            )[0]

        with ThreadPoolExecutor(max_workers=num_pieces - 1) as pool:
            rcs = [
                f.result()
                for f in [pool.submit(write_piece, i) for i in range(1, num_pieces)]
            ]
        self.assertEqual(rcs, [0] * (num_pieces - 1))

        # Both objects are readable via exist, full get, and subrange reads.
        self.assertEqual(self.store.batch_is_exist([k_multi, k_piece]), [1, 1])
        self.assertEqual(
            self.store.batch_get_into(
                [k_multi, k_piece],
                [dst_ptr + total_size, dst_ptr],
                [multi_size, total_size],
            ),
            [multi_size, total_size],
        )
        self.assertEqual(bytes(dst), payload)

        # Cross-piece and prefix subrange reads via get_into_ranges.
        cross_offset = piece_size + piece_size // 2
        self.assertEqual(
            self._read_subrange(k_piece, cross_offset, piece_size),
            payload[cross_offset : cross_offset + piece_size],
        )
        self.assertEqual(
            self._read_subrange(k_multi, 0, piece_size),
            payload[total_size : total_size + piece_size],
        )

    def test_batch_get_ranges_ranged_whole_duplicate_and_bounds(self) -> None:
        piece_size = 4096
        total_size = piece_size * 4
        src, src_ptr = self._alloc_registered(total_size)
        # Non-256-periodic payload so src_offset bugs cannot alias across shards.
        payload = bytes((i * 131 + (i >> 8) * 17 + 11) % 251 for i in range(total_size))
        ctypes.memmove(src_ptr, payload, total_size)

        key = self._unique_key("bgr")
        self.assertEqual(
            self.store.batch_piece_put(
                [
                    PutItem(
                        key,
                        src_ptr,
                        total_size,
                        target=PieceTarget(0, total_size, f"w-{time.time_ns()}"),
                    )
                ]
            ),
            [0],
        )

        dst_r0, dst_r0_ptr = self._alloc_registered(piece_size)
        dst_r1, dst_r1_ptr = self._alloc_registered(piece_size)
        dst_whole, dst_whole_ptr = self._alloc_registered(total_size)
        dst_unaligned, dst_unaligned_ptr = self._alloc_registered(1024)
        cross_offset = piece_size + piece_size // 2
        unaligned_off = piece_size + 137
        ptrs_r0 = array.array("Q", [dst_r0_ptr, dst_r0_ptr + piece_size // 2])
        got = self.store.batch_get_ranges(
            [
                GetItem(key, ptrs_r0, piece_size // 2, src_offset=cross_offset),
                GetItem(key, dst_r1_ptr, piece_size, src_offset=0),
                GetItem(key, dst_whole_ptr, total_size, src_offset=0),
                GetItem(key, dst_unaligned_ptr, 1024, src_offset=unaligned_off),
                GetItem(key, dst_r1_ptr, piece_size, src_offset=total_size),
                # Destination slice exceeding registered buffer capacity.
                GetItem(key, dst_unaligned_ptr + 512, 1024, src_offset=0),
            ]
        )
        self.assertEqual(got[:4], [piece_size, piece_size, total_size, 1024])
        self.assertLess(got[4], 0)
        self.assertLess(got[5], 0)
        self.assertEqual(
            bytes(dst_r0), payload[cross_offset : cross_offset + piece_size]
        )
        self.assertEqual(bytes(dst_r1), payload[:piece_size])
        self.assertEqual(bytes(dst_whole), payload)
        self.assertEqual(
            bytes(dst_unaligned), payload[unaligned_off : unaligned_off + 1024]
        )
        self.assertEqual(self.store.batch_get_ranges([]), [])

    def test_batch_piece_put_error_isolation_and_empty_batch(self) -> None:
        _, ptr = self._alloc_registered(4096)
        keys = [self._unique_key(f"iso_{i}") for i in range(3)]
        valid_key, bad_empty, bad_oob = keys

        rcs = self.store.batch_piece_put(
            [
                PutItem(valid_key, ptr, 512, target=PieceTarget(0, 512, "w-ok")),
                PutItem(bad_empty, [], [], target=PieceTarget(0, 512, "w-empty")),
                PutItem(bad_oob, ptr + 512, 512, target=PieceTarget(256, 512, "w-oob")),
            ]
        )
        self.assertEqual(rcs[0], 0)
        self.assertLess(rcs[1], 0)
        self.assertLess(rcs[2], 0)
        self.assertEqual(self.store.batch_is_exist(keys), [1, 0, 0])
        self.assertEqual(self.store.batch_piece_put([]), [])

    def test_uninitialized_store_returns_per_item_errors(self) -> None:
        uninit = MooncakeDistributedStore()
        self.addCleanup(uninit.close)
        items = [
            PutItem("k1", 0x1000, 64, target=PieceTarget(0, 64, "w1")),
            PutItem("k2", 0x2000, 64, target=PieceTarget(0, 64, "w2")),
        ]
        res = uninit.batch_piece_put(items)
        self.assertEqual(len(res), 2)
        self.assertTrue(all(v < 0 for v in res))
        self.assertEqual(uninit.batch_piece_put([]), [])
        get_res = uninit.batch_get_ranges(
            [GetItem("k1", 0x1000, 64), GetItem("k2", 0x2000, 64, src_offset=32)]
        )
        self.assertEqual(len(get_res), 2)
        self.assertTrue(all(v < 0 for v in get_res))
        self.assertEqual(uninit.batch_get_ranges([]), [])


if __name__ == "__main__":
    unittest.main()
