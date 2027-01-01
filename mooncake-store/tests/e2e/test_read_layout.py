"""Layout API checks against an isolated/existing master.

MC_FORCE_TCP=1 MC_STORE_MEMCPY=0 MOONCAKE_MASTER=127.0.0.1:50051 \
    python3 test_read_layout.py
Only UUID-prefixed keys and this process's registered buffers are modified.
"""

import ctypes
import os
import unittest
from uuid import uuid4

from mooncake.store import (
    MooncakeDistributedStore,
    ReadComponent,
    ReadKeyMapping,
    ReadLayout,
)


class ReadLayoutTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        master = os.environ["MOONCAKE_MASTER"]

        def connect(segment_size):
            store = MooncakeDistributedStore()
            cls.addClassCleanup(store.close)
            rc = store.setup(
                "127.0.0.1",
                "P2PHANDSHAKE",
                segment_size,
                16 * 1024**2,
                "tcp",
                "",
                master,
            )
            if rc != 0:
                raise RuntimeError(f"Store setup failed: {rc}")
            return store

        # Publish the objects from a different TCP endpoint than the reader.
        cls.writer = connect(64 * 1024**2)
        cls.store = connect(0)
        if cls.writer.get_hostname() == cls.store.get_hostname():
            raise RuntimeError("ReadLayout test requires distinct TCP endpoints")

    def setUp(self):
        self.buffer = (ctypes.c_ubyte * 64)()
        self.base = ctypes.addressof(self.buffer)
        prefix = f"layout-{uuid4().hex}"
        self.keys = [f"{prefix}-a", f"{prefix}-b"]
        self.missing = f"{prefix}-missing"
        self.assertEqual(self.store.register_buffer(self.base, 64), 0)
        self.addCleanup(self.unregister_buffer)
        for key, data in zip(self.keys, (b"abcdefgh", b"ijklmnop")):
            self.assertEqual(self.writer.put(key, data), 0)
            self.addCleanup(self.remove_key, key)
        self.addCleanup(self.end_session)
        self.assertEqual(list(self.store.batch_get_session_start(self.keys)), [0, 0])

    def end_session(self):
        self.assertEqual(self.store.batch_get_session_end(self.keys), 0)

    def remove_key(self, key):
        self.assertEqual(list(self.writer.batch_remove([key], True)), [0])

    def unregister_buffer(self):
        self.assertEqual(self.store.unregister_buffer(self.base), 0)

    def component(self, base=None, count=8, offset=0):
        return ReadComponent(
            destination_base=self.base if base is None else base,
            destination_stride=8,
            byte_count=count,
            source_offset=offset,
        )

    def layout(self, keys, rows, components=None, mapping=ReadKeyMapping.PER_ROW):
        return ReadLayout(
            keys=keys,
            rows=rows,
            components=[self.component()] if components is None else components,
            key_mapping=mapping,
        )

    def test_snapshot_reordered_rows_and_readonly_fields(self):
        keys, rows, components = self.keys.copy(), [7, 2], [self.component()]
        layout = self.layout(keys, rows, components)
        # Neither the inputs nor the lists returned by getters alias the snapshot.
        for items in (keys, rows, components):
            items.clear()
        for items in (layout.keys, layout.rows, layout.components):
            items.clear()
        self.assertEqual(self.store.batch_get_into_layouts([layout]), [[8, 8]])
        self.assertEqual(bytes(self.buffer)[56:64], b"abcdefgh")
        self.assertEqual(bytes(self.buffer)[16:24], b"ijklmnop")
        self.assertEqual(bytes(self.buffer)[:16], bytes(16))
        with self.assertRaises(AttributeError):
            layout.keys = []
        with self.assertRaises(AttributeError):
            layout.components[0].byte_count = 1

    def test_row_sequence_iteration_order(self):
        class ReversedRows(list):
            def __iter__(self):
                return reversed(self)

        for rows in ([7, 2], (7, 2), ReversedRows([2, 7])):
            with self.subTest(sequence=type(rows).__name__):
                self.assertEqual(self.layout(self.keys, rows).rows, [7, 2])

    def test_duplicate_keys_multiple_components_and_layouts(self):
        parts = [self.component(count=4), self.component(self.base + 4, 4, 4)]
        key = self.keys[0]
        layouts = [self.layout([key, key], [7, 2], parts), self.layout([key], [0])]
        self.assertEqual(self.store.batch_get_into_layouts(layouts), [[8, 8], [8]])
        for row in (0, 2, 7):
            self.assertEqual(bytes(self.buffer)[row * 8 : row * 8 + 8], b"abcdefgh")

    def test_per_component_mapping_preserves_zero_byte_position(self):
        parts = [self.component(count=0), self.component()]
        layout = self.layout(self.keys, [1], parts, ReadKeyMapping.PER_ROW_COMPONENT)
        self.assertEqual(self.store.batch_get_into_layouts([layout]), [[0, 8]])
        self.assertEqual(bytes(self.buffer)[8:16], b"ijklmnop")

    def test_local_validation_and_no_partial_write(self):
        good = self.layout(self.keys, [0, 1])
        with self.assertRaises(ValueError):
            self.store.batch_get_into_layouts([good, None])
        self.assertEqual(bytes(self.buffer), bytes(64))
        for mapping in (True, 0, "PER_ROW"):
            with self.assertRaises(TypeError):
                self.layout(self.keys, [0, 1], mapping=mapping)
        with self.assertRaises(ValueError):
            self.layout(self.keys, [-1, 0])
        with self.assertRaises(ValueError):
            self.layout(self.keys, [0])
        with self.assertRaises(OverflowError):
            self.layout(self.keys, [0, 2**63])
        with self.assertRaises(OverflowError):
            self.layout([self.keys[0]], [0], [self.component(count=2**31)])

    def test_component_integer_validation(self):
        fields = dict(
            destination_base=self.base,
            destination_stride=8,
            byte_count=8,
            source_offset=0,
        )
        size_t_limit = 1 << (ctypes.sizeof(ctypes.c_size_t) * 8)
        for field in fields:
            for value, error in (
                (-1, ValueError),
                (True, TypeError),
                (1.5, TypeError),
                ("8", TypeError),
                (size_t_limit, OverflowError),
            ):
                with self.subTest(field=field, value=value):
                    with self.assertRaises(error):
                        ReadComponent(**{**fields, field: value})
        # These fields fit size_t individually, but their range ends do not.
        for field in ("destination_base", "source_offset"):
            with self.subTest(field=field, value=size_t_limit - 1):
                with self.assertRaises(OverflowError):
                    ReadComponent(**{**fields, field: size_t_limit - 1})

    def test_descriptor_constructors_require_keyword_arguments(self):
        with self.assertRaises(TypeError):
            ReadComponent(self.base, 8, 8)
        with self.assertRaises(TypeError):
            ReadLayout(self.keys, [0, 1], ReadKeyMapping.PER_ROW, [self.component()])

    def test_zero_byte_destination_and_source_validation(self):
        keys = self.keys[:1]
        null = self.component(base=0, count=0)
        for mapping in (ReadKeyMapping.PER_ROW, ReadKeyMapping.PER_ROW_COMPONENT):
            with self.assertRaisesRegex(ValueError, "null destination"):
                self.layout(keys, [0], [null], mapping)

        # A zero-byte read may start at the end of the object, but not beyond it.
        end = self.layout(keys, [0], [self.component(count=0, offset=8)])
        past = self.layout(keys, [0], [self.component(count=0, offset=9)])
        self.assertEqual(self.store.batch_get_into_layouts([end]), [[0]])
        self.assertLess(self.store.batch_get_into_layouts([past])[0][0], 0)
        self.assertEqual(bytes(self.buffer), bytes(64))

    def test_empty_and_missing_session(self):
        read = self.store.batch_get_into_layouts
        skipped = self.layout([self.missing], [], [])
        no_rows = self.layout([], [])
        self.assertEqual(read([]), [])
        self.assertEqual(read([skipped, no_rows]), [[], []])

        missing = self.layout([self.missing], [0], [self.component(count=0)])
        good = self.layout(self.keys, [7, 2])
        results = read([skipped, missing, no_rows, good, skipped])
        self.assertEqual(results[0], [])
        self.assertLess(results[1][0], 0)
        self.assertEqual(results[2:], [[], [8, 8], []])

    def test_partial_error_preserves_valid_destination(self):
        good = self.layout([self.keys[0]], [7])
        bad = self.layout([self.keys[1]], [2], [self.component(offset=8)])
        for bad_index, layouts in enumerate(([bad, good], [good, bad])):
            with self.subTest(bad_index=bad_index):
                self.buffer[:] = bytes(64)
                results = self.store.batch_get_into_layouts(layouts)
                self.assertEqual(len(results), 2)
                self.assertLess(results[bad_index][0], 0)
                self.assertEqual(results[1 - bad_index], [8])
                self.assertEqual(bytes(self.buffer), bytes(56) + b"abcdefgh")

    def test_partial_error_within_layout(self):
        layout = self.layout([self.keys[0], self.missing], [7, 2])
        [[first, second]] = self.store.batch_get_into_layouts([layout])
        self.assertEqual(first, 8)
        self.assertLess(second, 0)
        self.assertEqual(bytes(self.buffer), bytes(56) + b"abcdefgh")

    def test_source_bounds_failure(self):
        layout = self.layout(self.keys, [0, 1], [self.component(offset=4)])
        [[first, second]] = self.store.batch_get_into_layouts([layout])
        self.assertLess(first, 0)
        self.assertLess(second, 0)


if __name__ == "__main__":
    unittest.main()
