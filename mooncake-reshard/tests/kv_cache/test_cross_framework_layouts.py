"""SGLang page_first <-> vLLM block-pool permutations on the public byte API.

One unquantized vLLM cell stores K then V. Check a single selected plane and
block, including padding occupied by all other cells. The integration harness
also runs the upstream vLLM tensor fixture and actual SGLang rank writers.
"""

import ctypes
from itertools import product
from math import prod

import pytest
from _store_test_utils import packed_steps
from mooncake.reshard.kv_cache import (
    ByteSlice,
    GatherPageReader,
    ObjectGeometry,
    StoreReadTarget,
    encode_gather_object_header,
)
from test_gather_basic import Store

# Physical permutations of the logical axes [layer, block, head, state, content].
ORDERS = (
    (0, 1, 2, 3, 4),
    (0, 1, 3, 2, 4),
    (0, 2, 1, 3, 4),
    (1, 0, 2, 3, 4),
    (1, 0, 3, 2, 4),
    (1, 2, 0, 3, 4),
)


@pytest.mark.parametrize("order", ORDERS)
@pytest.mark.parametrize("reverse", [False, True])
def test_separate_plane_and_interleaved_cell(order, reverse):
    shape = (2, 3, 4, 2)  # layer, token, global head, head dimension
    for plane in (0, 1):
        # SGLang page_first: TP1, separate plane objects, two PP contributions.
        sgl_shape = (1, 3, 4, 2)
        sgl_step = packed_steps(sgl_shape, (1, 0, 2, 3))
        sgl = ObjectGeometry(
            shape,
            2,
            (48, 48),
            tuple(ByteSlice((i, 0, 0, 0), sgl_shape, 0, sgl_step, i) for i in range(2)),
        )
        # vLLM: TP2, two layers per local pool, three physical blocks, middle slot.
        pool_shape = (2, 3, 2, 3, 4)
        bs = packed_steps(pool_shape, order)
        local_shape = (2, 3, 2, 2)
        step = (bs[0], bs[3], bs[2], bs[4])
        pool_bytes = prod(pool_shape) * 2
        views = tuple(
            ByteSlice((0, 0, 2 * i, 0), local_shape, bs[1] + plane * 2 * bs[4], step, i)
            for i in range(2)
        )
        vl = ObjectGeometry(shape, 2, (pool_bytes, pool_bytes), views)
        src, dst = (vl, sgl) if reverse else (sgl, vl)

        def native(geometry, plane):
            # Scalar coordinate oracle, independent of the range planner.
            data = [bytearray([211]) * n for n in geometry.part_sizes]
            for tile in geometry.slices:
                for rel in product(*map(range, tile.shape)):
                    layer, t, h, d = (
                        a + b for a, b in zip(tile.origin, rel, strict=True)
                    )
                    word = (1000 * plane + 100 * layer + 20 * t + 3 * h + d).to_bytes(
                        2, "little"
                    )
                    off = tile.offset + sum(
                        a * b for a, b in zip(rel, tile.strides, strict=True)
                    )
                    data[tile.extent][off : off + 2] = word
            return data

        store = Store(
            {"page": encode_gather_object_header(src) + b"".join(native(src, plane))}
        )
        expected = native(dst, plane)
        for i, tile in enumerate(dst.slices):
            from dataclasses import replace

            buf = bytearray([211]) * dst.part_sizes[i]
            ptr = ctypes.addressof(ctypes.c_char.from_buffer(buf))
            view = ObjectGeometry(shape, 2, (len(buf),), (replace(tile, extent=0),))
            reader = GatherPageReader(
                store, StoreReadTarget(view, ptr), bytearray(4096)
            )
            assert reader.batch_get_into(["page"], [ptr], [len(buf)]) == [
                view.useful_bytes
            ]
            assert buf == expected[i]
