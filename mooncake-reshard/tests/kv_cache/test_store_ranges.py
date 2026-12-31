import pytest
from _store_test_utils import ORDERS, SOURCE, TARGET, build
from mooncake.reshard.kv_cache import plan_byte_ranges


@pytest.mark.parametrize("src_order", ORDERS)
@pytest.mark.parametrize("dst_order", ORDERS)
@pytest.mark.parametrize("reverse", [False, True])
def test_transfer_ranges_across_rank_cuts(src_order, dst_order, reverse):
    writers, readers = (TARGET, SOURCE) if reverse else (SOURCE, TARGET)
    src, data = build(src_order, writers, pad=5)
    for selection in readers:
        dst, buffers = build(dst_order, [selection], pad=9, fill=False)
        _, expected = build(dst_order, [selection], pad=9)
        nbytes = 0
        for s, so, d, do, n in plan_byte_ranges(src, dst):
            buffers[d][do : do + n] = data[s][so : so + n]
            nbytes += n
        assert buffers == expected and nbytes == dst.useful_bytes


def test_unknown_axis_permutations_and_reversed_axes_against_scalar_oracle():
    from itertools import product
    from math import prod
    from random import Random

    from mooncake.reshard.kv_cache import ByteSlice, ObjectGeometry

    rng = Random(46)

    def geometry(shape, rng):
        ndim = len(shape)
        axes = list(range(ndim))
        rng.shuffle(axes)
        strides = [0] * ndim
        pitch = rng.choice([1, 2])
        base = 2
        for i in axes:
            step = pitch * rng.choice([-1, 1])
            strides[i] = step
            if step < 0:
                base -= (shape[i] - 1) * step
            pitch *= shape[i]
        s = ByteSlice((0,) * ndim, shape, base, tuple(strides))
        return ObjectGeometry(shape, 1, (pitch + 4,), (s,))

    for ndim in range(1, 6):
        shape = tuple(rng.randint(2, 4) for _ in range(ndim))
        for _ in range(10):
            src, dst = geometry(shape, rng), geometry(shape, rng)
            a, b = (bytearray([199]) * g.part_sizes[0] for g in (src, dst))
            want = b.copy()
            for i, coord in enumerate(product(*map(range, shape))):
                a[src.slices[0].byte_at(coord)] = want[dst.slices[0].byte_at(coord)] = (
                    i % 191
                )
            moves = plan_byte_ranges(src, dst)
            assert sum(r.nbytes for r in moves) == prod(shape)
            for _, so, _, to, n in moves:
                b[to : to + n] = a[so : so + n]
            assert b == want
