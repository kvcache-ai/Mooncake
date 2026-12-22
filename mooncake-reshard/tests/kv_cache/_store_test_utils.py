"""Independent small tensor fixture; physical order varies without registering layouts."""

from itertools import product
from math import prod

from mooncake.reshard.kv_cache import ByteSlice, ObjectGeometry

SHAPE = (4, 4, 4, 2)
ORDERS = ((0, 1, 2, 3), (1, 0, 2, 3), (2, 1, 0, 3), (2, 3, 0, 1))


def packed_steps(shape, order):
    n = 2
    steps = [0] * len(shape)
    for i in reversed(order):
        steps[i] = n
        n *= shape[i]
    return tuple(steps)


def value(coord):
    layer, t, h, d = coord
    return (1000 * layer + 100 * t + 10 * h + d).to_bytes(2, "little")


def build(order, boxes, *, pad=0, fill=True):
    bufs = []
    pieces = []
    for i, (origin, shape) in enumerate(boxes):
        steps = packed_steps(shape, order)
        buffer = bytearray([255]) * (pad + prod(shape) * 2 + pad)
        if fill:
            for pos in product(*(range(n) for n in shape)):
                offset = pad + sum(x * y for x, y in zip(pos, steps))
                buffer[offset : offset + 2] = value(
                    tuple(a + b for a, b in zip(origin, pos))
                )
        bufs.append(buffer)
        pieces.append(ByteSlice(origin, shape, pad, steps, i))
    return ObjectGeometry(SHAPE, 2, tuple(map(len, bufs)), tuple(pieces)), bufs


SOURCE = [
    ((start, 0, 0, 0), (count, 4, 4, 2)) for start, count in ((0, 1), (1, 2), (3, 1))
]
TARGET = [((layer, 0, h, 0), (2, 4, 2, 2)) for layer in (0, 2) for h in (0, 2)]
