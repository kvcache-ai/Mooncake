import math

import pytest

from mooncake.reshard.weight import (
    ParallelRank,
    PlacementFragment,
    TiledCOOLayout,
    plan_tiled_coo_read,
)
from mooncake.reshard.weight.stream_chunks import (
    partition_source_views,
    chunk_nbytes,
    plan_chunks,
    iter_packed_chunks,
    chunk_table,
)
from .test_stream_chunks import OwnedShard

torch = pytest.importorskip("torch")


def test_explicit_boundaries_preserve_partial_source_alias_and_ownership():
    tensor = torch.arange(77).reshape(7, 11)
    owner = object()
    source = OwnedShard("x", tensor, (10, 20), (2, 5), owner)
    pieces = partition_source_views(source, 1, boundaries=(0, 5, 8, 12, 16, 20))
    assert [piece.global_offset for piece in pieces] == [(2, 5), (2, 8), (2, 12)]
    assert [tuple(piece.tensor.shape) for piece in pieces] == [(7, 3), (7, 4), (7, 4)]
    assert torch.equal(torch.cat([piece.tensor for piece in pieces], dim=1), tensor)
    for piece in pieces:
        assert piece.owner is owner
        assert (
            piece.tensor.untyped_storage().data_ptr()
            == tensor.untyped_storage().data_ptr()
        )
    assert partition_source_views(source, 1, boundaries=(0, 20))[0] is source


@pytest.mark.parametrize(
    "boundaries",
    [
        (),
        (0,),
        (1, 20),
        (0, 19),
        (0, 20, 20),
        (0, 12, 8, 20),
        (0, True, 20),
        (0, 4.0, 20),
        (0, 21, 20),
    ],
)
def test_invalid_explicit_boundaries(boundaries):
    source = OwnedShard("x", torch.ones(2, 20), (2, 20), (0, 0), object())
    with pytest.raises(ValueError):
        partition_source_views(source, 1, boundaries=boundaries)


def test_exactly_one_partition_mode():
    source = OwnedShard("x", torch.ones(2, 20), (2, 20), (0, 0), object())
    for kwargs in ({}, {"partitions": 2, "boundaries": (0, 20)}):
        with pytest.raises(ValueError):
            partition_source_views(source, 1, **kwargs)


@pytest.mark.parametrize("dtype", [torch.bfloat16, torch.float32])
def test_target_tiles_remove_source_row_overread_across_two_slots(dtype):
    itemsize = torch.empty((), dtype=dtype).element_size()
    source = torch.arange(77 * itemsize, dtype=torch.uint8).view(dtype).reshape(7, 11)
    original = source.view(torch.uint8).clone()
    shard = OwnedShard("x", source, (10, 20), (2, 5), object())
    descriptors = [
        ("x", (2, 5 + lo), (7, hi - lo), itemsize)
        for lo, hi in ((0, 3), (3, 7), (7, 11))
    ]
    tiles = partition_source_views(shard, 1, boundaries=(0, 5, 8, 12, 16, 20))
    assert chunk_nbytes(tiles) == source.numel() * itemsize
    assert [s.global_offset for s in tiles] == [(2, 5), (2, 8), (2, 12)]
    for tile in tiles:
        assert (
            tile.tensor.untyped_storage().data_ptr()
            == source.untyped_storage().data_ptr()
        )
        assert tile.owner is shard.owner
    capacity = 28 * itemsize
    chunks = plan_chunks(tiles, capacity)
    assert len(chunks) == 3
    slots = tuple(torch.empty(capacity, dtype=torch.uint8) for _ in range(2))
    waits = []
    total_reads = total_target_bytes = 0
    for ordinal, chunk, packed in iter_packed_chunks(
        chunks, slots, acquire=waits.append, ready=lambda: None, torch_module=torch
    ):
        assert packed.data_ptr() == slots[ordinal % 2].data_ptr()
        layout = TiledCOOLayout.from_dict(chunk_table(chunk))
        name, offset, shape, _ = descriptors[ordinal]
        nbytes = shape[0] * shape[1] * itemsize
        target = PlacementFragment(name, offset, shape, nbytes, ParallelRank())
        reads = plan_tiled_coo_read(layout, (target,)).bind_dense(None, itemsize)
        assert len(reads) == 1
        assert sum(r.source_byte_count for r in reads) == nbytes
        read = reads[0]
        expected = source[:, offset[1] - 5 : offset[1] - 5 + shape[1]]
        actual = packed[read.source_byte_offset : read.source_byte_offset + nbytes]
        assert torch.equal(
            actual.view(dtype).reshape(shape).view(torch.uint8),
            expected.view(torch.uint8),
        )
        total_reads += read.source_byte_count
        total_target_bytes += nbytes
    assert total_reads == total_target_bytes == source.numel() * itemsize
    assert waits == [0, 1, 2, 3, 4]
    assert torch.equal(source.view(torch.uint8), original)


@pytest.mark.parametrize("rank", [1, 2, 3])
@pytest.mark.parametrize("partial", [False, True])
@pytest.mark.parametrize("explicit", [False, True])
def test_partition_axis_clipping_matches_full_box_intersection(rank, partial, explicit):
    from mooncake.reshard.geometry import box_intersection

    global_shape = tuple(7 + axis for axis in range(rank))
    offset = (2,) * rank if partial else (0,) * rank
    shape = tuple(
        extent - start - int(partial) for extent, start in zip(global_shape, offset)
    )
    tensor = torch.arange(math.prod(shape)).reshape(shape)
    source = OwnedShard("x", tensor, global_shape, offset, object())
    for axis in range(rank):
        extent = global_shape[axis]
        edges = (
            (0, 1, extent - 1, extent)
            if explicit
            else tuple(extent * i // 3 for i in range(4))
        )
        mode = {"boundaries": edges} if explicit else {"partitions": 3}
        actual = partition_source_views(source, axis, **mode)
        expected = []
        for lower, upper in zip(edges, edges[1:]):
            box_offset, box_shape = [0] * rank, list(global_shape)
            box_offset[axis], box_shape[axis] = lower, upper - lower
            overlap = box_intersection(
                offset, shape, tuple(box_offset), tuple(box_shape)
            )
            if overlap is not None:
                begin, end = overlap
                expected.append((begin, tuple(hi - lo for lo, hi in zip(begin, end))))
        assert [
            (part.global_offset, tuple(part.tensor.shape)) for part in actual
        ] == expected
        assert torch.equal(
            torch.cat([part.tensor for part in actual], dim=axis), tensor
        )
        for part in actual:
            assert part.owner is source.owner
            assert (
                part.tensor.untyped_storage().data_ptr()
                == tensor.untyped_storage().data_ptr()
            )
