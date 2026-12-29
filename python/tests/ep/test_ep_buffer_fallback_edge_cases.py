import torch
from mooncake import mooncake_ep_buffer as ep_mod
from mooncake.mooncake_ep_buffer import Buffer


def _make_buf(rank: int, group_size: int, active_ranks: list[int]) -> Buffer:
    buf = object.__new__(Buffer)
    buf.rank = rank
    buf.group_size = group_size
    buf.group = None
    buf._active_ranks_list = lambda device: list(active_ranks)
    return buf


def test_fallback_dispatch_and_combine_handle_inactive_rank_with_more_tokens(
    monkeypatch,
):
    buf = _make_buf(rank=0, group_size=2, active_ranks=[0, 1])

    def _fake_all_gather(out_list, inp, group=None):
        out_list[0].fill_(8)
        out_list[1].fill_(4)

    def _fake_all_gather_into_tensor(out, inp, group=None):
        assert out.shape[0] == 2
        assert out.shape[1:] == inp.shape
        out.zero_()
        out[0].copy_(inp)

    monkeypatch.setattr(ep_mod.dist, "all_gather", _fake_all_gather)
    monkeypatch.setattr(
        ep_mod.dist, "all_gather_into_tensor", _fake_all_gather_into_tensor
    )
    monkeypatch.setattr(ep_mod.dist, "all_reduce", lambda t, group=None: None)

    x = torch.ones((8, 16), dtype=torch.bfloat16)
    topk_idx = torch.zeros((8, 2), dtype=torch.int64)
    topk_w = torch.ones((8, 2), dtype=torch.float32)

    recv_x, _recv_scales, recv_count, src_info, layout_range, *_ = (
        buf._fallback_dispatch(
            x,
            topk_idx,
            num_max_dispatch_tokens_per_rank=8,
            num_experts=2,
            use_fp8=False,
            return_recv_hook=False,
        )
    )
    assert recv_x.shape[0] == 1
    assert recv_count.shape == (1,)

    out = torch.empty((8, 16), dtype=torch.bfloat16)
    combined, *_ = buf._fallback_combine(
        recv_x,
        topk_idx,
        topk_w,
        src_info,
        layout_range,
        num_max_dispatch_tokens_per_rank=8,
        num_experts=2,
        zero_copy=False,
        return_recv_hook=False,
        out=out,
    )
    assert combined.shape == (8, 16)
    assert torch.equal(out, combined)


def test_fallback_combine_ignores_negative_src_info_sentinels(monkeypatch):
    buf = _make_buf(rank=0, group_size=1, active_ranks=[1])

    def _fake_all_gather(out_list, inp, group=None):
        out_list[0].copy_(inp)

    def _fake_all_gather_into_tensor(out, inp, group=None):
        out[0].copy_(inp)

    monkeypatch.setattr(ep_mod.dist, "all_gather", _fake_all_gather)
    monkeypatch.setattr(
        ep_mod.dist, "all_gather_into_tensor", _fake_all_gather_into_tensor
    )
    monkeypatch.setattr(ep_mod.dist, "all_reduce", lambda t, group=None: None)

    topk_idx = torch.zeros((3, 1), dtype=torch.int64)
    topk_w = torch.ones((3, 1), dtype=torch.float32)
    src_info = torch.tensor([[0, -1, -1]], dtype=torch.int64)
    layout_range = torch.tensor([[(0 << 32) | 2]], dtype=torch.int64)
    expert_buf = torch.tensor(
        [[[5.0, 5.0], [7.0, 7.0], [0.0, 0.0]]], dtype=torch.bfloat16
    )

    combined, _, _ = buf._fallback_combine(
        expert_buf,
        topk_idx,
        topk_w,
        src_info,
        layout_range,
        num_max_dispatch_tokens_per_rank=3,
        num_experts=1,
        zero_copy=False,
        return_recv_hook=False,
        out=None,
    )
    assert combined.tolist() == [[5.0, 5.0], [0.0, 0.0], [0.0, 0.0]]


def test_fallback_dispatch_pads_empty_and_partially_routed_experts(monkeypatch):
    buf = _make_buf(rank=0, group_size=1, active_ranks=[1])

    def gather(sizes, size, group=None):
        sizes[0].copy_(size)

    def gather_into(out, inp, group=None):
        out[0].copy_(inp)

    monkeypatch.setattr(ep_mod.dist, "all_gather", gather)
    monkeypatch.setattr(ep_mod.dist, "all_gather_into_tensor", gather_into)
    x = torch.arange(3 * 256, dtype=torch.bfloat16).view(3, 256)
    x[1].zero_()
    ids = torch.tensor([[0, 2], [0, -1], [2, 2]])
    expected = x.new_zeros(3, 4, 256)
    expected[0, :2] = x[:2]
    expected[2, :2] = x[[0, 2]]
    for use_fp8 in (False, True):
        values, scales, counts, src, ranges, *_ = buf._fallback_dispatch(
            x, ids, 4, 3, use_fp8, False
        )
        assert counts.tolist() == [2, 0, 2]
        assert src.tolist() == [[0, 1, -1, -1], [-1] * 4, [0, 2, -1, -1]]
        assert ranges.tolist() == [[2], [0], [2]]
        if use_fp8:
            fp8, ref_scales = buf._fp8_cast(expected.view(-1, 256))
            assert torch.equal(
                values.view(torch.uint8), fp8.view_as(values).view(torch.uint8)
            )
            assert torch.equal(scales, ref_scales.view_as(scales))
        else:
            assert scales is None
            assert torch.equal(values, expected)


def test_fallback_dispatch_rank_order_and_shared_fp8_rows(monkeypatch):
    buf = _make_buf(rank=0, group_size=2, active_ranks=[1, 1])
    x = torch.arange(4 * 128, dtype=torch.bfloat16).view(2, 2, 128)
    ids = torch.tensor([[[1, 1], [0, 1]], [[0, 1], [0, 0]]])

    def gather(sizes, size, group=None):
        for output in sizes:
            output.copy_(size)

    def gather_into(out, inp, group=None):
        out.copy_(x if inp.dtype == x.dtype else ids)

    monkeypatch.setattr(ep_mod.dist, "all_gather", gather)
    monkeypatch.setattr(ep_mod.dist, "all_gather_into_tensor", gather_into)
    data, scales, count, src, layout, *_ = buf._fallback_dispatch(
        x[0], ids[0], 2, 4, True, False
    )
    assert count.tolist() == [3, 3]
    assert src.tolist() == [[1, 0, 1, -1], [0, 1, 0, -1]]
    assert layout.tolist() == [[1, (1 << 32) | 2], [2, (2 << 32) | 1]]
    expected = x.new_zeros(2, 4, 128)
    expected[0, :3] = x.flatten(0, 1)[1:]
    expected[1, :3] = x.flatten(0, 1)[:3]
    payload, inverse = buf._fp8_cast(expected.flatten(0, 1))
    assert torch.equal(data.view(torch.uint8), payload.view_as(data).view(torch.uint8))
    assert torch.equal(scales, inverse.view_as(scales))


def test_fallback_fp8_single_expert_and_empty_batches(monkeypatch):
    buf = _make_buf(rank=0, group_size=1, active_ranks=[1])

    def gather(sizes, size, group=None):
        sizes[0].copy_(size)

    def gather_into(out, inp, group=None):
        out[0].copy_(inp)

    monkeypatch.setattr(ep_mod.dist, "all_gather", gather)
    monkeypatch.setattr(ep_mod.dist, "all_gather_into_tensor", gather_into)
    x = torch.arange(3 * 128, dtype=torch.bfloat16).view(3, 128)
    ids = torch.tensor([[0], [-1], [0]])
    for n, capacity in ((3, 3), (0, 3), (0, 0)):
        data, scales, count, *_ = buf._fallback_dispatch(
            x[:n], ids[:n], capacity, 1, True, False
        )
        assert count.item() == (2 if n else 0)
        assert data.shape == (1, capacity, 128)
        assert scales.shape == (1, capacity, 1)
        if capacity:
            expected = torch.zeros_like(x)
            if n:
                expected[:2] = x[[0, 2]]
            payload, inverse = buf._fp8_cast(expected)
            assert torch.equal(data[0].view(torch.uint8), payload.view(torch.uint8))
            assert torch.equal(scales[0], inverse)


def test_fallback_dispatch_skips_masked_sources_and_padding(monkeypatch):
    buf = _make_buf(rank=0, group_size=4, active_ranks=[1, 1, 1, 1])
    x = torch.arange(4 * 3 * 128, dtype=torch.bfloat16).reshape(4, 3, 128)
    ids = torch.zeros((4, 3, 1), dtype=torch.int64)
    ids[3, 0] = 1

    def gather(sizes, size, group=None):
        for output, count in zip(sizes, [1, 3, 0, 2]):
            output.fill_(count)

    def gather_into(out, inp, group=None):
        # The second source can send valid rows before the receiver masks it.
        out.copy_(x if inp.dtype == x.dtype else ids)

    monkeypatch.setattr(ep_mod.dist, "all_gather", gather)
    monkeypatch.setattr(ep_mod.dist, "all_gather_into_tensor", gather_into)
    data, _, count, src, layout, *_ = buf._fallback_dispatch(
        x[0, :1],
        ids[0, :1],
        3,
        4,
        False,
        False,
        active_ranks=torch.tensor([1, 0, 1, 1]),
    )
    assert count.tolist() == [2]
    assert layout.tolist() == [[1, 0, 0, (1 << 32) | 1]]
    assert src[0, :2].tolist() == [0, 1]
    assert (src[0, 2:] == -1).all()
    assert torch.equal(data[0, :2], torch.stack((x[0, 0], x[3, 1])))
    assert not data[0, 2:].count_nonzero()
