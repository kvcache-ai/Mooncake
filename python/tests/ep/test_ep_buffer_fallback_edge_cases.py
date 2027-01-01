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


def test_fallback_combine_uses_packed_ranges_and_keeps_valid_rows(monkeypatch):
    buf = _make_buf(rank=0, group_size=1, active_ranks=[1])

    def gather(outputs, value, group=None):
        outputs[0].copy_(value)

    monkeypatch.setattr(ep_mod.dist, "all_gather", gather)
    monkeypatch.setattr(ep_mod.dist, "all_gather_into_tensor", gather)
    monkeypatch.setattr(ep_mod.dist, "all_reduce", lambda tensor, group=None: None)

    # The first expert has holes, the last has a single valid row,
    # and the second produced a NaN for a route dropped after dispatch.
    src = torch.tensor([[-1, 2, -1, 0, 3], [-1, -1, 0, 1, 2], [-1, -1, 1, -1, -1]])
    ranges = torch.tensor([[(1 << 32) | 4], [(2 << 32) | 3], [(2 << 32) | 1]])
    values = torch.full((3, 5, 2), float("nan"), dtype=torch.bfloat16)
    values[0, 1] = 8
    values[0, 3] = 4
    values[1, 2] = 12
    values[1, 3] = 3
    values[2, 2] = 4
    ids = torch.tensor([[0, 0, 1], [1, 2, -1], [0, -1, -1]])
    weights = torch.tensor([[0.25, 0.25, 0.5], [1.0, 0.5, 0.0], [0.75, 0.0, 0.0]])

    combined, _, _ = buf._fallback_combine(
        values, ids, weights, src, ranges, 5, 3, False, False, None
    )
    assert combined.tolist() == [[8, 8], [5, 5], [6, 6]]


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
