"""GPU regression tests for DeepEP RDMA Engram Triton kernels (64-bit offsets)."""

import gc
import sys
from pathlib import Path

import pytest

_TWO_GIB = 1 << 31
_SRC = str(Path(__file__).resolve().parents[1] / "mooncake-store" / "src")


@pytest.fixture(autouse=True)
def _cleanup_cuda():
    yield
    try:
        import torch

        if torch.cuda.is_available():
            gc.collect()
            torch.cuda.empty_cache()
    except ImportError:
        pass


def _setup(min_gib: float = 0):
    torch = pytest.importorskip("torch")
    triton = pytest.importorskip("triton")
    if not torch.cuda.is_available():
        pytest.skip("requires CUDA")
    if min_gib and torch.cuda.mem_get_info()[0] < int(min_gib * (1 << 30)):
        pytest.skip(f"requires >= {min_gib} GiB free VRAM")
    if _SRC not in sys.path:
        sys.path.insert(0, _SRC)
    from engram.remote.deepep_rdma import kernels

    return torch, triton, kernels


def _u8(torch, rows, width, mod, xor=0, add=0):
    vals = torch.arange(rows * width, dtype=torch.int32, device="cuda") % mod
    return ((vals ^ xor) + add).to(torch.uint8).view(rows, width)


def _assert_all(t, val):
    assert t.min().item() == t.max().item() == val


def _run_finish(
    torch, triton, kernels, mapped, local, fetched, out, heads, width, slot
):
    n = mapped.numel()
    o0, o1 = out.stride()[:2]
    b = triton.next_power_of_2(width)
    args = (mapped, local.data_ptr(), fetched, out, n, heads, width, width, slot, 0)
    kernels.finish[(n,)](*args, o0, o1, b)
    torch.cuda.synchronize()


def _run_route(torch, kernels, ids, meta_rows, slot):
    meta = torch.tensor(meta_rows, dtype=torch.int64, device="cuda")
    mapped = torch.empty(ids.shape, dtype=torch.int32, device="cuda")
    remote = torch.empty_like(mapped)
    n, heads = ids.shape[0] * ids.shape[1], ids.shape[1]
    kernels.route[(1,)](
        ids, meta, mapped, remote, n, heads, *ids.stride(), slot, 0, 256, debug=True
    )
    torch.cuda.synchronize()
    return mapped, remote


def test_finish_strided_view_over_2gib():
    """Head-major >2 GiB strided view (o1 = 2**28, heads = 9) must not wrap negative."""
    torch, triton, kernels = _setup(min_gib=5)
    heads, tokens, width, o1_rows = 9, 3, 4096, 65536
    arena = torch.full(
        (_TWO_GIB + heads * o1_rows * width,), 0xAA, dtype=torch.uint8, device="cuda"
    )
    arena[_TWO_GIB:].zero_()
    out = arena[_TWO_GIB:].view(heads, o1_rows, width)[:, :tokens, :].permute(1, 0, 2)
    assert out.stride() == (width, 1 << 28, 1)
    out[2].fill_(0x55)

    local = _u8(torch, heads, width, 251)
    fetched = _u8(torch, tokens * heads, width, 241, xor=0x5A)
    mapped = torch.tensor(
        list(range(2 * heads)) + [-1] * heads, dtype=torch.int32, device="cuda"
    )

    _run_finish(
        torch, triton, kernels, mapped, local, fetched, out, heads, width, heads
    )
    _assert_all(arena[:_TWO_GIB], 0xAA)
    assert torch.equal(out[0], local)
    assert torch.equal(out[1], fetched[heads : 2 * heads])
    _assert_all(out[2], 0x55)


@pytest.mark.parametrize(
    "shape,stride,heads",
    [((2, 1, 64), (_TWO_GIB, 64, 1), 1), ((1, 2, 64), (64, _TWO_GIB, 1), 2)],
)
def test_finish_single_stride_2_pow_31(shape, stride, heads):
    """Single stride o0 or o1 == 2**31 must compile and write accurately."""
    torch, triton, kernels = _setup(min_gib=3)
    buf = torch.zeros((_TWO_GIB + 64,), dtype=torch.uint8, device="cuda")
    src = _u8(torch, 2, 64, 256)
    mapped = torch.tensor([0, 1], dtype=torch.int32, device="cuda")
    out = torch.as_strided(buf, size=shape, stride=stride)

    _run_finish(torch, triton, kernels, mapped, src, src, out, heads, 64, 8)
    assert torch.equal(out[0, 0], src[0])
    assert torch.equal(out[1, 0] if heads == 1 else out[0, 1], src[1])


def test_finish_contiguous_fetched_and_out_over_2gib():
    """Contiguous remote FETCHED and OUT offsets >= 2 GiB (row * stride >= 2**31)."""
    torch, triton, kernels = _setup(min_gib=9)
    heads, width, tokens = 8, 8192, 32_770  # rows >= 262_144 exceed 2 GiB
    rows = tokens * heads
    size = _TWO_GIB + rows * width

    fetched_arena = torch.full((size,), 0xCC, dtype=torch.uint8, device="cuda")
    out_arena = torch.full((size,), 0xAA, dtype=torch.uint8, device="cuda")
    fetched = fetched_arena[_TWO_GIB:].view(rows, width)
    out_arena[_TWO_GIB:].zero_()
    out = out_arena[_TWO_GIB:].view(tokens, heads, width)

    low, high = _u8(torch, 16, width, 199, add=1), _u8(torch, 16, width, 193, add=17)
    fetched[:16].copy_(low)
    fetched[262_144:].copy_(high)
    mapped = torch.full((rows,), -1, dtype=torch.int32, device="cuda")
    mapped[:16] = mapped[262_144:] = heads
    local = torch.zeros((heads, width), dtype=torch.uint8, device="cuda")

    _run_finish(
        torch, triton, kernels, mapped, local, fetched, out, heads, width, heads
    )
    _assert_all(out_arena[:_TWO_GIB], 0xAA)
    flat = out.view(rows, width)
    assert torch.equal(flat[:16], low) and torch.equal(flat[262_144:], high)
    assert flat[16].max().item() == 0


def test_route_strided_ids_over_2gib_and_stride_2_pow_31():
    """route must compute >=2**31 element offsets in int64 without wrap or compile error."""
    torch, _, kernels = _setup(min_gib=17)
    arena = torch.zeros((2 * _TWO_GIB + 1,), dtype=torch.int32, device="cuda")
    arena[0] = 99  # canary at -2**31
    ids_base = arena[_TWO_GIB:]
    ids_base[0], ids_base[_TWO_GIB] = 7, 42

    m1 = [[0], [0], [100], [0]]
    m9 = [[0] * 9, [0] * 9, [100] * 9, [0] * 9]
    m2 = [[0, 1], [0, 5], [100, 100], [0, 0]]
    cases = [
        ((9, 1), (1 << 28, 1), m1, (8, 0), 42, -1),
        ((1, 9), (1, 1 << 28), m9, (0, 8), 42, -1),
        ((2, 1), (_TWO_GIB, 1), m1, (1, 0), 42, -1),
        ((1, 2), (1, _TWO_GIB), m2, (0, 1), 147, 147),
    ]
    for shape, stride, meta_rows, p1, exp1, exp_rem1 in cases:
        ids = torch.as_strided(ids_base, size=shape, stride=stride)
        mapped, remote = _run_route(torch, kernels, ids, meta_rows, slot=100)
        assert mapped[0, 0].item() == 7
        assert mapped[p1].item() == exp1 and remote[p1].item() == exp_rem1


@pytest.mark.parametrize("dtype_name", ["int32", "int64"])
def test_route_broadcast_and_masked_ids(dtype_name):
    """Broadcasted s0 == 0, masked -1 IDs, offsets, and multi-shard routing."""
    torch, _, kernels = _setup()
    ids = torch.tensor(
        [[15, -1, 22]], dtype=getattr(torch, dtype_name), device="cuda"
    ).expand(4, 3)
    meta_rows = [[0, 1, 1], [0, 3, 7], [10, 10, 10], [10, 0, 20]]
    mapped, remote = _run_route(torch, kernels, ids, meta_rows, slot=50)
    assert mapped.tolist() == [[5, -1, 59]] * 4
    assert remote.tolist() == [[-1, -1, 59]] * 4
