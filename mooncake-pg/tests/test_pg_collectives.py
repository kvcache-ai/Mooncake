import ctypes
import threading
import unittest

import torch
import torch.distributed as dist
import torch.multiprocessing as mp
from mooncake import pg

from pg_test_utils import (
    MooncakePGCPUBackendTestCase,
    MooncakePGCUDABackendTestCase,
    MooncakePGMUSABackendTestCase,
    MooncakePGWorkerContext,
    MooncakePGXPUBackendTestCase,
    cuda_runtime_available,
    temporary_env,
    wait_until,
)
from transfer_fault_injection import TransferFault, preload_transfer_fault


def _collective_payload(
    ctx: MooncakePGWorkerContext,
    case_name: str,
    case_arg: str | None,
) -> dict:
    device = ctx.device
    rank = ctx.rank
    world_size = ctx.world_size
    device_type = ctx.device_type

    if case_name == "world_init_without_pg_options":
        tensor = torch.tensor([rank + 1], dtype=torch.int32, device=device)
        dist.all_reduce(tensor, op=dist.ReduceOp.SUM)
        return {"value": int(tensor.cpu().item())}

    if case_name == "allreduce":
        if case_arg == "sum":
            tensor = torch.tensor([rank + 1], dtype=torch.int32, device=device)
            op = dist.ReduceOp.SUM
        elif case_arg == "min":
            tensor = torch.tensor([rank + 10], dtype=torch.int32, device=device)
            op = dist.ReduceOp.MIN
        elif case_arg == "max":
            tensor = torch.tensor([rank + 10], dtype=torch.int32, device=device)
            op = dist.ReduceOp.MAX
        elif case_arg == "product":
            tensor = torch.tensor([2], dtype=torch.int32, device=device)
            op = dist.ReduceOp.PRODUCT
        else:
            raise ValueError(f"unsupported allreduce case_arg: {case_arg}")
        dist.all_reduce(tensor, op=op)
        return {"value": int(tensor.cpu().item())}

    if case_name == "broadcast":
        tensor = torch.tensor(
            [111 if rank == 0 else -1], dtype=torch.int32, device=device
        )
        dist.broadcast(tensor, src=0)
        return {"value": int(tensor.cpu().item())}

    if case_name == "noncontiguous_collectives":

        def make_matrix(values: torch.Tensor, transposed: bool) -> torch.Tensor:
            storage = torch.empty((2, 2), dtype=torch.int32, device=device)
            tensor = storage.t() if transposed else storage
            tensor.copy_(values)
            return tensor

        transposed = rank % 2 == 0
        errors = []
        broadcast = make_matrix(
            torch.full((2, 2), -1, dtype=torch.int32, device=device), transposed
        )
        if rank == 0:
            broadcast.copy_(torch.tensor([[1, 2], [3, 4]], device=device))
        dist.broadcast(broadcast, src=0)
        if broadcast.cpu().tolist() != [[1, 2], [3, 4]]:
            errors.append("broadcast returned incorrect logical values")

        allreduce = make_matrix(
            torch.arange(4, dtype=torch.int32, device=device).view(2, 2) + rank,
            transposed,
        )
        dist.all_reduce(allreduce, op=dist.ReduceOp.SUM)
        rank_sum = world_size * (world_size - 1) // 2
        expected = (
            torch.arange(4, dtype=torch.int32, device=device)
            .view(2, 2)
            .mul(world_size)
            .add(rank_sum)
        )
        if allreduce.cpu().tolist() != expected.cpu().tolist():
            errors.append("all_reduce returned incorrect logical values")

        allgather_input = make_matrix(
            torch.arange(4, dtype=torch.int32, device=device).view(2, 2) + rank,
            transposed,
        )
        allgather_outputs = [
            make_matrix(
                torch.zeros((2, 2), dtype=torch.int32, device=device),
                peer % 2 != 0,
            )
            for peer in range(world_size)
        ]
        dist.all_gather(allgather_outputs, allgather_input)
        if [item.cpu().tolist() for item in allgather_outputs] != [
            (torch.arange(4, dtype=torch.int32).view(2, 2) + peer).tolist()
            for peer in range(world_size)
        ]:
            errors.append("all_gather returned incorrect logical values")

        gather_input = make_matrix(
            torch.arange(4, dtype=torch.int32, device=device).view(2, 2) + rank,
            transposed,
        )
        if rank == 0:
            gather_outputs = [
                make_matrix(
                    torch.zeros((2, 2), dtype=torch.int32, device=device),
                    peer % 2 != 0,
                )
                for peer in range(world_size)
            ]
            dist.gather(gather_input, gather_outputs, dst=0)
            if [item.cpu().tolist() for item in gather_outputs] != [
                (torch.arange(4).view(2, 2) + peer).tolist()
                for peer in range(world_size)
            ]:
                errors.append("gather returned incorrect logical values")
        else:
            dist.gather(gather_input, dst=0)

        reduce_input = make_matrix(
            torch.arange(4, dtype=torch.int32, device=device).view(2, 2) + rank,
            transposed,
        )
        dist.reduce(reduce_input, dst=0, op=dist.ReduceOp.SUM)
        if rank == 0:
            expected_reduce = (
                torch.arange(4, dtype=torch.int32)
                .view(2, 2)
                .mul(world_size)
                .add(rank_sum)
            )
            if reduce_input.cpu().tolist() != expected_reduce.tolist():
                errors.append("reduce returned incorrect logical values")

        scatter_output = make_matrix(
            torch.zeros((2, 2), dtype=torch.int32, device=device), transposed
        )
        if rank == 0:
            scatter_inputs = []
            for peer in range(world_size):
                scatter_inputs.append(
                    make_matrix(
                        torch.arange(4, dtype=torch.int32, device=device)
                        .view(2, 2)
                        .add(peer * 10),
                        peer % 2 == 0,
                    )
                )
            dist.scatter(scatter_output, scatter_inputs, src=0)
        else:
            dist.scatter(scatter_output, src=0)
        expected_scatter = (torch.arange(4).view(2, 2) + rank * 10).tolist()
        if scatter_output.cpu().tolist() != expected_scatter:
            errors.append("scatter returned incorrect logical values")

        allgather_base_input_storage = torch.empty(
            (2, 2), dtype=torch.int32, device=device
        )
        allgather_base_input = allgather_base_input_storage[:, 0]
        allgather_base_input.copy_(
            torch.tensor([rank * 10, rank * 10 + 1], dtype=torch.int32, device=device)
        )
        allgather_base_output_storage = torch.empty(
            (world_size * 2, 2), dtype=torch.int32, device=device
        )
        allgather_base_output = allgather_base_output_storage[:, 0]
        dist.all_gather_into_tensor(allgather_base_output, allgather_base_input)
        expected_allgather_base = [
            value for peer in range(world_size) for value in (peer * 10, peer * 10 + 1)
        ]
        if allgather_base_output.cpu().tolist() != expected_allgather_base:
            errors.append("all_gather_into_tensor returned incorrect values")

        reduce_scatter_base_input_storage = torch.empty(
            (world_size * 2, 2), dtype=torch.int32, device=device
        )
        reduce_scatter_base_input = reduce_scatter_base_input_storage[:, 0]
        reduce_scatter_base_input.copy_(
            torch.arange(world_size * 2, dtype=torch.int32, device=device) * 10 + rank
        )
        reduce_scatter_base_output_storage = torch.empty(
            (2, 2), dtype=torch.int32, device=device
        )
        reduce_scatter_base_output = reduce_scatter_base_output_storage[:, 0]
        dist.reduce_scatter_tensor(
            reduce_scatter_base_output,
            reduce_scatter_base_input,
            op=dist.ReduceOp.SUM,
        )
        rank_sum = world_size * (world_size - 1) // 2
        expected_reduce_scatter_base = [
            rank * 20 * world_size + rank_sum,
            (rank * 20 + 10) * world_size + rank_sum,
        ]
        if reduce_scatter_base_output.cpu().tolist() != expected_reduce_scatter_base:
            errors.append("reduce_scatter_tensor returned incorrect values")

        if errors:
            raise AssertionError("; ".join(errors))
        return {"value": "ok"}

    if case_name == "contiguous_peer_slice_views":
        # 1) Contiguous unbind(0)/chunk(W) views and offset arena sub-slices
        # with boundary sentinels across all_gather, all_to_all, gather, scatter.
        n = 16
        arena = torch.full(
            (world_size * n + 8,), -99, dtype=torch.float32, device=device
        )
        ag_outputs = list(arena[4 : 4 + world_size * n].view(world_size, n).unbind(0))
        ag_input = torch.arange(n, dtype=torch.float32, device=device) + rank * 100
        dist.all_gather(ag_outputs, ag_input)
        for peer in range(world_size):
            expected = torch.arange(n, dtype=torch.float32, device=device) + peer * 100
            assert torch.equal(ag_outputs[peer], expected), f"all_gather peer {peer}"
        assert torch.all(arena[:4] == -99) and torch.all(arena[-4:] == -99)

        a2a_in_buf = torch.stack(
            [
                torch.arange(n, dtype=torch.float32, device=device)
                + rank * 1000
                + peer * 10
                for peer in range(world_size)
            ],
            dim=0,
        )
        a2a_out_buf = torch.full_like(a2a_in_buf, -1.0)
        dist.all_to_all(
            list(a2a_out_buf.chunk(world_size)), list(a2a_in_buf.chunk(world_size))
        )
        for peer in range(world_size):
            expected = (
                torch.arange(n, dtype=torch.float32, device=device)
                + peer * 1000
                + rank * 10
            )
            assert torch.equal(a2a_out_buf[peer], expected), f"all_to_all peer {peer}"

        # 2) Multi-chunk ((16 MiB // world_size) + 1 MiB per peer) in-place all_gather and scatter.
        big_n = ((1 << 22) // world_size) + (
            1 << 18
        )  # (16 MiB // world_size) + 1 MiB in float32
        big_buf = torch.empty((world_size, big_n), dtype=torch.float32, device=device)
        big_outputs = list(big_buf.unbind(0))
        big_outputs[rank].fill_(float(rank + 1))
        dist.all_gather(big_outputs, big_outputs[rank])
        for peer in range(world_size):
            assert torch.equal(
                big_outputs[peer],
                torch.full(
                    (big_n,), float(peer + 1), dtype=torch.float32, device=device
                ),
            ), f"in-place multi-chunk all_gather peer {peer}"

        if rank == 0:
            big_scatter_buf = torch.stack(
                [
                    torch.full(
                        (big_n,),
                        float(peer * 7 + 3),
                        dtype=torch.float32,
                        device=device,
                    )
                    for peer in range(world_size)
                ],
                dim=0,
            )
            big_scatter_inputs = list(big_scatter_buf.unbind(0))
            big_scatter_out = big_scatter_inputs[0]
            dist.scatter(big_scatter_out, big_scatter_inputs, src=0)
        else:
            big_scatter_out = torch.empty(big_n, dtype=torch.float32, device=device)
            dist.scatter(big_scatter_out, src=0)
        assert torch.equal(
            big_scatter_out,
            torch.full(
                (big_n,), float(rank * 7 + 3), dtype=torch.float32, device=device
            ),
        ), "in-place multi-chunk scatter"

        # 3) Misaligned intra-storage overlap fallback (all_gather, all_to_all, scatter).
        ov_n = 1024
        ov_buf = (
            torch.arange(world_size * ov_n + 128, dtype=torch.float32, device=device)
            + rank * 10000
        )
        ov_in = ov_buf[64 : 64 + ov_n]
        ov_in_expected_self = ov_in.clone()
        ov_outs = [ov_buf[i * ov_n : (i + 1) * ov_n] for i in range(world_size)]
        dist.all_gather(ov_outs, ov_in)
        assert torch.equal(ov_outs[rank], ov_in_expected_self)
        for peer in range(world_size):
            expected = (
                torch.arange(64, 64 + ov_n, dtype=torch.float32, device=device)
                + peer * 10000
            )
            assert torch.equal(
                ov_outs[peer], expected
            ), f"overlap all_gather peer {peer}"

        a2a_ov_buf = (
            torch.arange(world_size * ov_n + 64, dtype=torch.float32, device=device)
            + rank * 100000
        )
        a2a_ov_in = [a2a_ov_buf[i * ov_n : (i + 1) * ov_n] for i in range(world_size)]
        a2a_ov_out = [
            a2a_ov_buf[32 + i * ov_n : 32 + (i + 1) * ov_n] for i in range(world_size)
        ]
        dist.all_to_all(a2a_ov_out, a2a_ov_in)
        for peer in range(world_size):
            expected = (
                torch.arange(
                    rank * ov_n, (rank + 1) * ov_n, dtype=torch.float32, device=device
                )
                + peer * 100000
            )
            assert torch.equal(
                a2a_ov_out[peer], expected
            ), f"overlap all_to_all peer {peer}"

        if rank == 0:
            sc_ov_buf = torch.arange(
                world_size * ov_n + 64, dtype=torch.float32, device=device
            )
            sc_ov_in = [sc_ov_buf[i * ov_n : (i + 1) * ov_n] for i in range(world_size)]
            sc_ov_out = sc_ov_buf[32 : 32 + ov_n]
            dist.scatter(sc_ov_out, sc_ov_in, src=0)
        else:
            sc_ov_out = torch.empty(ov_n, dtype=torch.float32, device=device)
            dist.scatter(sc_ov_out, src=0)
        expected_sc_ov = torch.arange(
            rank * ov_n, (rank + 1) * ov_n, dtype=torch.float32, device=device
        )
        assert torch.equal(sc_ov_out, expected_sc_ov), "overlap scatter"

        # 4) is_neg() rejection and bit-exactness.
        if hasattr(torch, "_neg_view"):
            neg_src = (
                torch.arange(1, n + 1, dtype=torch.float32, device=device) + rank * 10
            )
            neg_in = torch._neg_view(neg_src)
            neg_out_buf = torch.zeros(
                (world_size, n), dtype=torch.float32, device=device
            )
            neg_outs = [torch._neg_view(t) for t in neg_out_buf.unbind(0)]
            dist.all_gather(neg_outs, neg_in)
            for peer in range(world_size):
                expected = -(
                    torch.arange(1, n + 1, dtype=torch.float32, device=device)
                    + peer * 10
                )
                assert torch.equal(
                    neg_outs[peer], expected
                ), f"neg all_gather peer {peer}"

            neg_bcast_base = torch.full(
                (n,), float(rank + 5), dtype=torch.float32, device=device
            )
            neg_bcast = torch._neg_view(neg_bcast_base)
            dist.broadcast(neg_bcast, src=0)
            assert torch.equal(
                neg_bcast, torch.full((n,), -5.0, dtype=torch.float32, device=device)
            ), "neg broadcast"

        if world_size >= 2 and rank in (0, 1):
            p2p_expected = torch.arange(1, 5, dtype=torch.float32, device=device).view(
                2, 2
            )
            if rank == 0:
                send_t = torch.empty((2, 2), dtype=torch.float32, device=device).t()
                send_t.copy_(p2p_expected)
                dist.send(send_t, dst=1)
            else:
                recv_t = torch.full(
                    (2, 2), -1.0, dtype=torch.float32, device=device
                ).t()
                dist.recv(recv_t, src=0)
                assert torch.equal(recv_t, p2p_expected), "non-contiguous recv"

        # 5) requires_grad=True leaf/fallback copy-backs, async staged inputs, and 0-element views.
        grad_buf = torch.zeros(
            (world_size, n), dtype=torch.float32, device=device, requires_grad=True
        )
        grad_outs = list(grad_buf.unbind(0))
        grad_in = torch.full((n,), float(rank + 2), dtype=torch.float32, device=device)
        dist.all_gather(grad_outs, grad_in)
        for peer in range(world_size):
            assert torch.equal(
                grad_outs[peer].detach(),
                torch.full((n,), float(peer + 2), dtype=torch.float32, device=device),
            )

        ov_grad = (
            torch.arange(world_size * n + 8, dtype=torch.float32, device=device)
            + rank * 100
        ).requires_grad_(True)
        ov_grad_outs = [ov_grad[i * n : (i + 1) * n] for i in range(world_size)]
        dist.all_gather(ov_grad_outs, ov_grad[4 : 4 + n])
        for peer in range(world_size):
            expected_ov = (
                torch.arange(4, 4 + n, dtype=torch.float32, device=device) + peer * 100
            )
            assert torch.equal(
                ov_grad_outs[peer].detach(), expected_ov
            ), f"overlap grad all_gather peer {peer}"

        bcast_grad_view = torch.zeros(
            (2, 2), dtype=torch.float32, device=device, requires_grad=True
        ).t()
        if rank == 0:
            with torch.no_grad():
                bcast_grad_view.copy_(
                    torch.tensor([[1.0, 2.0], [3.0, 4.0]], device=device)
                )
        dist.broadcast(bcast_grad_view, src=0)
        assert torch.equal(
            bcast_grad_view.detach().cpu(), torch.tensor([[1.0, 2.0], [3.0, 4.0]])
        )

        if world_size >= 2 and rank in (0, 1):
            if rank == 0:
                dist.send(torch.tensor([[5.0, 6.0], [7.0, 8.0]], device=device), dst=1)
            else:
                recv_grad = torch.zeros(
                    (2, 2), dtype=torch.float32, device=device, requires_grad=True
                ).t()
                dist.recv(recv_grad, src=0)
                assert torch.equal(
                    recv_grad.detach().cpu(), torch.tensor([[5.0, 6.0], [7.0, 8.0]])
                )

        # Async fallback all_to_all and scatter dropping caller refs before wait().
        from contextlib import nullcontext

        stream_ctx = (
            torch.cuda.stream(torch.cuda.Stream(device=device))
            if device_type == "cuda"
            else nullcontext()
        )
        with stream_ctx:
            staged_in = []
            for peer in range(world_size):
                t = torch.empty((2, 2), dtype=torch.float32, device=device).t()
                t.copy_(
                    torch.arange(4, dtype=torch.float32, device=device).view(2, 2)
                    + rank * 100
                    + peer * 10
                )
                staged_in.append(t)
            staged_out = [
                torch.empty((2, 2), dtype=torch.float32, device=device)
                for _ in range(world_size)
            ]
            a2a_work = dist.all_to_all(staged_out, staged_in, async_op=True)
            del staged_in
            a2a_work.wait()
            for peer in range(world_size):
                expected = (
                    torch.arange(4, dtype=torch.float32, device=device).view(2, 2)
                    + peer * 100
                    + rank * 10
                )
                assert torch.equal(
                    staged_out[peer], expected
                ), f"staged async all_to_all peer {peer}"

            sc_staged_out = torch.empty((2, 2), dtype=torch.float32, device=device)
            if rank == 0:
                sc_staged_in = []
                for peer in range(world_size):
                    t = torch.empty((2, 2), dtype=torch.float32, device=device).t()
                    t.copy_(
                        torch.arange(4, dtype=torch.float32, device=device).view(2, 2)
                        + peer * 20
                    )
                    sc_staged_in.append(t)
                sc_work = dist.scatter(
                    sc_staged_out, sc_staged_in, src=0, async_op=True
                )
                del sc_staged_in
            else:
                sc_work = dist.scatter(sc_staged_out, src=0, async_op=True)
            sc_work.wait()
            expected_sc = (
                torch.arange(4, dtype=torch.float32, device=device).view(2, 2)
                + rank * 20
            )
            assert torch.equal(sc_staged_out, expected_sc), "staged async scatter"

        empty_in = torch.empty((0,), dtype=torch.float32, device=device)
        empty_outs = [
            torch.empty((0,), dtype=torch.float32, device=device)
            for _ in range(world_size)
        ]
        dist.all_gather(empty_outs, empty_in)

        return {"value": "ok"}

    if case_name == "all_gather_into_tensor":
        local = torch.tensor([rank], dtype=torch.int32, device=device)
        gathered = torch.empty(world_size, dtype=torch.int32, device=device)
        dist.all_gather_into_tensor(gathered, local)
        return {"value": gathered.cpu().tolist()}

    if case_name == "all_gather_list":
        local = torch.tensor([rank], dtype=torch.int32, device=device)
        gathered = [torch.empty_like(local) for _ in range(world_size)]
        dist.all_gather(gathered, local)
        return {"value": [int(t.cpu().item()) for t in gathered]}

    if case_name == "reduce_scatter_sum":
        input_buf = torch.arange(
            rank * world_size,
            (rank + 1) * world_size,
            dtype=torch.int32,
            device=device,
        )
        output = torch.empty(1, dtype=torch.int32, device=device)
        if hasattr(dist, "reduce_scatter_tensor"):
            dist.reduce_scatter_tensor(output, input_buf, op=dist.ReduceOp.SUM)
        else:
            dist.reduce_scatter(
                output, list(input_buf.chunk(world_size)), op=dist.ReduceOp.SUM
            )
        return {"value": output.cpu().tolist()}

    if case_name == "barrier":
        dist.barrier()
        return {"value": "ok"}

    if case_name == "gather":
        tensor = torch.tensor([rank], dtype=torch.int32, device=device)
        if rank == 0:
            gather_list = [torch.empty_like(tensor) for _ in range(world_size)]
            dist.gather(tensor, gather_list, dst=0)
            return {"value": [int(item.cpu().item()) for item in gather_list]}
        dist.gather(tensor, dst=0)
        return {"value": None}

    if case_name == "scatter":
        tensor = torch.zeros(1, dtype=torch.int32, device=device)
        if rank == 0:
            scatter_list = [
                torch.tensor([peer], dtype=torch.int32, device=device)
                for peer in range(world_size)
            ]
            dist.scatter(tensor, scatter_list, src=0)
        else:
            dist.scatter(tensor, src=0)
        return {"value": int(tensor.cpu().item())}

    if case_name == "reduce":
        tensor = torch.tensor([1], dtype=torch.int32, device=device)
        dist.reduce(tensor, dst=0, op=dist.ReduceOp.SUM)
        return {"value": int(tensor.cpu().item()) if rank == 0 else None}

    if case_name == "async_allreduce":
        tensor = torch.tensor([rank + 1], dtype=torch.int32, device=device)
        work = dist.all_reduce(tensor, op=dist.ReduceOp.SUM, async_op=True)
        work.wait()
        if device_type == "cuda":
            torch.cuda.synchronize(device)
        return {"value": int(tensor.cpu().item())}

    if case_name == "peer_slice_odd_widths":
        peers = range(world_size)
        for width in (1, 3, 17, 63, 257):
            offsets = torch.arange(width, device=device)

            def payload(base, stride):
                return (base + offsets % stride).to(torch.uint8)

            ag = torch.empty((world_size, width), dtype=torch.uint8, device=device)
            dist.all_gather_into_tensor(ag.view(-1), payload((rank + 1) * 7, 13))
            expected = torch.stack([payload((p + 1) * 7, 13) for p in peers])
            assert torch.equal(ag, expected), f"all_gather width={width}"

            rs = torch.empty_like(ag[0])
            chunks = [torch.full_like(rs, p + 1) for p in peers]
            dist.reduce_scatter_tensor(rs, torch.cat(chunks), op=dist.ReduceOp.SUM)
            expected_rs = torch.full_like(rs, (rank + 1) * world_size)
            assert torch.equal(rs, expected_rs), f"reduce_scatter {width=}"

            received = [torch.empty_like(rs) for _ in peers]
            dist.all_to_all(received, [payload(rank * 16 + p + 1, 11) for p in peers])
            for p in peers:
                expected = payload(p * 16 + rank + 1, 11)
                assert torch.equal(received[p], expected), f"all_to_all {width=} {p=}"

            gathered = [torch.empty_like(rs) for _ in peers] if rank == 0 else None
            dist.gather(payload((rank + 1) * 11, 7), gathered, dst=0)
            if rank == 0:
                for p in peers:
                    expected = payload((p + 1) * 11, 7)
                    assert torch.equal(gathered[p], expected), f"gather {width=} {p=}"

            values = [payload((p + 1) * 13, 5) for p in peers] if rank == 0 else None
            out = torch.empty_like(rs)
            dist.scatter(out, values, src=0)
            assert torch.equal(out, payload((rank + 1) * 13, 5)), f"scatter {width=}"
        return {"value": "ok"}

    raise ValueError(f"unsupported collective case_name: {case_name}")


def _allreduce_boundaries_worker(ctx: MooncakePGWorkerContext) -> None:
    ctx.init_group()
    cases = 0
    for dtype in (
        torch.float32,
        torch.float16,
        torch.bfloat16,
        torch.int32,
        torch.int64,
    ):
        for count in (0, 1, 3, 17, 2049, 65539):
            # Offset by one element to exercise unaligned packs and guard both
            # ends, including empty owner shards and nonuniform channel tails.
            storage = torch.full((count + 2,), -7, dtype=dtype, device=ctx.device)
            tensor = storage[1:-1]
            base = (torch.arange(count, device=ctx.device) % 3 + 1).to(dtype)
            for op in (
                dist.ReduceOp.SUM,
                dist.ReduceOp.PRODUCT,
                dist.ReduceOp.MIN,
                dist.ReduceOp.MAX,
            ):
                if op == dist.ReduceOp.PRODUCT:
                    tensor.fill_(2)
                    expected = torch.full_like(base, 2**ctx.world_size)
                else:
                    tensor.copy_(base + ctx.rank)
                    if op == dist.ReduceOp.SUM:
                        expected = (
                            base * ctx.world_size
                            + ctx.world_size * (ctx.world_size - 1) // 2
                        )
                    elif op == dist.ReduceOp.MIN:
                        expected = base
                    else:
                        expected = base + ctx.world_size - 1
                dist.all_reduce(tensor, op=op)
                assert torch.equal(tensor, expected), (dtype, count, op, ctx.rank)
                assert storage[0].item() == storage[-1].item() == -7
                cases += 1

    # Cross a complete 32-channel tile at 2/8 ranks with the default workspace.
    large = torch.empty((1 << 22) + 3, device=ctx.device)
    for _ in range(3):
        large.fill_(ctx.rank + 1)
        dist.all_reduce(large)
        assert bool(torch.all(large == ctx.world_size * (ctx.world_size + 1) // 2))
    ctx.record_result({"cases": cases})


def _allreduce_graph_replay_worker(ctx: MooncakePGWorkerContext) -> None:
    ctx.init_group()
    tensor = torch.full((131073,), ctx.rank + 1, device=ctx.device)
    dist.all_reduce(tensor)
    torch.cuda.synchronize(ctx.device)
    graph = torch.cuda.CUDAGraph()
    with torch.cuda.graph(graph):
        tensor.fill_(ctx.rank + 1)
        dist.all_reduce(tensor)
    expected = ctx.world_size * (ctx.world_size + 1) // 2
    for iteration in range(12):
        # Interleave different launch/channel sizes with replay on the same
        # communicator so protocol progress cannot be captured as constants.
        graph.replay()
        other = torch.full(
            (1 if iteration % 2 else 8193,), ctx.rank + 1, device=ctx.device
        )
        dist.all_reduce(other)
        torch.cuda.synchronize(ctx.device)
        assert bool(torch.all(tensor == expected))
        assert bool(torch.all(other == expected))
    graph.reset()
    torch.cuda.synchronize(ctx.device)
    ctx.record_result({"replays": 12})


def _collective_worker(
    ctx: MooncakePGWorkerContext,
    case_name: str,
    case_arg: str | None = None,
) -> None:
    ctx.init_group(use_pg_options=case_name != "world_init_without_pg_options")
    payload = _collective_payload(ctx, case_name, case_arg)
    ctx.record_result(payload)


def _async_ops_on_independent_streams_worker(
    ctx: MooncakePGWorkerContext,
    allow_rank_one_to_start,
) -> None:
    device = ctx.init_group()
    device_module = torch.get_device_module(device)
    stream_a = device_module.Stream(device=device)
    stream_b = device_module.Stream(device=device)

    rank_zero_submitted_both = True
    if ctx.rank == 1:
        rank_zero_submitted_both = allow_rank_one_to_start.wait(timeout=5.0)

    with device_module.stream(stream_a):
        tensor_a = torch.tensor([ctx.rank + 1], dtype=torch.int32, device=device)
        work_a = dist.all_reduce(tensor_a, op=dist.ReduceOp.SUM, async_op=True)
    with device_module.stream(stream_b):
        tensor_b = torch.tensor([(ctx.rank + 1) * 10], dtype=torch.int32, device=device)
        work_b = dist.all_reduce(tensor_b, op=dist.ReduceOp.SUM, async_op=True)

    if ctx.rank == 0:
        # Rank 1 does not submit either operation until both calls on rank 0
        # return.
        allow_rank_one_to_start.set()

    work_a.wait()
    work_b.wait()
    stream_a.synchronize()
    stream_b.synchronize()
    ctx.record_result(
        {
            "rank_zero_submitted_both": rank_zero_submitted_both,
            "values": [int(tensor_a.cpu().item()), int(tensor_b.cpu().item())],
        }
    )


_REDUCE_OPS = {
    "sum": (dist.ReduceOp.SUM, torch.sum),
    "product": (dist.ReduceOp.PRODUCT, torch.prod),
    "min": (dist.ReduceOp.MIN, torch.amin),
    "max": (dist.ReduceOp.MAX, torch.amax),
}


_ALLREDUCE_INPUT_PERIOD = 5


def _allreduce_input(
    rank: int, round_index: int, count: int, dtype, device="cpu"
) -> torch.Tensor:
    values = torch.arange(count, device=device) % _ALLREDUCE_INPUT_PERIOD
    values = values + round_index + rank
    if dtype == torch.bool:
        return values % 2 == 0
    return values.to(dtype)


def _allreduce_dtypes_worker(ctx: MooncakePGWorkerContext) -> None:
    """All-reduces every dtype of the GPU reduce kernel with each operation.

    The inputs change every round, so a round that reads a buffer half's data
    from an earlier round fails. The last tensor is larger than a buffer half,
    so one collective runs in several chunks over both halves. A dtype that
    the GPU of some rank cannot reduce, float64 without fp64 (such as the Arc
    A-series) or float16 without fp16, is skipped on every rank;
    pg_xpu_runtime_test covers such a GPU.
    """
    device = ctx.init_group()
    props = torch.xpu.get_device_properties(device)
    supported = torch.tensor(
        [props.has_fp64, props.has_fp16], dtype=torch.int32, device=device
    )
    dist.all_reduce(supported, op=dist.ReduceOp.MIN)
    has_fp64, has_fp16 = supported.tolist()
    dtypes = [
        torch.uint8,
        torch.int8,
        torch.int16,
        torch.int32,
        torch.int64,
        torch.float32,
        torch.float64,
        torch.bool,
        torch.float16,
        torch.bfloat16,
    ]
    skipped = []
    if not has_fp64:
        skipped.append(torch.float64)
    if not has_fp16:
        skipped.append(torch.float16)
    dtypes = [dtype for dtype in dtypes if dtype not in skipped]
    cases = 0
    for round_index in range(3):
        for dtype in dtypes:
            for count in (1, 1000, 65539):
                for op, reduce in _REDUCE_OPS.values():
                    tensor = _allreduce_input(
                        ctx.rank, round_index, count, dtype, ctx.device
                    )
                    dist.all_reduce(tensor, op=op)
                    # The inputs repeat, so reduce one period on the CPU and
                    # compare on the device: CPU operations on whole tensors
                    # are slow when both ranks start a thread per core.
                    period = min(count, _ALLREDUCE_INPUT_PERIOD)
                    inputs = torch.stack(
                        [
                            _allreduce_input(peer, round_index, period, dtype)
                            for peer in range(ctx.world_size)
                        ]
                    ).to(torch.float64)
                    expected = reduce(inputs, dim=0).to(dtype).to(ctx.device)
                    expected = expected[torch.arange(count, device=ctx.device) % period]
                    assert torch.equal(tensor, expected), (
                        round_index,
                        dtype,
                        count,
                        op,
                        ctx.rank,
                    )
                    cases += 1

        large = torch.full(((1 << 22) + 3,), ctx.rank + round_index, device=ctx.device)
        dist.all_reduce(large)
        expected = sum(peer + round_index for peer in range(ctx.world_size))
        assert bool(torch.all(large == expected)), (round_index, ctx.rank)
    ctx.record_result({"cases": cases, "skipped": len(skipped)})


def _work_wait_on_another_stream_worker(
    ctx: MooncakePGWorkerContext,
    allow_rank_one_to_start,
) -> None:
    device = ctx.init_group()
    device_module = torch.get_device_module(device)
    side_stream = device_module.Stream(device=device)

    rank_zero_returned_from_wait = True
    if ctx.rank == 1:
        rank_zero_returned_from_wait = allow_rank_one_to_start.wait(timeout=5.0)

    with device_module.stream(side_stream):
        tensor = torch.tensor([ctx.rank + 1], dtype=torch.int32, device=device)
        work = dist.all_reduce(tensor, op=dist.ReduceOp.SUM, async_op=True)
    # Orders the current stream after the operation without blocking the CPU,
    # so rank 0 returns before rank 1 has submitted its part.
    work.wait()
    if ctx.rank == 0:
        allow_rank_one_to_start.set()

    device_module.synchronize(device)
    ctx.record_result(
        {
            "rank_zero_returned_from_wait": rank_zero_returned_from_wait,
            "value": int(tensor.cpu().item()),
        }
    )


def _groups_in_opposite_orders_worker(ctx: MooncakePGWorkerContext) -> None:
    """Keeps a collective of group A in flight while group B runs many chunks.

    Rank 0 issues an async all-reduce on A and then a multi-chunk all-reduce on
    B. Rank 1 issues B first, so A cannot complete on rank 0 until B has.
    """
    device = ctx.init_group()
    device_module = torch.get_device_module(device)
    group_a = dist.new_group(ranks=[0, 1], backend=ctx.backend_name)
    group_b = dist.new_group(ranks=[0, 1], backend=ctx.backend_name)
    side_stream = device_module.Stream(device=device)
    small = torch.tensor([ctx.rank + 1], dtype=torch.int32, device=device)
    # 20 MiB: more than one chunk of the 16 MiB collective buffer.
    large = torch.full((5 << 20,), ctx.rank + 1, dtype=torch.int32, device=device)
    if ctx.rank == 0:
        with device_module.stream(side_stream):
            work = dist.all_reduce(small, group=group_a, async_op=True)
        dist.all_reduce(large, group=group_b)
        work.wait()
    else:
        dist.all_reduce(large, group=group_b)
        dist.all_reduce(small, group=group_a)
    device_module.synchronize(device)
    ctx.record_result(
        {
            "small": int(small.cpu().item()),
            "large_ok": bool(torch.all(large == 3).cpu().item()),
        }
    )


def _xpu_graph_capture_rejected_worker(ctx: MooncakePGWorkerContext) -> None:
    device = ctx.init_group()
    tensor = torch.ones(16, device=device)
    dist.all_reduce(tensor)
    torch.xpu.synchronize(device)
    error = ""
    graph = torch.xpu.XPUGraph()
    try:
        with torch.xpu.graph(graph):
            dist.all_reduce(tensor)
    except RuntimeError as exc:
        error = str(exc)
    # The rejected call launched nothing, so the group still works.
    tensor.fill_(ctx.rank + 1)
    dist.all_reduce(tensor)
    ctx.record_result({"error": error, "value": int(tensor[0].cpu().item())})


def _slow_finisher_of_a_half_worker(
    ctx: MooncakePGWorkerContext, fault_library: str, rank_one_passed: mp.Event
) -> None:
    """Rank 1 finishes a collective after rank 0 flags the half's next run."""
    device = ctx.init_group()
    fault = TransferFault(fault_library, local_rank=ctx.rank)
    # Larger than a flag, so that only flag writes are delayed.
    tensor = torch.full((64,), ctx.rank + 1, dtype=torch.int32, device=device)

    if ctx.rank == 1:
        fault.delay_flag_completion(0.5)
    dist.all_reduce(tensor)
    ctx.synchronize()
    fault.delay_flag_completion(0)

    # A capture takes the other half without running, so the barrier runs on
    # the all_reduce's half.
    graph = torch.cuda.CUDAGraph()
    with torch.cuda.graph(graph):
        dist.all_reduce(tensor)
    ctx.synchronize()
    dist.barrier()
    ctx.synchronize()
    # Rank 0 stays until rank 1 passes: rank 0 leaving the group would also end
    # rank 1's wait for a lost flag.
    if ctx.rank == 1:
        rank_one_passed.set()
    elif not rank_one_passed.wait(timeout=30.0):
        raise TimeoutError("rank 1 did not pass the barrier")
    ctx.record_result({"value": int(tensor[0].cpu().item())})


def _cpu_work_post_release_worker(ctx: MooncakePGWorkerContext) -> None:
    dev, exp = ctx.init_group(), sum(range(1, ctx.world_size + 1))
    view = torch.full((2, 2), ctx.rank + 1, dtype=torch.int32, device=dev)[:, 0]
    w1 = dist.all_reduce(view, async_op=True)
    assert w1.wait() and w1.is_completed() and w1.wait() and pg.get_local_success(w1)
    assert pg.get_failed_ranks_hint(w1).cpu().tolist() == [0] * ctx.world_size
    assert view.tolist() == [exp, exp]

    t = torch.tensor([ctx.rank + 1], dtype=torch.int32, device=dev)
    w2 = dist.all_reduce(t, async_op=True)
    wait_until(w2.is_completed, timeout_s=10.0, poll_interval_s=0.001)
    assert w2.is_completed() and w2.wait() and pg.get_local_success(w2)
    assert int(t.item()) == exp

    view3 = torch.full((2, 2), ctx.rank + 1, dtype=torch.int32, device=dev)[:, 0]
    w3 = dist.all_reduce(view3, async_op=True)
    barrier, results, errs = threading.Barrier(4), [], []

    def _poll() -> None:
        try:
            barrier.wait(timeout=10.0)
            results.append((w3.wait(), w3.is_completed()))
        except BaseException as exc:
            errs.append(exc)

    threads = [threading.Thread(target=_poll) for _ in range(4)]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=10.0)
    assert not errs and results == [(True, True)] * 4 and view3.tolist() == [exp, exp]
    ctx.record_result({"value": exp})


def _work_release_and_cross_stream_reuse_worker(ctx: MooncakePGWorkerContext):
    dev = ctx.init_group()
    device_module = torch.get_device_module(dev)
    dist.all_reduce(torch.ones((64,), dtype=torch.float32, device=dev))
    device_module.synchronize(dev)
    exp = float(ctx.world_size * (ctx.world_size + 1) // 2)

    base = device_module.memory_allocated(dev)
    t = torch.full((4 << 20,), float(ctx.rank + 1), device=dev)
    nbytes = t.numel() * t.element_size()
    work = dist.all_reduce(t, async_op=True)
    work.wait()
    device_module.synchronize(dev)
    assert float(t[0].item()) == exp
    del t
    device_module.synchronize(dev)
    device_module.empty_cache()
    live = device_module.memory_allocated(dev) - base
    assert live < nbytes // 2 and work.is_completed()

    s_comm, s_comp, numel = (
        device_module.Stream(dev),
        device_module.Stream(dev),
        2 << 20,
    )
    for _ in range(5):
        with device_module.stream(s_comm):
            buf = torch.full((numel,), float(ctx.rank + 1), device=dev)
            w = dist.all_reduce(buf, async_op=True)
        with device_module.stream(s_comp):
            w.wait()
            out = buf + 1.0
        del buf
        with device_module.stream(s_comm):
            del_buf = torch.full((numel,), -999.0, device=dev)
            del del_buf
        s_comp.synchronize()
        s_comm.synchronize()
        assert torch.equal(out, torch.full_like(out, exp + 1.0))

    c_buf = torch.full((1 << 16,), float(ctx.rank + 1), device=dev)
    w_conc = dist.all_reduce(c_buf, async_op=True)
    barrier, c_res, c_errs = threading.Barrier(4), [], []

    def _wait() -> None:
        try:
            device_module.set_device(dev)
            barrier.wait(timeout=10.0)
            c_res.append(w_conc.wait())
        except BaseException as exc:
            c_errs.append(exc)

    threads = [threading.Thread(target=_wait) for _ in range(4)]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=10.0)
    device_module.synchronize(dev)
    assert not c_errs and c_res == [True] * 4 and float(c_buf[0].item()) == exp
    ctx.record_result({"live_after_del": live})


class _CollectiveTestMixin:
    def test_world_init_without_pg_options(self) -> None:
        rows = self.spawn_backend_and_collect(
            _collective_worker, "world_init_without_pg_options"
        )
        self.assert_all_ok(rows)

        expected = sum(range(1, self.world_size + 1))
        for row in rows:
            self.assertEqual(row["value"], expected)

    def test_allreduce_sum(self) -> None:
        rows = self.spawn_backend_and_collect(_collective_worker, "allreduce", "sum")
        self.assert_all_ok(rows)
        expected = sum(range(1, self.world_size + 1))
        for row in rows:
            self.assertEqual(row["value"], expected)

    def test_allreduce_min(self) -> None:
        rows = self.spawn_backend_and_collect(_collective_worker, "allreduce", "min")
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["value"], 10)

    def test_allreduce_max(self) -> None:
        rows = self.spawn_backend_and_collect(_collective_worker, "allreduce", "max")
        self.assert_all_ok(rows)
        expected = 10 + self.world_size - 1
        for row in rows:
            self.assertEqual(row["value"], expected)

    def test_allreduce_product(self) -> None:
        rows = self.spawn_backend_and_collect(
            _collective_worker, "allreduce", "product"
        )
        self.assert_all_ok(rows)
        expected = 2**self.world_size
        for row in rows:
            self.assertEqual(row["value"], expected)

    def test_broadcast(self) -> None:
        rows = self.spawn_backend_and_collect(_collective_worker, "broadcast")
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["value"], 111)

    def test_noncontiguous_collectives(self) -> None:
        rows = self.spawn_backend_and_collect(
            _collective_worker, "noncontiguous_collectives"
        )
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["value"], "ok")

    def test_contiguous_peer_slice_views(self) -> None:
        rows = self.spawn_backend_and_collect(
            _collective_worker, "contiguous_peer_slice_views"
        )
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["value"], "ok")

    def test_all_gather_into_tensor(self) -> None:
        rows = self.spawn_backend_and_collect(
            _collective_worker, "all_gather_into_tensor"
        )
        self.assert_all_ok(rows)
        expected = list(range(self.world_size))
        for row in rows:
            self.assertEqual(row["value"], expected)

    def test_all_gather_list(self) -> None:
        rows = self.spawn_backend_and_collect(_collective_worker, "all_gather_list")
        self.assert_all_ok(rows)
        expected = list(range(self.world_size))
        for row in rows:
            self.assertEqual(row["value"], expected)

    def test_reduce_scatter_sum(self) -> None:
        rows = self.spawn_backend_and_collect(_collective_worker, "reduce_scatter_sum")
        self.assert_all_ok(rows)
        for row in rows:
            rank = row["rank"]
            expected = self.world_size * (
                self.world_size * (self.world_size - 1) // 2 + rank
            )
            self.assertEqual(row["value"], [expected])

    def test_barrier(self) -> None:
        rows = self.spawn_backend_and_collect(_collective_worker, "barrier")
        self.assert_all_ok(rows)

    def test_gather(self) -> None:
        rows = self.spawn_backend_and_collect(_collective_worker, "gather")
        self.assert_all_ok(rows)
        self.assertEqual(rows[0]["value"], list(range(self.world_size)))

    def test_scatter(self) -> None:
        rows = self.spawn_backend_and_collect(_collective_worker, "scatter")
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["value"], row["rank"])

    def test_reduce(self) -> None:
        rows = self.spawn_backend_and_collect(_collective_worker, "reduce")
        self.assert_all_ok(rows)
        self.assertEqual(rows[0]["value"], self.world_size)

    def test_async_allreduce_work_functional(self) -> None:
        rows = self.spawn_backend_and_collect(_collective_worker, "async_allreduce")
        self.assert_all_ok(rows)
        expected = sum(range(1, self.world_size + 1))
        for row in rows:
            self.assertEqual(row["value"], expected)

    def test_peer_slice_odd_widths(self) -> None:
        rows = self.spawn_backend_and_collect(
            _collective_worker, "peer_slice_odd_widths"
        )
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["value"], "ok")


class _GpuStreamTestMixin:
    """Tests of side streams, shared by the GPU backends whose streams they use."""

    def test_async_ops_on_independent_streams(self) -> None:
        spawn_ctx = mp.get_context("spawn")
        allow_rank_one_to_start = spawn_ctx.Event()
        rows = self.spawn_backend_and_collect(
            _async_ops_on_independent_streams_worker,
            allow_rank_one_to_start,
        )
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["values"], [3, 30])

        rank_one = next(row for row in rows if row["rank"] == 1)
        self.assertTrue(
            rank_one["rank_zero_submitted_both"],
            "rank 0 blocked before submitting both async operations",
        )

    def test_work_release_and_cross_stream_reuse(self) -> None:
        self.assert_all_ok(
            self.spawn_backend_and_collect(_work_release_and_cross_stream_reuse_worker)
        )


class TestMooncakePGCollectivesCPU(_CollectiveTestMixin, MooncakePGCPUBackendTestCase):
    world_size = 4

    def test_cpu_work_post_release_queries(self) -> None:
        rows = self.spawn_backend_and_collect(_cpu_work_post_release_worker)
        self.assert_all_ok(rows)


def _all_pairs_support_native_atomics(device_count: int) -> bool:
    if not torch.version.cuda:
        return False
    cudart = ctypes.CDLL(f"libcudart.so.{torch.version.cuda.split('.')[0]}")
    native_atomic_supported = 3  # cudaDevP2PAttrNativeAtomicSupported
    native_atomics = ctypes.c_int()
    for src in range(device_count):
        for dst in range(device_count):
            if src == dst:
                continue
            if not torch.cuda.can_device_access_peer(src, dst):
                return False
            if (
                cudart.cudaDeviceGetP2PAttribute(
                    ctypes.byref(native_atomics), native_atomic_supported, src, dst
                )
                != 0
                or native_atomics.value == 0
            ):
                return False
    return True


def _fp16_bf16_precision_allreduce_worker(ctx: MooncakePGWorkerContext) -> None:
    device = ctx.init_group()
    cases = [
        (
            torch.float16,
            dist.ReduceOp.SUM,
            [40000.0, 40000.0, -40000.0, -40000.0],
            0.0,
        ),
        (
            torch.float16,
            dist.ReduceOp.PRODUCT,
            [512.0, 512.0, 1.0 / 256.0, 1.0],
            1024.0,
        ),
        (torch.bfloat16, dist.ReduceOp.SUM, [256.0, 0.75, 0.75, 0.5], 258.0),
    ]
    for dtype, op, values, expected in cases:
        for count in (1, 32):
            tensor = torch.full((count,), values[ctx.rank], dtype=dtype, device=device)
            dist.all_reduce(tensor, op=op)
            torch.cuda.synchronize(device)
            actual = tensor.float().cpu().tolist()
            if not all(v == expected for v in actual):
                raise AssertionError(
                    f"dtype={dtype} op={op} count={count}: expected {expected}, got {actual[:4]}"
                )
    ctx.record_result({"checked": len(cases) * 2})


class TestMooncakePGCollectivesCUDA(
    _CollectiveTestMixin, _GpuStreamTestMixin, MooncakePGCUDABackendTestCase
):
    world_size = 2

    def test_slow_finisher_keeps_flag_of_the_next_run_of_a_half(self) -> None:
        rank_one_passed = mp.get_context("spawn").Event()
        with preload_transfer_fault() as fault_library:
            rows = self.spawn_backend_and_collect(
                _slow_finisher_of_a_half_worker,
                str(fault_library),
                rank_one_passed,
                timeout_s=90.0,
            )
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["value"], 3)

    def test_allreduce_unaligned_tails_and_slot_reuse(self) -> None:
        rows = self.spawn_backend_and_collect(_allreduce_boundaries_worker)
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["cases"], 120)

    def test_allreduce_graph_replay_with_changing_sizes(self) -> None:
        rows = self.spawn_backend_and_collect(_allreduce_graph_replay_worker)
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["replays"], 12)

    def test_new_backend_half_precision_allreduce_avoids_overflow(self) -> None:
        if not cuda_runtime_available(4):
            self.skipTest("requires 4 CUDA devices")
        if not _all_pairs_support_native_atomics(4):
            self.skipTest("requires native atomic P2P across all 4 CUDA devices")
        for algorithm in ("oneshot", "twoshot"):
            with self.subTest(algorithm=algorithm):
                with temporary_env(
                    {
                        "MOONCAKE_PG_PREFERRED_GPU_COLLECTIVE_BACKEND": "new",
                        "MOONCAKE_PG_COLLECTIVE_ALGORITHM": algorithm,
                    }
                ):
                    rows = self.spawn_backend_and_collect(
                        _fp16_bf16_precision_allreduce_worker,
                        world_size=4,
                        nprocs=4,
                    )
                    self.assert_all_ok(rows)
                    self.assertEqual([row["checked"] for row in rows], [6, 6, 6, 6])


class TestMooncakePGCollectivesMUSA(
    _CollectiveTestMixin, MooncakePGMUSABackendTestCase
):
    world_size = 2


class TestMooncakePGCollectivesXPU(
    _CollectiveTestMixin, _GpuStreamTestMixin, MooncakePGXPUBackendTestCase
):
    world_size = 2

    def test_allreduce_dtypes_ops_and_rounds(self) -> None:
        rows = self.spawn_backend_and_collect(_allreduce_dtypes_worker, timeout_s=60.0)
        self.assert_all_ok(rows)
        for row in rows:
            # 3 rounds x 3 sizes x 4 operations for each of the 10 dtypes the
            # GPUs of both ranks can reduce.
            self.assertEqual(row["cases"], 36 * (10 - row["skipped"]))

    def test_work_wait_does_not_block_the_cpu(self) -> None:
        spawn_ctx = mp.get_context("spawn")
        allow_rank_one_to_start = spawn_ctx.Event()
        rows = self.spawn_backend_and_collect(
            _work_wait_on_another_stream_worker,
            allow_rank_one_to_start,
        )
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["value"], 3)

        rank_one = next(row for row in rows if row["rank"] == 1)
        self.assertTrue(
            rank_one["rank_zero_returned_from_wait"],
            "Work.wait() on rank 0 blocked until the operation completed",
        )

    def test_groups_in_opposite_orders_with_a_multi_chunk_collective(self) -> None:
        rows = self.spawn_backend_and_collect(
            _groups_in_opposite_orders_worker, timeout_s=60.0
        )
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["small"], 3)
            self.assertTrue(row["large_ok"])

    def test_graph_capture_is_rejected(self) -> None:
        rows = self.spawn_backend_and_collect(_xpu_graph_capture_rejected_worker)
        self.assert_all_ok(rows)
        for row in rows:
            self.assertIn("does not support XPU graph capture", row["error"])
            self.assertEqual(row["value"], 3)


if __name__ == "__main__":
    unittest.main()
