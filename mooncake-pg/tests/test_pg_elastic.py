import os
import unittest

import torch
import torch.distributed as dist
import torch.multiprocessing as mp

from mooncake import pg
from pg_test_utils import (
    MooncakePGCPUBackendTestCase,
    MooncakePGCUDABackendTestCase,
    MooncakePGWorkerContext,
    configure_mooncake_device_filter,
    get_mooncake_backend,
    require_test_device,
    wait_until,
)
from transfer_fault_injection import (
    TransferFault,
    preload_transfer_fault,
)


BROKEN_RANK = 1


def _extension_worker(
    ctx: MooncakePGWorkerContext,
    extend_event: mp.Event,
) -> None:
    """Worker for testing extension mode - new ranks join existing group."""
    initial_world_size = ctx.world_size - 1
    extension_rank = ctx.world_size - 1

    join_ranks = [extension_rank]

    if ctx.proc_rank < initial_world_size:
        # Original ranks
        device = ctx.init_group(
            world_size=initial_world_size,
            max_group_size=ctx.world_size,
        )
        backend = ctx.get_backend()

        # max_group_size only reserves capacity; the visible world size starts
        # at the number of active ranks.
        actual_ws = dist.get_world_size()
        assert actual_ws == initial_world_size, (
            f"rank {ctx.proc_rank}: initial world_size={actual_ws}, "
            f"expected initial_world_size={initial_world_size}"
        )

        # First collective
        tensor = torch.tensor([ctx.proc_rank + 1], dtype=torch.int32, device=device)
        dist.all_reduce(tensor, op=dist.ReduceOp.SUM)
        baseline = int(tensor.cpu().item())

        # Signal ready and extend
        if ctx.proc_rank == 0:
            extend_event.set()

        # Two-phase extension protocol:
        #   1) joiner publishes metadata + establishes transport readiness
        #   2) healthy ranks recover/activate it via recover_ranks()
        wait_until(
            lambda: all(pg.get_peer_state(backend, join_ranks)),
            timeout_s=10.0,
            poll_interval_s=0.01,
            description=f"rank {ctx.proc_rank} waiting for joiner ready",
        )
        resp = pg.recover_ranks(backend, join_ranks)
        assert (
            resp.status == pg.ProposalStatus.Applied
        ), f"rank {ctx.proc_rank}: recover_ranks should apply, got {resp.status}"

        # The Coordinator has committed the joiner as active, so the visible
        # rank-space extent now covers the full group.
        actual_ws_after = dist.get_world_size()
        assert actual_ws_after == ctx.world_size, (
            f"rank {ctx.proc_rank}: world_size after recover={actual_ws_after}, "
            f"expected max_group_size={ctx.world_size}"
        )

        # Final collective
        final_tensor = torch.tensor(
            [ctx.proc_rank + 1], dtype=torch.int32, device=device
        )
        dist.all_reduce(final_tensor, op=dist.ReduceOp.SUM)

        ctx.record_result(
            {
                "role": "original",
                "rank": ctx.proc_rank,
                "baseline": baseline,
            }
        )
    else:
        # Extension rank
        if not extend_event.wait(timeout=30.0):
            raise TimeoutError("timed out waiting for extend_event")

        device = ctx.init_group(
            rank=extension_rank,
            world_size=ctx.world_size,
            max_group_size=ctx.world_size,
            is_extension=True,
        )

        backend = ctx.get_backend()

        # PyTorch validates the declared full size before join_group() can run.
        # Local-only behavior is provided by the active-rank mask, not by
        # reporting a smaller world size from the isolated joiner.
        actual_ws = dist.get_world_size()
        assert actual_ws == ctx.world_size, (
            f"extension rank: initial world_size={actual_ws}, "
            f"expected {ctx.world_size}"
        )

        # Before join_group, the joining backend executes collectives with an
        # effective {self} mask and does not involve the existing ranks.
        local_tensor = torch.tensor(
            [extension_rank + 1], dtype=torch.int32, device=device
        )
        dist.all_reduce(local_tensor, op=dist.ReduceOp.SUM)
        local_value = int(local_tensor.cpu().item())
        if local_value != extension_rank + 1:
            raise AssertionError(
                f"extension rank expected local-only sum "
                f"{extension_rank + 1}, got {local_value}"
            )

        pg.join_group(backend)

        actual_ws_after = dist.get_world_size()
        assert actual_ws_after == ctx.world_size, (
            f"extension rank: world_size after join_group={actual_ws_after}, "
            f"expected {ctx.world_size}"
        )

        # Final collective
        final_tensor = torch.tensor(
            [extension_rank + 1], dtype=torch.int32, device=device
        )
        dist.all_reduce(final_tensor, op=dist.ReduceOp.SUM)

        ctx.record_result(
            {
                "role": "extension",
                "rank": extension_rank,
            }
        )


def _extension_p2p_worker(
    ctx: MooncakePGWorkerContext,
    extend_event: mp.Event,
    direction: str,
) -> None:
    """Worker for testing P2P after max_group_size/recover_ranks scale-up."""
    initial_world_size = ctx.world_size - 1
    extension_rank = ctx.world_size - 1
    primary_peer = initial_world_size - 1
    join_ranks = [extension_rank]

    if initial_world_size < 1:
        raise AssertionError("elastic P2P test expects at least one primary rank")

    if ctx.proc_rank < initial_world_size:
        device = ctx.init_group(
            world_size=initial_world_size,
            max_group_size=ctx.world_size,
        )
        backend = ctx.get_backend()

        if ctx.proc_rank == 0:
            extend_event.set()

        wait_until(
            lambda: all(pg.get_peer_state(backend, join_ranks)),
            timeout_s=30.0,
            poll_interval_s=0.05,
            description=f"rank {ctx.proc_rank} waiting for joiner ready",
        )
        resp = pg.recover_ranks(backend, join_ranks)
        assert (
            resp.status == pg.ProposalStatus.Applied
        ), f"rank {ctx.proc_rank}: recover_ranks should apply, got {resp.status}"
    else:
        if not extend_event.wait(timeout=30.0):
            raise TimeoutError("timed out waiting for extend_event")

        device = ctx.init_group(
            rank=extension_rank,
            world_size=ctx.world_size,
            max_group_size=ctx.world_size,
            is_extension=True,
        )
        backend = ctx.get_backend()
        pg.join_group(backend)

    # Prove elastic collectives are functional before isolating P2P.
    collective = torch.tensor([ctx.proc_rank + 1], dtype=torch.int32, device=device)
    dist.all_reduce(collective, op=dist.ReduceOp.SUM)
    expected_sum = ctx.world_size * (ctx.world_size + 1) // 2
    if int(collective.cpu().item()) != expected_sum:
        raise AssertionError(
            f"rank {ctx.proc_rank}: post-recovery all_reduce expected "
            f"{expected_sum}, got {int(collective.cpu().item())}"
        )

    dist.barrier()

    if direction == "joiner_to_primary":
        src_rank = extension_rank
        dst_rank = primary_peer
    elif direction == "primary_to_joiner":
        src_rank = primary_peer
        dst_rank = extension_rank
    else:
        raise AssertionError(f"unknown P2P direction: {direction}")

    numel = 1024
    if ctx.proc_rank == src_rank:
        send_tensor = torch.full((numel,), src_rank, dtype=torch.int32, device=device)
        works = dist.batch_isend_irecv(
            [dist.P2POp(op=dist.isend, tensor=send_tensor, peer=dst_rank)]
        )
        for work in works:
            work.wait()
        ctx.synchronize()
        value = "sent"
    elif ctx.proc_rank == dst_rank:
        recv_tensor = torch.empty((numel,), dtype=torch.int32, device=device)
        works = dist.batch_isend_irecv(
            [dist.P2POp(op=dist.irecv, tensor=recv_tensor, peer=src_rank)]
        )
        for work in works:
            work.wait()
        ctx.synchronize()
        expected = torch.full_like(recv_tensor, src_rank)
        if not torch.equal(recv_tensor.cpu(), expected.cpu()):
            raise AssertionError(
                f"rank {ctx.proc_rank}: received unexpected P2P payload "
                f"from rank {src_rank}"
            )
        value = "received"
    else:
        value = "idle"

    dist.barrier()
    ctx.record_result(
        {
            "direction": direction,
            "role": (
                "src"
                if ctx.proc_rank == src_rank
                else "dst"
                if ctx.proc_rank == dst_rank
                else "idle"
            ),
            "value": value,
        }
    )


def _extension_worker_with_subgroups(
    ctx: MooncakePGWorkerContext,
    extend_event: mp.Event,
) -> None:
    """Multi-subgroup elastic extension test using split-ranks pattern.

    Layout (world_size=4, primary=[0,1], joiners=[2,3]):
      group_a: primary ranks=[0],   extended ranks=[0,2],     max_group_size=2
      group_b: primary ranks=[1],   extended ranks=[1,3],     max_group_size=2
      group_c: primary ranks=[0,1], extended ranks=[0,1,2,3], max_group_size=4
    """
    configure_mooncake_device_filter(ctx.device_filters)
    device = require_test_device(ctx.proc_rank, ctx.device_type)

    assert ctx.world_size == 4, "this test assumes world_size=4"
    initial_world_size = 2
    join_ranks = [2, 3]
    is_joiner = ctx.proc_rank >= initial_world_size

    if not is_joiner:
        # Primary ranks: init WORLD with world_size=2, max_group_size=4
        dist_kwargs = {
            "backend": ctx.backend_name,
            "rank": ctx.proc_rank,
            "world_size": initial_world_size,
            "pg_options": pg.MooncakeBackendOptions(ctx.world_size),
        }
        if ctx.device_type == "cuda":
            dist_kwargs["device_id"] = device
        dist.init_process_group(**dist_kwargs)
        world_backend = get_mooncake_backend(device_type=ctx.device_type)

        # Subgroups with split-ranks pattern
        group_a = dist.new_group(
            ranks=[0],
            backend=ctx.backend_name,
            pg_options=pg.MooncakeBackendOptions(2),
        )
        group_b = dist.new_group(
            ranks=[1],
            backend=ctx.backend_name,
            pg_options=pg.MooncakeBackendOptions(2),
        )
        group_c = dist.new_group(
            ranks=[0, 1],
            backend=ctx.backend_name,
            pg_options=pg.MooncakeBackendOptions(4),
        )
        a_backend = (
            get_mooncake_backend(group_a, device_type=ctx.device_type)
            if ctx.proc_rank == 0
            else None
        )
        b_backend = (
            get_mooncake_backend(group_b, device_type=ctx.device_type)
            if ctx.proc_rank == 1
            else None
        )
        c_backend = get_mooncake_backend(group_c, device_type=ctx.device_type)

        # Pre-activation: WORLD primary ranks sum to 1+2=3
        t = torch.tensor([ctx.proc_rank + 1], dtype=torch.int32, device=device)
        dist.all_reduce(t, op=dist.ReduceOp.SUM)
        if int(t.cpu().item()) != 3:
            raise AssertionError(f"WORLD pre: expected 3, got {int(t.cpu().item())}")

        # group_c primaries (ranks [0,1]): sum to 1+2=3
        tc = torch.tensor([ctx.proc_rank + 1], dtype=torch.int32, device=device)
        dist.all_reduce(tc, op=dist.ReduceOp.SUM, group=group_c)
        if int(tc.cpu().item()) != 3:
            raise AssertionError(f"group_c pre: expected 3, got {int(tc.cpu().item())}")

        if ctx.proc_rank == 0:
            extend_event.set()

        # WORLD: wait for joiners then activate
        wait_until(
            lambda: all(pg.get_peer_state(world_backend, join_ranks)),
            timeout_s=30.0,
            poll_interval_s=0.05,
            description=f"rank {ctx.proc_rank} waiting for joiners",
        )
        resp = pg.recover_ranks(world_backend, join_ranks)
        assert (
            resp.status == pg.ProposalStatus.Applied
        ), f"rank {ctx.proc_rank}: recover_ranks(world) should apply, got {resp.status}"

        # group_a: rank 0 waits for joiner (local rank 1 = global rank 2)
        if ctx.proc_rank == 0:
            wait_until(
                lambda: pg.get_peer_state(a_backend, [1])[0],
                timeout_s=30.0,
                poll_interval_s=0.05,
                description="rank 0 waiting for group_a joiner",
            )
            resp = pg.recover_ranks(a_backend, [1])
            assert (
                resp.status == pg.ProposalStatus.Applied
            ), f"rank 0: recover_ranks(group_a) should apply, got {resp.status}"

        # group_b: rank 1 waits for joiner (local rank 1 = global rank 3)
        if ctx.proc_rank == 1:
            wait_until(
                lambda: pg.get_peer_state(b_backend, [1])[0],
                timeout_s=30.0,
                poll_interval_s=0.05,
                description="rank 1 waiting for group_b joiner",
            )
            resp = pg.recover_ranks(b_backend, [1])
            assert (
                resp.status == pg.ProposalStatus.Applied
            ), f"rank 1: recover_ranks(group_b) should apply, got {resp.status}"

        # group_c: both primaries wait for both joiners (local ranks 2,3)
        wait_until(
            lambda: all(pg.get_peer_state(c_backend, [2, 3])),
            timeout_s=30.0,
            poll_interval_s=0.05,
            description=f"rank {ctx.proc_rank} waiting for group_c joiners",
        )
        resp = pg.recover_ranks(c_backend, [2, 3])
        assert (
            resp.status == pg.ProposalStatus.Applied
        ), f"rank {ctx.proc_rank}: recover_ranks(group_c) should apply, got {resp.status}"

        # Post-activation: WORLD all 4 ranks → 1+2+3+4=10
        t = torch.tensor([ctx.proc_rank + 1], dtype=torch.int32, device=device)
        dist.all_reduce(t, op=dist.ReduceOp.SUM)
        if int(t.cpu().item()) != 10:
            raise AssertionError(f"WORLD post: expected 10, got {int(t.cpu().item())}")

        # group_a: ranks [0,2], values [1,3], sum=4
        if ctx.proc_rank == 0:
            ta = torch.tensor([ctx.proc_rank + 1], dtype=torch.int32, device=device)
            dist.all_reduce(ta, op=dist.ReduceOp.SUM, group=group_a)
            if int(ta.cpu().item()) != 4:
                raise AssertionError(
                    f"group_a post: expected 4, got {int(ta.cpu().item())}"
                )

        # group_b: ranks [1,3], values [2,4], sum=6
        if ctx.proc_rank == 1:
            tb = torch.tensor([ctx.proc_rank + 1], dtype=torch.int32, device=device)
            dist.all_reduce(tb, op=dist.ReduceOp.SUM, group=group_b)
            if int(tb.cpu().item()) != 6:
                raise AssertionError(
                    f"group_b post: expected 6, got {int(tb.cpu().item())}"
                )

        # group_c: all 4 ranks, sum=10
        tc = torch.tensor([ctx.proc_rank + 1], dtype=torch.int32, device=device)
        dist.all_reduce(tc, op=dist.ReduceOp.SUM, group=group_c)
        if int(tc.cpu().item()) != 10:
            raise AssertionError(
                f"group_c post: expected 10, got {int(tc.cpu().item())}"
            )

        ctx.record_result({"role": "extension_subgroups", "rank": ctx.proc_rank})
    else:
        # Joiners: wait for extend_event, then init WORLD with world_size=4
        if not extend_event.wait(timeout=60.0):
            raise TimeoutError("timed out waiting for extend_event")

        dist_kwargs = {
            "backend": ctx.backend_name,
            "rank": ctx.proc_rank,
            "world_size": ctx.world_size,
            "pg_options": pg.MooncakeBackendOptions(ctx.world_size, True),
        }
        if ctx.device_type == "cuda":
            dist_kwargs["device_id"] = device
        dist.init_process_group(**dist_kwargs)
        world_backend = get_mooncake_backend(device_type=ctx.device_type)

        # Subgroups: full eventual membership; matching call order with primaries.
        group_a = dist.new_group(
            ranks=[0, 2],
            backend=ctx.backend_name,
            pg_options=pg.MooncakeBackendOptions(2, True),
        )
        group_b = dist.new_group(
            ranks=[1, 3],
            backend=ctx.backend_name,
            pg_options=pg.MooncakeBackendOptions(2, True),
        )
        group_c = dist.new_group(
            ranks=[0, 1, 2, 3],
            backend=ctx.backend_name,
            pg_options=pg.MooncakeBackendOptions(4, True),
        )
        a_backend = (
            get_mooncake_backend(group_a, device_type=ctx.device_type)
            if ctx.proc_rank == 2
            else None
        )
        b_backend = (
            get_mooncake_backend(group_b, device_type=ctx.device_type)
            if ctx.proc_rank == 3
            else None
        )
        c_backend = get_mooncake_backend(group_c, device_type=ctx.device_type)

        # Before any join_group call, WORLD collectives are local-only on each
        # joining rank and do not involve the primary ranks.
        t = torch.tensor([ctx.proc_rank + 1], dtype=torch.int32, device=device)
        dist.all_reduce(t, op=dist.ReduceOp.SUM)
        local_value = int(t.cpu().item())
        if local_value != ctx.proc_rank + 1:
            raise AssertionError(
                f"WORLD local-only: expected {ctx.proc_rank + 1}, " f"got {local_value}"
            )

        # Join groups in same order primaries created them
        pg.join_group(world_backend)
        if ctx.proc_rank == 2:
            pg.join_group(a_backend)
        if ctx.proc_rank == 3:
            pg.join_group(b_backend)
        pg.join_group(c_backend)

        # Post-activation: WORLD all 4 ranks → 1+2+3+4=10
        t = torch.tensor([ctx.proc_rank + 1], dtype=torch.int32, device=device)
        dist.all_reduce(t, op=dist.ReduceOp.SUM)
        if int(t.cpu().item()) != 10:
            raise AssertionError(f"WORLD post: expected 10, got {int(t.cpu().item())}")

        # group_a: ranks [0,2], sum=4
        if ctx.proc_rank == 2:
            ta = torch.tensor([ctx.proc_rank + 1], dtype=torch.int32, device=device)
            dist.all_reduce(ta, op=dist.ReduceOp.SUM, group=group_a)
            if int(ta.cpu().item()) != 4:
                raise AssertionError(
                    f"group_a post: expected 4, got {int(ta.cpu().item())}"
                )

        # group_b: ranks [1,3], sum=6
        if ctx.proc_rank == 3:
            tb = torch.tensor([ctx.proc_rank + 1], dtype=torch.int32, device=device)
            dist.all_reduce(tb, op=dist.ReduceOp.SUM, group=group_b)
            if int(tb.cpu().item()) != 6:
                raise AssertionError(
                    f"group_b post: expected 6, got {int(tb.cpu().item())}"
                )

        # group_c: all 4 ranks, sum=10
        tc = torch.tensor([ctx.proc_rank + 1], dtype=torch.int32, device=device)
        dist.all_reduce(tc, op=dist.ReduceOp.SUM, group=group_c)
        if int(tc.cpu().item()) != 10:
            raise AssertionError(
                f"group_c post: expected 10, got {int(tc.cpu().item())}"
            )

        ctx.record_result({"role": "extension_subgroups", "rank": ctx.proc_rank})


def _run_allgather_reduce_scatter(
    device: str,
    active_world_size: int,
    rank: int,
) -> None:
    """Run _allgather_base and _reduce_scatter_base and assert correctness.

    active_world_size: number of currently active ranks (buffer size).
    rank: this rank's logical rank (0-indexed).
    Each rank contributes value (rank + 1).
    """

    # --- _allgather_base ---
    # input: scalar (rank+1); output: flat buffer of active_world_size elements
    input_t = torch.tensor([rank + 1], dtype=torch.int32, device=device)
    output_t = torch.zeros(active_world_size, dtype=torch.int32, device=device)
    dist.all_gather_into_tensor(output_t, input_t)

    for j in range(active_world_size):
        expected = j + 1
        got = int(output_t[j].item())
        if got != expected:
            raise AssertionError(
                f"allgather slot {j}: expected {expected}, got {got} "
                f"(rank={rank}, active_world_size={active_world_size})"
            )

    # --- _reduce_scatter_base ---
    # input: flat buffer [1, 2, ..., active_world_size]; output: scalar chunk
    # With SUM and equal chunks of size 1, each rank receives its own slot's sum
    # across all ranks. Since all ranks send the same input buffer [1..N],
    # rank j receives sum of input[j] from all ranks = (j+1) * active_world_size.
    input_rs = torch.arange(1, active_world_size + 1, dtype=torch.int32, device=device)
    output_rs = torch.zeros(1, dtype=torch.int32, device=device)
    dist.reduce_scatter_tensor(output_rs, input_rs)
    expected_rs = (rank + 1) * active_world_size
    got_rs = int(output_rs[0].item())
    if got_rs != expected_rs:
        raise AssertionError(
            f"reduce_scatter slot {rank}: expected {expected_rs}, got {got_rs} "
            f"(rank={rank}, active_world_size={active_world_size})"
        )


def _allgather_reduce_scatter_extension_worker(
    ctx: MooncakePGWorkerContext,
    extend_event: mp.Event,
) -> None:
    """Test _allgather_base and _reduce_scatter_base across elastic extension.

    Layout: world_size=4, initial=3, extension_rank=3, max_group_size=4.
    Pre-activation: 3 active ranks, max_group_size=4 → exercises the overflow path.
    Post-activation: 4 active ranks → exercises correctness after extension.
    """
    configure_mooncake_device_filter(ctx.device_filters)
    device = require_test_device(ctx.proc_rank, ctx.device_type)

    assert ctx.world_size == 4
    initial_world_size = 3
    extension_rank = 3
    join_ranks = [extension_rank]
    is_joiner = ctx.proc_rank == extension_rank

    if not is_joiner:
        dist_kwargs = {
            "backend": ctx.backend_name,
            "rank": ctx.proc_rank,
            "world_size": initial_world_size,
            "pg_options": pg.MooncakeBackendOptions(ctx.world_size),
        }
        if ctx.device_type == "cuda":
            dist_kwargs["device_id"] = device
        dist.init_process_group(**dist_kwargs)
        backend = get_mooncake_backend(device_type=ctx.device_type)

        # Pre-activation: 3 active ranks, max_group_size=4.
        # This is the overflow path: buggy code would iterate 4 times into a
        # buffer sized for 3.
        _run_allgather_reduce_scatter(device, initial_world_size, ctx.proc_rank)

        if ctx.proc_rank == 0:
            extend_event.set()

        wait_until(
            lambda: all(pg.get_peer_state(backend, join_ranks)),
            timeout_s=30.0,
            poll_interval_s=0.05,
            description=f"rank {ctx.proc_rank} waiting for joiner",
        )
        resp = pg.recover_ranks(backend, join_ranks)
        assert (
            resp.status == pg.ProposalStatus.Applied
        ), f"rank {ctx.proc_rank}: recover_ranks should apply, got {resp.status}"

        # Post-activation: all 4 ranks active.
        _run_allgather_reduce_scatter(device, ctx.world_size, ctx.proc_rank)

        ctx.record_result({"role": "primary", "rank": ctx.proc_rank})
    else:
        if not extend_event.wait(timeout=30.0):
            raise TimeoutError("timed out waiting for extend_event")

        dist_kwargs = {
            "backend": ctx.backend_name,
            "rank": extension_rank,
            "world_size": ctx.world_size,
            "pg_options": pg.MooncakeBackendOptions(ctx.world_size, True),
        }
        if ctx.device_type == "cuda":
            dist_kwargs["device_id"] = device
        dist.init_process_group(**dist_kwargs)
        backend = get_mooncake_backend(device_type=ctx.device_type)

        pg.join_group(backend)

        # Post-activation: all 4 ranks active.
        _run_allgather_reduce_scatter(device, ctx.world_size, extension_rank)

        ctx.record_result({"role": "joiner", "rank": extension_rank})


def _allgather_reduce_scatter_recovery_worker(
    ctx: MooncakePGWorkerContext,
    pre_failure_barrier: mp.Barrier,
    broken_exited: mp.Event,
    start_recovery: mp.Event,
) -> None:
    """Test _allgather_base and _reduce_scatter_base across rank recovery.

    Layout: world_size=4, broken_rank=3, replacement takes rank 3.
    Pre-failure: 4 active ranks.
    Post-failure (3 survivors): 3 active ranks, max_group_size=4 → overflow path.
    Post-recovery: 4 active ranks again.
    """
    broken_rank = ctx.world_size - 1
    logical_rank = ctx.rank if ctx.proc_rank < ctx.world_size else broken_rank

    if ctx.proc_rank < ctx.world_size:
        device = ctx.init_group(rank=logical_rank)
        backend = ctx.get_backend()

        # Pre-failure: all 4 ranks active. Wait for every rank's collectives to
        # return before killing one process so the injected failure cannot race
        # with completion of the healthy round.
        _run_allgather_reduce_scatter(device, ctx.world_size, logical_rank)
        ctx.synchronize()
        pre_failure_barrier.wait(timeout=30.0)

        if logical_rank == broken_rank:
            ctx.record_result({"role": "broken"})
            broken_exited.set()
            os._exit(0)

        # First use the basic collective path to detect and deactivate the
        # departed rank. The assertions below target the three-rank buffer
        # layout, not failure detection inside all-gather/reduce-scatter.
        broken_exited.wait()
        probe = torch.tensor([logical_rank], dtype=torch.int32, device=device)
        dist.all_reduce(probe, op=dist.ReduceOp.SUM)

        # Survivors: 3 active ranks, max_group_size=4 → overflow path.
        _run_allgather_reduce_scatter(device, ctx.world_size - 1, logical_rank)

        if logical_rank == 0:
            start_recovery.set()

        wait_until(
            lambda: pg.get_peer_state(backend, [broken_rank])[0],
            timeout_s=30.0,
            poll_interval_s=2.0,
            description=f"rank {logical_rank} waiting for replacement",
        )
        resp = pg.recover_ranks(backend, [broken_rank])
        assert (
            resp.status == pg.ProposalStatus.Applied
        ), f"rank {logical_rank}: recover_ranks should apply, got {resp.status}"

        # Post-recovery: all 4 ranks active again.
        _run_allgather_reduce_scatter(device, ctx.world_size, logical_rank)

        ctx.record_result({"role": "survivor"})
    else:
        start_recovery.wait()
        device = ctx.init_group(rank=logical_rank, is_extension=True)
        backend = ctx.get_backend()
        pg.join_group(backend)

        # Post-recovery: all 4 ranks active.
        _run_allgather_reduce_scatter(device, ctx.world_size, logical_rank)

        ctx.record_result({"role": "replacement"})


def _capture_allreduce_graph(ctx: MooncakePGWorkerContext):
    # Uneven shards and more than one tile, including after membership changes.
    tensor = torch.full(((1 << 22) + 3,), ctx.rank + 1, device=ctx.device)
    dist.all_reduce(tensor)
    torch.cuda.synchronize(ctx.device)
    graph = torch.cuda.CUDAGraph()
    with torch.cuda.graph(graph):
        # A failed in-place operation may overwrite input: restore it on replay.
        tensor.fill_(ctx.rank + 1)
        work = dist.all_reduce(tensor, async_op=True)
        work.wait()
        # Obtain the CPU hint during capture. Read it only after replay has
        # synchronized, without synchronizing the capture-time Work event.
        hints = pg.get_failed_ranks_hint(work)
    return tensor, graph, work, hints


def _check_allreduce_graph(tensor, graph, hints, expected: int) -> None:
    hints.zero_()
    graph.replay()
    torch.cuda.synchronize(tensor.device)
    assert not bool(torch.any(hints)), hints.tolist()
    assert bool(torch.all(tensor == expected)), expected


def _graph_membership_worker(
    ctx: MooncakePGWorkerContext,
    start_joiner: mp.Event,
    all_ranks: mp.Barrier,
) -> None:
    joiner = ctx.world_size - 1
    original_sum = joiner * (joiner + 1) // 2
    if ctx.rank == joiner:
        if not start_joiner.wait(timeout=30):
            raise TimeoutError("waiting for original ranks to capture their Graphs")
        ctx.init_group(is_extension=True, max_group_size=ctx.world_size)
    else:
        ctx.init_group(world_size=joiner, max_group_size=ctx.world_size)
    backend = ctx.get_backend()
    tensor, graph, _work, hints = _capture_allreduce_graph(ctx)
    if ctx.rank == joiner:
        # The joiner's Graph is captured while it still executes locally.
        _check_allreduce_graph(tensor, graph, hints, ctx.rank + 1)
    else:
        _check_allreduce_graph(tensor, graph, hints, original_sum)
        if ctx.rank == 0:
            start_joiner.set()
    all_ranks.wait(timeout=30)

    if ctx.rank == joiner:
        pg.join_group(backend)
    else:
        wait_until(
            lambda: all(pg.get_peer_state(backend, [joiner])),
            description="joiner endpoint ready for Graph activation",
        )
        response = pg.recover_ranks(backend, [joiner])
        assert response.status == pg.ProposalStatus.Applied, response.reject_reason
    all_ranks.wait(timeout=30)
    _check_allreduce_graph(
        tensor, graph, hints, ctx.world_size * (ctx.world_size + 1) // 2
    )
    # Finish every GPU invocation before changing membership again.
    all_ranks.wait(timeout=30)
    if ctx.rank != joiner:
        response = pg.deactivate_ranks(backend, [joiner])
        assert response.status == pg.ProposalStatus.Applied, response.reject_reason
        for _ in range(2):
            _check_allreduce_graph(tensor, graph, hints, original_sum)
    # Keep the inactive joiner alive while the original ranks reuse their Graphs.
    all_ranks.wait(timeout=30)
    graph.reset()
    del _work
    torch.cuda.synchronize(ctx.device)
    ctx.record_result({"role": "joiner" if ctx.rank == joiner else "original"})


def _graph_failure_worker(
    ctx: MooncakePGWorkerContext,
    before_failure: mp.Barrier,
    broken_exited: mp.Event,
) -> None:
    ctx.init_group(auto_deactivate_on_failure=False, auto_sync_on_failure=False)
    backend = ctx.get_backend()
    tensor, graph, _work, hints = _capture_allreduce_graph(ctx)
    expected = ctx.world_size * (ctx.world_size + 1) // 2
    _check_allreduce_graph(tensor, graph, hints, expected)
    before_failure.wait(timeout=30)
    if ctx.rank == BROKEN_RANK:
        ctx.record_result({"role": "broken"})
        os._exit(0)
    if not broken_exited.wait(timeout=30):
        raise TimeoutError("waiting for the failed GPU process to exit")

    hints.zero_()
    graph.replay()
    torch.cuda.synchronize(ctx.device)
    assert bool(torch.any(hints)), "Graph must report failure before deactivation"
    # Manual membership keeps the failed rank active until this reconciliation.
    response = pg.sync_after_failure(backend)
    assert response.status in (
        pg.SyncAfterFailureStatus.Reconciled,
        pg.SyncAfterFailureStatus.NoPending,
    ), response.reject_reason
    response = pg.deactivate_ranks(backend, [BROKEN_RANK])
    assert response.status in (
        pg.ProposalStatus.Applied,
        pg.ProposalStatus.AppliedWithDroppedRanks,
    ), response.reject_reason
    if response.status == pg.ProposalStatus.AppliedWithDroppedRanks:
        assert set(response.dropped_ranks) == {BROKEN_RANK}
    # Neither the Graph nor its tensor/Work is replaced after recovery.
    for _ in range(2):
        _check_allreduce_graph(tensor, graph, hints, expected - BROKEN_RANK - 1)
    graph.reset()
    del _work
    torch.cuda.synchronize(ctx.device)
    ctx.record_result({"role": "survivor"})


_ALLTOALL_GRAPH_WIDTHS = (1, 3, 17, 63, 257)


def _alltoall_payload(rank: int, peer: int, width: int, device: str) -> torch.Tensor:
    offsets = torch.arange(width, device=device)
    return ((rank * 16 + peer + 1) + (offsets % 11)).to(torch.uint8)


def _make_alltoall_buffers(device: str, world_size: int, rank: int):
    inputs = [
        torch.stack([_alltoall_payload(rank, p, w, device) for p in range(world_size)])
        for w in _ALLTOALL_GRAPH_WIDTHS
    ]
    outputs = [
        torch.full((world_size, w), 0x5A, dtype=torch.uint8, device=device)
        for w in _ALLTOALL_GRAPH_WIDTHS
    ]
    return inputs, outputs


def _capture_alltoall_graph(device: str, world_size: int, rank: int):
    inputs, outputs = _make_alltoall_buffers(device, world_size, rank)
    works = []
    torch.cuda.synchronize(device)
    graph = torch.cuda.CUDAGraph()
    with torch.cuda.graph(graph):
        for inp, out in zip(inputs, outputs):
            work = dist.all_to_all(
                list(out.unbind(0)), list(inp.unbind(0)), async_op=True
            )
            work.wait()
            works.append(work)
    return graph, inputs, outputs, works


def _verify_alltoall_outputs(outputs, rank: int, active_peers, label: str) -> None:
    for width, out in zip(_ALLTOALL_GRAPH_WIDTHS, outputs):
        out_cpu = out.cpu()
        for peer in active_peers:
            expected = _alltoall_payload(peer, rank, width, "cpu")
            assert torch.equal(out_cpu[peer], expected), f"{label} {width=} {peer=}"


def _alltoall_graph_membership_worker(
    ctx: MooncakePGWorkerContext,
    all_ranks: mp.Barrier,
) -> None:
    """Verify AllToAll CUDA Graph replay across deactivation and recovery."""
    device = ctx.init_group(
        auto_deactivate_on_failure=False, auto_sync_on_failure=False
    )
    backend = ctx.get_backend()
    ws = ctx.world_size

    # Warm up an even number of chunks so taskCount parity matches post-view resets.
    warm_in = torch.zeros((ws, 1), dtype=torch.uint8, device=device)
    warm_out = torch.zeros((ws, 1), dtype=torch.uint8, device=device)
    for _ in range(2):
        dist.all_to_all(list(warm_out.unbind(0)), list(warm_in.unbind(0)))

    # 1. Capture while all ranks are active; replay before and after deactivation.
    g_active, in_active, out_active, works_active = _capture_alltoall_graph(
        device, ws, ctx.rank
    )
    g_active.replay()
    torch.cuda.synchronize(device)
    _verify_alltoall_outputs(out_active, ctx.rank, range(ws), "all_active")
    all_ranks.wait(timeout=30)

    if ctx.rank != BROKEN_RANK:
        resp = pg.deactivate_ranks(backend, [BROKEN_RANK])
        assert resp.status == pg.ProposalStatus.Applied, resp.reject_reason
    deactivated_mask = [0 if r == BROKEN_RANK else 1 for r in range(ws)]
    wait_until(
        lambda: pg.get_active_ranks(backend).cpu().tolist() == deactivated_mask,
        timeout_s=30.0,
        description="waiting for deactivated view",
    )

    g_inactive, in_inactive, out_inactive, works_inactive = None, None, None, []
    if ctx.rank != BROKEN_RANK:
        for out in out_active:
            out.fill_(0x5A)
        g_active.replay()
        torch.cuda.synchronize(device)
        survivors = [r for r in range(ws) if r != BROKEN_RANK]
        _verify_alltoall_outputs(out_active, ctx.rank, survivors, "deactivated")

        # 2. Capture with BROKEN_RANK inactive (interior hole); replay after recovery.
        g_inactive, in_inactive, out_inactive, works_inactive = _capture_alltoall_graph(
            device, ws, ctx.rank
        )
    all_ranks.wait(timeout=30)

    if ctx.rank == BROKEN_RANK:
        pg.join_group(backend)
    else:
        wait_until(
            lambda: pg.get_peer_state(backend, [BROKEN_RANK])[0],
            timeout_s=30.0,
            description="waiting for rank rejoin readiness",
        )
        resp = pg.recover_ranks(backend, [BROKEN_RANK])
        assert resp.status == pg.ProposalStatus.Applied, resp.reject_reason
    wait_until(
        lambda: pg.get_active_ranks(backend).cpu().tolist() == [1] * ws,
        timeout_s=30.0,
        description="waiting for recovered view",
    )
    all_ranks.wait(timeout=30)

    if ctx.rank != BROKEN_RANK:
        for out in out_inactive:
            out.fill_(0x5A)
        g_inactive.replay()
        torch.cuda.synchronize(device)
        _verify_alltoall_outputs(out_inactive, ctx.rank, range(ws), "recovered")
    else:
        eager_in, eager_out = _make_alltoall_buffers(device, ws, ctx.rank)
        for inp, out in zip(eager_in, eager_out):
            dist.all_to_all(list(out.unbind(0)), list(inp.unbind(0)))
        torch.cuda.synchronize(device)
        _verify_alltoall_outputs(eager_out, ctx.rank, range(ws), "rejoined")

    all_ranks.wait(timeout=30)
    g_active.reset()
    if g_inactive is not None:
        g_inactive.reset()
    del in_active, out_active, works_active, in_inactive, out_inactive, works_inactive
    torch.cuda.synchronize(device)
    ctx.record_result({"role": "rejoined" if ctx.rank == BROKEN_RANK else "survivor"})


def _fault_detection_worker(
    ctx: MooncakePGWorkerContext,
    broken_exited: mp.Event,
) -> None:
    """Worker for testing fault detection - survivors can continue without broken rank."""
    device = ctx.init_group()

    # Step 1: All ranks participate in first collective
    tensor = torch.tensor([ctx.rank], dtype=torch.int32, device=device)
    dist.all_reduce(tensor, op=dist.ReduceOp.SUM)

    if ctx.rank == BROKEN_RANK:
        # Step 2: Broken rank exits after first collective
        ctx.record_result({"role": "broken"})
        broken_exited.set()
        os._exit(0)

    # Step 3: Survivors wait for broken rank to exit
    broken_exited.wait()

    # Step 4: Survivors run collective without broken rank
    # This should not hang - verifies fault detection works
    tensor = torch.tensor([ctx.rank], dtype=torch.int32, device=device)
    dist.all_reduce(tensor, op=dist.ReduceOp.SUM)

    ctx.record_result({"role": "survivor"})


def _replacement_recovery_worker(
    ctx: MooncakePGWorkerContext,
    broken_exited: mp.Event,
    start_recovery: mp.Event,
    graceful_group_destroy: bool = False,
) -> None:
    """Worker for testing replacement after failure or graceful teardown."""
    logical_rank = ctx.rank if ctx.proc_rank < ctx.world_size else BROKEN_RANK

    if ctx.proc_rank < ctx.world_size:
        # Original rank (0, 1, 2, or 3)
        device = ctx.init_group(rank=logical_rank)

        # Round 1: all healthy
        tensor = torch.tensor([logical_rank], dtype=torch.int32, device=device)
        dist.all_reduce(tensor, op=dist.ReduceOp.SUM)
        # CUDA Work completion orders the current stream without blocking the
        # host. Finish Round 1 before the broken rank exits so this round is
        # actually observed as a healthy collective by every participant.
        ctx.synchronize()

        if logical_rank == BROKEN_RANK:
            if graceful_group_destroy:
                backend = ctx.get_backend()
                resp = pg.deactivate_ranks(backend, [logical_rank])
                assert resp.status == pg.ProposalStatus.Applied, (
                    "graceful self-deactivation should apply, "
                    f"got {resp.status}: {resp.reject_reason}"
                )

                dist.destroy_process_group()
                ctx.record_result({"role": "gracefully_removed"})
                # Do not set broken_exited here. The parent sets the event only
                # after it observes that this process has exited.
                return

            # Broken rank exits without running any teardown.
            ctx.record_result({"role": "broken"})
            broken_exited.set()
            os._exit(0)

        # Survivor ranks
        broken_exited.wait()
        backend = ctx.get_backend()

        # Round 2: run collective without the departed rank.
        tensor = torch.tensor([logical_rank], dtype=torch.int32, device=device)
        dist.all_reduce(tensor, op=dist.ReduceOp.SUM)
        # Control-plane calls are not ordered behind work on the CUDA stream.
        # Wait until the failed collective's automatic synchronization has
        # applied the reduced view before starting the replacement workflow.
        ctx.synchronize()

        # Signal that we're ready for replacement
        if logical_rank == 0:
            start_recovery.set()

        # Wait for replacement to be connected (metadata published)
        wait_until(
            lambda: pg.get_peer_state(backend, [BROKEN_RANK])[0],
            timeout_s=30.0,
            poll_interval_s=2.0,
            description=f"rank {logical_rank} waiting for replacement to connect",
        )

        # All ranks call recover_ranks to include replacement
        resp = pg.recover_ranks(backend, [BROKEN_RANK])
        assert (
            resp.status == pg.ProposalStatus.Applied
        ), f"rank {logical_rank}: recover_ranks should apply, got {resp.status}"

        # Final collective with all 4 ranks
        tensor = torch.tensor([logical_rank], dtype=torch.int32, device=device)
        dist.all_reduce(tensor, op=dist.ReduceOp.SUM)

        ctx.record_result({"role": "survivor"})
    else:
        # Replacement process (proc_rank = world_size)
        # Wait for signal to start
        start_recovery.wait()

        # Replacement initializes with is_extension
        device = ctx.init_group(rank=logical_rank, is_extension=True)
        backend = ctx.get_backend()

        # join_group completes the connection and switches to global mode
        pg.join_group(backend)

        # Final collective with all 4 ranks
        tensor = torch.tensor([logical_rank], dtype=torch.int32, device=device)
        dist.all_reduce(tensor, op=dist.ReduceOp.SUM)

        ctx.record_result({"role": "replacement"})


def _partial_regrow_worker(
    ctx: MooncakePGWorkerContext,
    deactivated: mp.Event,
    exited_two: mp.Event,
    exited_three: mp.Event,
    admitted: mp.Event,
    first_registered: mp.Event,
    mixed_extension: bool,
) -> None:
    """4→2→3 or 4→2→5, with capacity greater than the initial order."""
    replacement = ctx.proc_rank >= ctx.world_size
    rank = 2 + ctx.proc_rank - ctx.world_size if replacement else ctx.proc_rank
    target_size = 5 if mixed_extension else 3
    if replacement:
        if not exited_two.wait(60) or not exited_three.wait(60):
            raise TimeoutError("retired ranks did not exit")
        # Ensure a returning rank initiates the extension before the appended
        # rank is registered; the previous resolver rejected this ordering.
        if mixed_extension and rank != 2 and not first_registered.wait(60):
            raise TimeoutError("first replacement did not register")
        device = ctx.init_group(
            rank=rank, world_size=target_size, max_group_size=6, is_extension=True
        )
        if rank == 2:
            first_registered.set()
        backend = ctx.get_backend()
        local = torch.tensor([rank + 1], dtype=torch.int32, device=device)
        dist.all_reduce(local)
        assert local.cpu().item() == rank + 1
        pg.join_group(backend)
    else:
        device = ctx.init_group(rank=rank, max_group_size=6)
        backend = ctx.get_backend()
        initial = torch.tensor([rank + 1], dtype=torch.int32, device=device)
        dist.all_reduce(initial)
        assert initial.cpu().item() == 10
        ctx.synchronize()
        dist.barrier()
        if rank == 0:
            response = pg.deactivate_ranks(backend, [2, 3])
            assert response.status == pg.ProposalStatus.Applied, response.reject_reason
            deactivated.set()
        elif not deactivated.wait(60):
            raise TimeoutError("deactivation did not complete")
        if rank >= 2:
            dist.destroy_process_group()
            ctx.record_result({"role": "retired"})
            return
        expected_active = [1] * target_size + [0] * (6 - target_size)
        if rank == 0:
            targets = list(range(2, target_size))
            wait_until(
                lambda: all(pg.get_peer_state(backend, targets)),
                timeout_s=60.0,
                description=f"waiting for joining ranks {targets}",
            )
            response = pg.recover_ranks(backend, targets)
            assert response.status == pg.ProposalStatus.Applied, response.reject_reason
            admitted.set()
        elif not admitted.wait(60):
            raise TimeoutError("rank 2 was not admitted")
        wait_until(
            lambda: pg.get_active_ranks(backend).cpu().tolist() == expected_active,
            timeout_s=60.0,
            description=f"rank {rank} waiting for regrown active view {expected_active}",
        )

    final = torch.tensor([rank + 1], dtype=torch.int32, device=device)
    dist.all_reduce(final)
    assert final.cpu().item() == target_size * (target_size + 1) // 2
    assert dist.get_world_size() == target_size
    gathered = torch.empty(target_size, dtype=torch.int32, device=device)
    local_rank = torch.tensor([rank], dtype=torch.int32, device=device)
    dist.all_gather_into_tensor(gathered, local_rank)
    assert gathered.cpu().tolist() == list(range(target_size))
    assert pg.get_active_ranks(backend).cpu().tolist() == [1] * target_size + [0] * (
        6 - target_size
    )
    ctx.record_result({"role": "replacement" if replacement else "survivor"})


def _run_p2p_ping_pong(
    ctx: MooncakePGWorkerContext,
    device: torch.device,
    logical_rank: int,
) -> None:
    """Exchange one message in each direction between two logical ranks."""
    if ctx.world_size != 2:
        raise AssertionError("recovery P2P test expects exactly two ranks")

    peer = 1 - logical_rank
    send_tensor = torch.tensor([logical_rank], dtype=torch.int64, device=device)
    recv_tensor = torch.empty_like(send_tensor)
    works = dist.batch_isend_irecv(
        [
            dist.P2POp(op=dist.isend, tensor=send_tensor, peer=peer),
            dist.P2POp(op=dist.irecv, tensor=recv_tensor, peer=peer),
        ]
    )
    for work in works:
        work.wait()

    if not all(pg.get_local_success(work) for work in works):
        raise AssertionError(f"rank {logical_rank}: P2P with rank {peer} failed")
    received = int(recv_tensor.cpu().item())
    if received != peer:
        raise AssertionError(
            f"rank {logical_rank}: expected {peer}, received {received}"
        )


def _recovery_p2p_worker(
    ctx: MooncakePGWorkerContext,
    broken_exited: mp.Event,
    start_recovery: mp.Event,
    graceful_group_destroy: bool,
) -> None:
    """Replace logical rank 1, then repeat its P2P exchange with rank 0."""
    logical_rank = ctx.rank if ctx.proc_rank < ctx.world_size else BROKEN_RANK

    if ctx.proc_rank < ctx.world_size:
        device = ctx.init_group(rank=logical_rank)
        backend = ctx.get_backend()
        _run_p2p_ping_pong(ctx, device, logical_rank)

        if logical_rank == BROKEN_RANK:
            if graceful_group_destroy:
                resp = pg.deactivate_ranks(backend, [logical_rank])
                assert resp.status == pg.ProposalStatus.Applied, (
                    "graceful self-deactivation should apply, "
                    f"got {resp.status}: {resp.reject_reason}"
                )

                dist.destroy_process_group()
                ctx.record_result({"role": "gracefully_removed"})
                return

            ctx.record_result({"role": "broken"})
            broken_exited.set()
            os._exit(0)

        if not broken_exited.wait(timeout=120.0):
            raise TimeoutError("timed out waiting for departed rank")

        if not graceful_group_destroy:
            probe = torch.tensor([logical_rank], device=device)
            work = dist.isend(probe, dst=BROKEN_RANK)
            work.wait()
            if pg.get_local_success(work):
                raise AssertionError(
                    "P2P probe to the departed rank unexpectedly succeeded"
                )

        active_ranks = pg.get_active_ranks(backend).cpu().tolist()
        assert active_ranks == [1, 0], (
            "new group view should be applied before p2p completes, "
            f"got active_ranks={active_ranks}"
        )

        start_recovery.set()

        wait_until(
            lambda: pg.get_peer_state(backend, [BROKEN_RANK])[0],
            timeout_s=30.0,
            poll_interval_s=0.05,
            description=f"rank {logical_rank} waiting for replacement",
        )
        resp = pg.recover_ranks(backend, [BROKEN_RANK])
        assert (
            resp.status == pg.ProposalStatus.Applied
        ), f"rank {logical_rank}: recover_ranks should apply, got {resp.status}"

        role = "survivor"
    else:
        if not start_recovery.wait(timeout=60.0):
            raise TimeoutError("timed out waiting to start replacement")

        device = ctx.init_group(rank=logical_rank, is_extension=True)
        backend = ctx.get_backend()
        pg.join_group(backend)
        role = "replacement"

    _run_p2p_ping_pong(ctx, device, logical_rank)
    ctx.record_result({"role": role})


def _run_rejoin_operation(
    ctx: MooncakePGWorkerContext,
    device: torch.device,
    operation: str,
    *,
    verify: bool,
):
    if operation == "collective":
        tensor = torch.tensor([ctx.rank + 1], dtype=torch.int32, device=device)
        works = [dist.all_reduce(tensor, op=dist.ReduceOp.SUM, async_op=True)]
        for work in works:
            work.wait()

        if verify:
            if not pg.get_local_success(works[0]):
                raise AssertionError("collective failed locally")
            expected = ctx.world_size * (ctx.world_size + 1) // 2
            actual = int(tensor.cpu().item())
            if actual != expected:
                raise AssertionError(f"collective expected {expected}, got {actual}")
        return works

    if operation == "p2p":
        peer = 1 - ctx.rank
        send_tensor = torch.tensor([ctx.rank], dtype=torch.int64, device=device)
        recv_tensor = torch.empty_like(send_tensor)
        works = dist.batch_isend_irecv(
            [
                dist.P2POp(op=dist.isend, tensor=send_tensor, peer=peer),
                dist.P2POp(op=dist.irecv, tensor=recv_tensor, peer=peer),
            ]
        )
        for work in works:
            work.wait()

        if verify:
            if not all(pg.get_local_success(work) for work in works):
                raise AssertionError(f"P2P with rank {peer} failed locally")
            actual = int(recv_tensor.cpu().item())
            if actual != peer:
                raise AssertionError(f"expected {peer}, received {actual}")
        return works

    raise ValueError(f"unsupported in-place rejoin operation: {operation}")


def _run_fault_round(
    ctx: MooncakePGWorkerContext,
    device: torch.device,
    backend,
    operation: str,
    fault_library: str,
    fault_started: mp.Event,
) -> None:
    fault = TransferFault(fault_library, local_rank=ctx.rank)
    with fault.failing_link(BROKEN_RANK, 0):
        if ctx.rank != BROKEN_RANK:
            if not fault_started.wait(timeout=30.0):
                raise TimeoutError("timed out waiting for fault injection")
            _run_rejoin_operation(ctx, device, operation, verify=False)
            return

        fault_started.set()
        works = _run_rejoin_operation(ctx, device, operation, verify=False)

        if all(pg.get_local_success(work) for work in works):
            raise AssertionError(f"injected {operation} unexpectedly succeeded")
        if fault.injected_count == 0:
            raise AssertionError("transfer fault was not injected")

        active_ranks = pg.get_active_ranks(backend).cpu().tolist()
        assert active_ranks == [1, 0], (
            "auto sync should make the transiently failed rank inactive "
            f"before {operation} completion, got {active_ranks}"
        )


def _inplace_rejoin_worker(
    ctx: MooncakePGWorkerContext,
    operation: str,
    fault_library: str,
    fault_started: mp.Event,
) -> None:
    """Temporarily fail rank 1's data plane, then rejoin the same process."""
    if ctx.world_size != 2:
        raise AssertionError("in-place rejoin test expects exactly two ranks")

    device = ctx.init_group()
    backend = ctx.get_backend()

    # 1. Establish a healthy baseline on the selected data path.
    _run_rejoin_operation(ctx, device, operation, verify=True)
    epoch_before_failure = pg.get_current_epoch(backend)

    # 2. Fail rank 1's data plane. Auto sync must make it inactive.
    _run_fault_round(ctx, device, backend, operation, fault_library, fault_started)

    # 3. At an application-selected safe point, the failed rank declares
    # itself ready to rejoin.
    if ctx.rank == BROKEN_RANK:
        pg.join_group(backend)
    else:
        wait_until(
            lambda: pg.get_current_epoch(backend) > epoch_before_failure,
            timeout_s=60.0,
            poll_interval_s=0.05,
            description="waiting for the post-failure group view",
        )
        wait_until(
            lambda: pg.get_peer_state(backend, [BROKEN_RANK])[0],
            timeout_s=30.0,
            poll_interval_s=0.05,
            description="waiting for the original rank to become activatable",
        )
        response = pg.activate_ranks(backend, [BROKEN_RANK])
        assert response.status == pg.ProposalStatus.Applied, (
            "in-place activation should apply, "
            f"got {response.status}: {response.reject_reason}"
        )

    # 4. Verify the same communicator can use the same data path again.
    _run_rejoin_operation(ctx, device, operation, verify=True)
    ctx.record_result({"operation": operation})


def _transient_rejection_worker(
    ctx: MooncakePGWorkerContext,
    fault_library: str,
) -> None:
    """The engine rejects every other batch of writes of every rank."""
    device = ctx.init_group()
    fault = TransferFault(fault_library, local_rank=ctx.rank)
    expected = ctx.world_size * (ctx.world_size + 1) // 2
    for after_tasks in (False, True):
        with fault.rejecting_writes(period=2, after_tasks=after_tasks):
            for _ in range(4):
                tensor = torch.tensor([ctx.rank + 1], device=device)
                dist.all_reduce(tensor)
                assert tensor.item() == expected, f"got {tensor.item()}"
        # Keeps every rank up until the others have sent their last flags.
        dist.barrier()
    ctx.record_result({"rejected": fault.injected_count})


def _permanent_rejection_worker(
    ctx: MooncakePGWorkerContext,
    fault_library: str,
    min_writes: int,
) -> None:
    """The engine rejects every batch of min_writes writes or more."""
    pg.set_collective_timeout_us(2_000_000)
    # Without the sync, the collective ends when the worker has given up.
    device = ctx.init_group(
        auto_deactivate_on_failure=False, auto_sync_on_failure=False
    )
    fault = TransferFault(fault_library, local_rank=ctx.rank)
    with fault.rejecting_writes(min_writes=min_writes):
        tensor = torch.tensor([ctx.rank + 1], device=device)
        work = dist.all_reduce(tensor, async_op=True)
        work.wait()
        # Keeps the fault on to the end: on a GPU this blocks, wait() does not.
        assert not pg.get_local_success(work), "rejected collective succeeded"
    if min_writes > 1:
        # No write to this rank alone was rejected: it is not marked failed.
        hint = pg.get_failed_ranks_hint(work).cpu().tolist()
        assert not hint[ctx.rank], f"failed ranks {hint}"
    ctx.record_result({})


def _manual_deactivate_recovery_worker(
    ctx: MooncakePGWorkerContext,
    broken_exited: mp.Event,
    start_recovery: mp.Event,
) -> None:
    """Manual deactivation and recovery with auto_deactivate disabled:
    Round 1 (all healthy): failedRanks = all 0s, activeRanks = all 1s.
    Round 2 (rank died, not yet deactivated): activeRanks unchanged.
    Round 3: survivors sync, manually deactivate, and run as a reduced group.
    Round 4: a replacement joins, survivors recover it, and the full group
      runs again.
    """
    logical_rank = ctx.rank if ctx.proc_rank < ctx.world_size else BROKEN_RANK

    if ctx.proc_rank < ctx.world_size:
        device = ctx.init_group(
            rank=logical_rank,
            auto_deactivate_on_failure=False,
            auto_sync_on_failure=False,
        )
        backend = ctx.get_backend()

        # Round 1: all healthy
        expected_all = ctx.world_size * (ctx.world_size + 1) // 2
        tensor = torch.tensor([ctx.rank + 1], dtype=torch.int32, device=device)
        work = dist.all_reduce(tensor, op=dist.ReduceOp.SUM, async_op=True)
        work.wait()
        assert int(tensor.cpu().item()) == expected_all
        assert pg.get_local_success(
            work
        ), f"rank {ctx.rank}: round 1 should succeed locally"

        failed_ranks_hint = pg.get_failed_ranks_hint(work)
        assert failed_ranks_hint.tolist() == [0] * ctx.world_size

        active_ranks = pg.get_active_ranks(backend)
        assert active_ranks.cpu().tolist() == [1] * ctx.world_size

        if logical_rank == BROKEN_RANK:
            ctx.record_result({"role": "broken"})
            broken_exited.set()
            os._exit(0)

        broken_exited.wait()

        # Round 2: rank died, auto_deactivate=False ==> activeRanks unchanged.
        # local_success=False because the dead rank is still in the group. A
        # failed collective does not promise valid output contents.
        tensor = torch.tensor([ctx.rank + 1], dtype=torch.int32, device=device)
        work = dist.all_reduce(tensor, op=dist.ReduceOp.SUM, async_op=True)
        work.wait()
        # Ring failure hints reflect each rank's local progress observation,
        # so failed_ranks_hint is not required to agree across survivors.
        assert not pg.get_local_success(
            work
        ), f"rank {ctx.rank}: round 2 should detect broken rank"

        active_ranks = pg.get_active_ranks(backend)
        assert active_ranks.cpu().tolist() == [1] * ctx.world_size

        # sync_after_failure waits for the shared reconciliation decision even
        # when membership is managed manually.  Its response applies the
        # authoritative group view before returning, and the local failed-link
        # observation must already be visible through get_peer_state().
        sync_resp = pg.sync_after_failure(backend)
        assert sync_resp.status in (
            pg.SyncAfterFailureStatus.Reconciled,
            pg.SyncAfterFailureStatus.NoPending,
        ), f"rank {logical_rank}: sync_after_failure failed: {sync_resp.reject_reason}"
        assert not pg.get_peer_state(backend, [BROKEN_RANK])[
            0
        ], f"rank {logical_rank}: failed rank remained locally activatable after sync"

        # Survivors deactivate the dead rank before issuing new collectives.
        resp = pg.deactivate_ranks(backend, [BROKEN_RANK])
        assert resp.status in (
            pg.ProposalStatus.Applied,
            pg.ProposalStatus.AppliedWithDroppedRanks,
        ), f"rank {ctx.rank}: deactivate_ranks should apply, got {resp.status}"
        # If ranks were dropped, they should only be the BROKEN_RANK
        assert resp.status != pg.ProposalStatus.AppliedWithDroppedRanks or set(
            resp.dropped_ranks
        ) == {
            BROKEN_RANK
        }, f"rank {ctx.rank}: unexpected dropped ranks {resp.dropped_ranks}"

        # Round 3: after deactivate, collective with reduced group succeeds.
        expected_reduced = expected_all - (BROKEN_RANK + 1)
        tensor = torch.tensor([ctx.rank + 1], dtype=torch.int32, device=device)
        work = dist.all_reduce(tensor, op=dist.ReduceOp.SUM, async_op=True)
        work.wait()
        assert int(tensor.cpu().item()) == expected_reduced
        assert pg.get_local_success(
            work
        ), f"rank {ctx.rank}: round 3 should succeed after manual deactivate"

        # Verify run-coalesced slice copies with an inactive hole and odd width.
        ws, w, sentinel = dist.get_world_size(), 17, 0x5A

        def u8(val):
            return torch.full((w,), val & 0xFF, dtype=torch.uint8, device=device)

        ag_recv = torch.full((ws, w), sentinel, dtype=torch.uint8, device=device)
        dist.all_gather_into_tensor(ag_recv.view(-1), u8((logical_rank + 1) * 11))
        ag_cpu = ag_recv.cpu()
        for p in range(ws):
            exp = sentinel if p == BROKEN_RANK else (p + 1) * 11
            assert bool(torch.all(ag_cpu[p] == exp)), f"all_gather slot {p}"

        a2a_out = [u8(sentinel) for _ in range(ws)]
        dist.all_to_all(a2a_out, [u8(logical_rank * 16 + p + 1) for p in range(ws)])
        for p in range(ws):
            if p != BROKEN_RANK:
                expected = (p * 16 + logical_rank + 1) & 0xFF
                assert bool(torch.all(a2a_out[p].cpu() == expected))

        g_in = u8((logical_rank + 1) * 13)
        if logical_rank == 0:
            g_out = [u8(sentinel) for _ in range(ws)]
            dist.gather(g_in, g_out, dst=0)
            for p in range(ws):
                if p != BROKEN_RANK:
                    assert bool(torch.all(g_out[p].cpu() == (p + 1) * 13))
        else:
            dist.gather(g_in, dst=0)

        s_out = u8(sentinel)
        if logical_rank == 0:
            dist.scatter(s_out, [u8((p + 1) * 17) for p in range(ws)], src=0)
        else:
            dist.scatter(s_out, src=0)
        assert bool(torch.all(s_out.cpu() == (logical_rank + 1) * 17))

        if logical_rank == 0:
            start_recovery.set()

        wait_until(
            lambda: pg.get_peer_state(backend, [BROKEN_RANK])[0],
            timeout_s=30.0,
            poll_interval_s=0.05,
            description=f"rank {logical_rank} waiting for replacement",
        )

        resp = pg.recover_ranks(backend, [BROKEN_RANK])
        assert (
            resp.status == pg.ProposalStatus.Applied
        ), f"rank {logical_rank}: recover_ranks should apply, got {resp.status}"

        tensor = torch.tensor([logical_rank + 1], dtype=torch.int32, device=device)
        dist.all_reduce(tensor, op=dist.ReduceOp.SUM)

        assert int(tensor.cpu().item()) == expected_all

        ctx.record_result({"role": "survivor"})

    else:
        if not start_recovery.wait(timeout=120.0):
            raise TimeoutError("timed out waiting to start manual recovery")
        device = ctx.init_group(
            rank=logical_rank,
            is_extension=True,
            auto_deactivate_on_failure=False,
            auto_sync_on_failure=False,
        )
        backend = ctx.get_backend()
        pg.join_group(backend)

        tensor = torch.tensor([logical_rank + 1], dtype=torch.int32, device=device)
        dist.all_reduce(tensor, op=dist.ReduceOp.SUM)
        ctx.record_result({"role": "replacement"})


class _ElasticMixin:
    world_size = 4
    spawn_timeout_s = 30.0

    def _run_partial_regrow(self, mixed_extension: bool) -> None:
        required_devices = 5 if mixed_extension else 4
        if self.device_type == "cuda" and torch.cuda.device_count() < required_devices:
            self.skipTest(f"partial regrow requires {required_devices} devices")
        spawn = mp.get_context("spawn")
        deactivated, exited_two, exited_three, admitted, first_registered = (
            spawn.Event(),
            spawn.Event(),
            spawn.Event(),
            spawn.Event(),
            spawn.Event(),
        )
        rows = self.spawn_backend_and_collect(
            _partial_regrow_worker,
            deactivated,
            exited_two,
            exited_three,
            admitted,
            first_registered,
            mixed_extension,
            world_size=4,
            nprocs=7 if mixed_extension else 5,
            timeout_s=180.0,
            process_exit_events={2: exited_two, 3: exited_three},
        )
        self.assert_all_ok(rows)
        self.assertEqual(sum(row["role"] == "survivor" for row in rows), 2)
        self.assertEqual(sum(row["role"] == "retired" for row in rows), 2)
        self.assertEqual(
            sum(row["role"] == "replacement" for row in rows),
            3 if mixed_extension else 1,
        )

    def test_partial_regrow_after_graceful_shrink(self) -> None:
        self._run_partial_regrow(mixed_extension=False)

    def test_regrow_and_extend_returning_rank_first(self) -> None:
        self._run_partial_regrow(mixed_extension=True)

    def test_failed_rank(self) -> None:
        """Test that survivors can continue collective after a rank fails."""
        spawn_ctx = mp.get_context("spawn")
        broken_exited = spawn_ctx.Event()

        rows = self.spawn_backend_and_collect(
            _fault_detection_worker,
            broken_exited,
            timeout_s=120.0,
        )

        self.assert_all_ok(rows)

        # All survivors should complete
        survivor_rows = [r for r in rows if r.get("role") == "survivor"]
        self.assertEqual(len(survivor_rows), self.world_size - 1)

        # Broken rank should have exited (may not have result)
        broken_rows = [r for r in rows if r.get("role") == "broken"]
        self.assertGreaterEqual(len(broken_rows), 1)

    def test_recovery(self) -> None:
        """Test that replacement can join and restore full collective."""
        spawn_ctx = mp.get_context("spawn")
        broken_exited = spawn_ctx.Event()
        start_recovery = spawn_ctx.Event()

        rows = self.spawn_backend_and_collect(
            _replacement_recovery_worker,
            broken_exited,
            start_recovery,
            nprocs=self.world_size + 1,
            timeout_s=120.0,
        )

        self.assert_all_ok(rows)

        # Verify all participants completed
        survivor_rows = [r for r in rows if r.get("role") == "survivor"]
        replacement_rows = [r for r in rows if r.get("role") == "replacement"]
        broken_rows = [r for r in rows if r.get("role") == "broken"]

        self.assertEqual(len(survivor_rows), self.world_size - 1)
        self.assertEqual(len(replacement_rows), 1)
        self.assertGreaterEqual(len(broken_rows), 1)

    def test_recovery_after_graceful_group_destroy(self) -> None:
        """A rank can destroy its group normally and later be replaced."""
        spawn_ctx = mp.get_context("spawn")
        removed_process_exited = spawn_ctx.Event()
        start_recovery = spawn_ctx.Event()

        rows = self.spawn_backend_and_collect(
            _replacement_recovery_worker,
            removed_process_exited,
            start_recovery,
            True,  # graceful_group_destroy
            nprocs=self.world_size + 1,
            timeout_s=120.0,
            # The graceful child cannot signal after its own destructors have
            # run. Have the parent publish broken_exited only after observing
            # that the old process, including its Agent teardown, has exited.
            process_exit_events={BROKEN_RANK: removed_process_exited},
        )

        self.assert_all_ok(rows)

        survivor_rows = [r for r in rows if r.get("role") == "survivor"]
        replacement_rows = [r for r in rows if r.get("role") == "replacement"]
        removed_rows = [r for r in rows if r.get("role") == "gracefully_removed"]

        self.assertEqual(len(survivor_rows), self.world_size - 1)
        self.assertEqual(len(replacement_rows), 1)
        self.assertEqual(len(removed_rows), 1)

    def _run_recovery_p2p(self, graceful_group_destroy: bool) -> None:
        recovery_world_size = 2
        spawn_ctx = mp.get_context("spawn")
        broken_exited = spawn_ctx.Event()
        start_recovery = spawn_ctx.Event()

        rows = self.spawn_backend_and_collect(
            _recovery_p2p_worker,
            broken_exited,
            start_recovery,
            graceful_group_destroy,
            world_size=recovery_world_size,
            nprocs=recovery_world_size + 1,
            timeout_s=75.0,
            process_exit_events=(
                {BROKEN_RANK: broken_exited} if graceful_group_destroy else None
            ),
        )

        self.assert_all_ok(rows)

    def test_recovery_p2p(self) -> None:
        """P2P remains usable after an abruptly failed rank is replaced."""
        self._run_recovery_p2p(graceful_group_destroy=False)

    def test_recovery_p2p_after_graceful_group_destroy(self) -> None:
        """P2P remains usable after a gracefully removed rank is replaced."""
        self._run_recovery_p2p(graceful_group_destroy=True)

    def _run_inplace_rejoin(self, operation: str) -> None:
        spawn_ctx = mp.get_context("spawn")

        with preload_transfer_fault() as fault_library:
            fault_started = spawn_ctx.Event()
            rows = self.spawn_backend_and_collect(
                _inplace_rejoin_worker,
                operation,
                str(fault_library),
                fault_started,
                world_size=2,
                nprocs=2,
                timeout_s=75.0,
            )
            self.assert_all_ok(rows)

    def _require_legacy_collectives(self) -> None:
        if (
            self.device_type == "cuda"
            and os.environ.get("MOONCAKE_PG_PREFERRED_GPU_COLLECTIVE_BACKEND") == "new"
        ):
            self.skipTest("fault injection does not support the new path")

    def test_inplace_rejoin_collective(self) -> None:
        """Collectives recover when the same live process rejoins."""
        self._require_legacy_collectives()
        self._run_inplace_rejoin("collective")

    def test_inplace_rejoin_p2p(self) -> None:
        """P2P recovers when the same live process rejoins."""
        self._run_inplace_rejoin("p2p")

    def test_rejected_submission_is_sent_again(self) -> None:
        """Collectives succeed while the engine rejects some submissions."""
        self._require_legacy_collectives()
        with preload_transfer_fault() as fault_library:
            rows = self.spawn_backend_and_collect(
                _transient_rejection_worker, str(fault_library), timeout_s=75.0
            )
        self.assert_all_ok(rows)
        for row in rows:
            self.assertGreater(row["rejected"], 0)

    def test_rejected_submission_times_out(self) -> None:
        """A submission that stays rejected fails the collective, not hangs."""
        self._require_legacy_collectives()
        # Every batch, then only the batches that have a remote target.
        for min_writes in (1, 2):
            with preload_transfer_fault() as fault_library:
                rows = self.spawn_backend_and_collect(
                    _permanent_rejection_worker,
                    str(fault_library),
                    min_writes,
                    timeout_s=75.0,
                )
            self.assert_all_ok(rows)

    def test_extension(self) -> None:
        """Test extension mode allows new ranks to join existing group."""
        spawn_ctx = mp.get_context("spawn")
        extend_event = spawn_ctx.Event()

        # Spawn world_size processes: (world_size - 1) original + 1 extension
        rows = self.spawn_backend_and_collect(
            _extension_worker,
            extend_event,
            nprocs=self.world_size,
            timeout_s=120.0,
        )

        self.assert_all_ok(rows)

        # Verify all participants completed
        original_rows = [r for r in rows if r.get("role") == "original"]
        extension_rows = [r for r in rows if r.get("role") == "extension"]

        self.assertEqual(len(original_rows), self.world_size - 1)
        self.assertEqual(len(extension_rows), 1)

        # Verify baseline sum: 1+2+...+(world_size-1) = world_size*(world_size-1)/2
        expected_baseline = (self.world_size - 1) * self.world_size // 2
        for row in original_rows:
            self.assertEqual(row.get("baseline"), expected_baseline)

    def test_extension_p2p_joiner_to_primary(self) -> None:
        """Test P2P from an extension rank to an original rank after recovery."""
        spawn_ctx = mp.get_context("spawn")
        extend_event = spawn_ctx.Event()

        rows = self.spawn_backend_and_collect(
            _extension_p2p_worker,
            extend_event,
            "joiner_to_primary",
            nprocs=self.world_size,
            timeout_s=120.0,
        )

        self.assert_all_ok(rows)
        self.assertEqual(len([r for r in rows if r.get("role") == "src"]), 1)
        self.assertEqual(len([r for r in rows if r.get("role") == "dst"]), 1)

    def test_extension_p2p_primary_to_joiner(self) -> None:
        """Test P2P from an original rank to an extension rank after recovery."""
        spawn_ctx = mp.get_context("spawn")
        extend_event = spawn_ctx.Event()

        rows = self.spawn_backend_and_collect(
            _extension_p2p_worker,
            extend_event,
            "primary_to_joiner",
            nprocs=self.world_size,
            timeout_s=120.0,
        )

        self.assert_all_ok(rows)
        self.assertEqual(len([r for r in rows if r.get("role") == "src"]), 1)
        self.assertEqual(len([r for r in rows if r.get("role") == "dst"]), 1)

    def test_extension_with_subgroups(self) -> None:
        """Test extension with multiple disjoint subgroups using split-ranks pattern."""
        spawn_ctx = mp.get_context("spawn")
        extend_event = spawn_ctx.Event()

        rows = self.spawn_backend_and_collect(
            _extension_worker_with_subgroups,
            extend_event,
            nprocs=self.world_size,
            timeout_s=120.0,
        )

        self.assert_all_ok(rows)

        result_rows = [r for r in rows if r.get("role") == "extension_subgroups"]
        self.assertEqual(len(result_rows), self.world_size)

    def test_allgather_reduce_scatter_extension(self) -> None:
        """Test _allgather_base/_reduce_scatter_base correctness across elastic extension.

        Exercises the overflow path: pre-activation uses max_group_size=4 with only
        3 active ranks, so the buggy code would access slot 3 of a size-3 buffer.
        """
        spawn_ctx = mp.get_context("spawn")
        extend_event = spawn_ctx.Event()

        rows = self.spawn_backend_and_collect(
            _allgather_reduce_scatter_extension_worker,
            extend_event,
            nprocs=self.world_size,
            timeout_s=120.0,
        )

        self.assert_all_ok(rows)

        primary_rows = [r for r in rows if r.get("role") == "primary"]
        joiner_rows = [r for r in rows if r.get("role") == "joiner"]
        self.assertEqual(len(primary_rows), self.world_size - 1)
        self.assertEqual(len(joiner_rows), 1)

    def test_allgather_reduce_scatter_recovery(self) -> None:
        """Test _allgather_base/_reduce_scatter_base correctness across rank recovery.

        Exercises the overflow path: post-failure survivors run with 3 active ranks
        and max_group_size=4, so the buggy code would access slot 3 of a size-3 buffer.
        """
        spawn_ctx = mp.get_context("spawn")
        pre_failure_barrier = spawn_ctx.Barrier(self.world_size)
        broken_exited = spawn_ctx.Event()
        start_recovery = spawn_ctx.Event()

        rows = self.spawn_backend_and_collect(
            _allgather_reduce_scatter_recovery_worker,
            pre_failure_barrier,
            broken_exited,
            start_recovery,
            nprocs=self.world_size + 1,
            timeout_s=120.0,
        )

        self.assert_all_ok(rows)

        survivor_rows = [r for r in rows if r.get("role") == "survivor"]
        replacement_rows = [r for r in rows if r.get("role") == "replacement"]
        broken_rows = [r for r in rows if r.get("role") == "broken"]
        self.assertEqual(len(survivor_rows), self.world_size - 1)
        self.assertEqual(len(replacement_rows), 1)
        self.assertGreaterEqual(len(broken_rows), 1)

    def test_manual_evict_recovery(self) -> None:
        """Test manual evict and recovery with auto_deactivate disabled.

        Round 1: all healthy, failedRanks = all 0s.
        Round 2: rank dies; sync reconciles but leaves membership unchanged.
        Round 3: manually deactivate and run with the reduced group.
        Round 4: activate a replacement and run with the full group.
        """
        spawn_ctx = mp.get_context("spawn")
        broken_exited = spawn_ctx.Event()
        start_recovery = spawn_ctx.Event()

        rows = self.spawn_backend_and_collect(
            _manual_deactivate_recovery_worker,
            broken_exited,
            start_recovery,
            nprocs=self.world_size + 1,
            timeout_s=120.0,
        )

        self.assert_all_ok(rows)

        # All survivors should complete
        survivor_rows = [r for r in rows if r.get("role") == "survivor"]
        self.assertEqual(len(survivor_rows), self.world_size - 1)

        replacement_rows = [r for r in rows if r.get("role") == "replacement"]
        self.assertEqual(len(replacement_rows), 1)

        # Broken rank should have exited (may not have result)
        broken_rows = [r for r in rows if r.get("role") == "broken"]
        self.assertGreaterEqual(len(broken_rows), 1)


class TestMooncakePGElasticCPU(_ElasticMixin, MooncakePGCPUBackendTestCase):
    pass


class TestMooncakePGElasticCUDA(_ElasticMixin, MooncakePGCUDABackendTestCase):
    def _require_graph_membership_test(self) -> None:
        if os.getenv("MOONCAKE_PG_PREFERRED_GPU_COLLECTIVE_BACKEND") != "new":
            self.skipTest("membership-changing Graphs require the new GPU backend")
        if torch.cuda.device_count() < 3:
            self.skipTest("membership-changing Graphs require three CUDA devices")

    def test_same_graph_scale_up_and_shrink(self) -> None:
        self._require_graph_membership_test()
        spawn = mp.get_context("spawn")
        rows = self.spawn_backend_and_collect(
            _graph_membership_worker,
            spawn.Event(),
            spawn.Barrier(3),
            world_size=3,
            timeout_s=120,
        )
        self.assert_all_ok(rows)
        self.assertEqual(sum(row["role"] == "original" for row in rows), 2)
        self.assertEqual(sum(row["role"] == "joiner" for row in rows), 1)

    def test_same_graph_after_rank_failure(self) -> None:
        self._require_graph_membership_test()
        spawn = mp.get_context("spawn")
        broken_exited = spawn.Event()
        rows = self.spawn_backend_and_collect(
            _graph_failure_worker,
            spawn.Barrier(3),
            broken_exited,
            world_size=3,
            timeout_s=120,
            process_exit_events={BROKEN_RANK: broken_exited},
        )
        self.assert_all_ok(rows)
        self.assertEqual(sum(row["role"] == "survivor" for row in rows), 2)
        self.assertEqual(sum(row["role"] == "broken" for row in rows), 1)

    def test_alltoall_graph_replay_across_membership_changes(self) -> None:
        if torch.cuda.device_count() < 3:
            self.skipTest("AllToAll graph membership test requires three CUDA devices")
        spawn = mp.get_context("spawn")
        rows = self.spawn_backend_and_collect(
            _alltoall_graph_membership_worker,
            spawn.Barrier(3),
            world_size=3,
            timeout_s=120,
        )
        self.assert_all_ok(rows)
        self.assertEqual(sum(row["role"] == "survivor" for row in rows), 2)
        self.assertEqual(sum(row["role"] == "rejoined" for row in rows), 1)

    @classmethod
    def configure_for_cuda_device_count(cls, device_count: int) -> None:
        if device_count < 2:
            return
        cls.world_size = min(device_count, 4)


if __name__ == "__main__":
    unittest.main()
