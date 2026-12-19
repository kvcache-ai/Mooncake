import os
import unittest

import torch
import torch.distributed as dist
import torch.multiprocessing as mp

from pg_test_utils import (
    MooncakePGCPUBackendTestCase,
    MooncakePGCUDABackendTestCase,
    MooncakePGWorkerContext,
    MooncakePGXPUBackendTestCase,
    native_stderr,
    find_free_local_port,
    resolve_spawn_timeout,
    wait_until,
)
from transfer_fault_injection import TransferFault, preload_transfer_fault


def _basic_init_worker(ctx: MooncakePGWorkerContext) -> None:
    """Test basic init works and rank/world_size are correct."""
    device = ctx.init_group()
    # Verify rank and world_size are accessible
    assert (
        dist.get_rank() == ctx.rank
    ), f"rank mismatch: {dist.get_rank()} != {ctx.rank}"
    assert dist.get_world_size() == ctx.world_size, "world_size mismatch"
    # Simple collective to verify group works
    tensor = torch.tensor([ctx.rank + 1], dtype=torch.int32, device=device)
    dist.all_reduce(tensor, op=dist.ReduceOp.SUM)
    ctx.record_result({"sum": int(tensor.cpu().item())})


def _device_memory_location_worker(
    ctx: MooncakePGWorkerContext, fault_library: str
) -> None:
    """Count the locations PG gives the transfer engine for its memory."""
    device = ctx.init_group()
    fault = TransferFault(fault_library, local_rank=ctx.rank)
    tensor = torch.tensor([ctx.rank + 1], dtype=torch.int32, device=device)
    dist.all_reduce(tensor, op=dist.ReduceOp.SUM)
    ctx.record_result(
        {
            "sum": int(tensor.cpu().item()),
            "registrations": fault.registrations(),
            "xpu_registrations": fault.registrations("xpu:"),
        }
    )


def _null_init_worker(ctx: MooncakePGWorkerContext) -> None:
    """Test init without pg_options (using defaults)."""
    device = ctx.init_group(use_pg_options=False)
    tensor = torch.tensor([ctx.rank + 1], dtype=torch.int32, device=device)
    dist.all_reduce(tensor, op=dist.ReduceOp.SUM)
    ctx.record_result({"sum": int(tensor.cpu().item())})


def _subgroup_create_destroy_worker(ctx: MooncakePGWorkerContext) -> None:
    """Test subgroup creation and destruction."""
    device = ctx.init_group()
    world_size = ctx.world_size
    rank = ctx.rank

    # Create two subgroups: even ranks and odd ranks
    # Note: new_group is collective, all ranks must call it
    even_ranks = list(range(0, world_size, 2))
    odd_ranks = list(range(1, world_size, 2))

    even_group = None
    odd_group = None
    subgroup_sum = None

    try:
        # All ranks collectively create both groups
        even_group = dist.new_group(ranks=even_ranks, backend=ctx.backend_name)
        odd_group = dist.new_group(ranks=odd_ranks, backend=ctx.backend_name)

        # Each rank uses its respective group
        if rank in even_ranks and even_group is not None:
            tensor = torch.tensor([rank], dtype=torch.int32, device=device)
            dist.all_reduce(tensor, group=even_group, op=dist.ReduceOp.SUM)
            subgroup_sum = int(tensor.cpu().item())
        elif rank in odd_ranks and odd_group is not None:
            tensor = torch.tensor([rank], dtype=torch.int32, device=device)
            dist.all_reduce(tensor, group=odd_group, op=dist.ReduceOp.SUM)
            subgroup_sum = int(tensor.cpu().item())

        # Verify world group still works after subgroup operations
        world_tensor = torch.tensor([1], dtype=torch.int32, device=device)
        dist.all_reduce(world_tensor, op=dist.ReduceOp.SUM)

        ctx.record_result(
            {
                "subgroup_sum": subgroup_sum,
                "world_sum": int(world_tensor.cpu().item()),
            }
        )
    finally:
        for g in (even_group, odd_group):
            if g is not None:
                try:
                    dist.destroy_process_group(g)
                except Exception:
                    pass


def _subgroup_recreate_worker(
    ctx: MooncakePGWorkerContext, rounds: int, barrier_first: bool
) -> None:
    """Destroys a subgroup and creates the next one with the same ranks.

    A new communicator usually registers its buffers and sync regions at the
    addresses that the destroyed one used, under new rkeys, so every peer must
    refresh its cached segment descriptor of this rank before writing to it.
    """
    # Count failed writes from the Transfer Engine log on stderr.
    os.environ.pop("MC_LOG_DIR", None)
    device = ctx.init_group()
    ranks = list(range(ctx.world_size))
    sums = []
    lines = []
    with native_stderr(lines):
        for round_index in range(rounds):
            group = dist.new_group(ranks=ranks, backend=ctx.backend_name)
            if barrier_first:
                # A barrier writes only sync flags. A writer with an old segment
                # descriptor would use an old rkey for this flag even when the
                # new receive buffers are at new addresses, for which Transfer
                # Engine reloads the descriptor by itself.
                dist.barrier(group=group)
            tensor = torch.full(
                (4096,), ctx.rank + round_index, dtype=torch.int32, device=device
            )
            dist.all_reduce(tensor, group=group, op=dist.ReduceOp.SUM)
            sums.append(tensor.unique().cpu().tolist())
            dist.destroy_process_group(group)
    ctx.record_result(
        {
            "sums": sums,
            "failed_writes": sum("remote access error" in line for line in lines),
        }
    )


def _destroy_and_reinit_worker(ctx: MooncakePGWorkerContext, destroyed) -> None:
    """Test destroy and re-init process group."""
    # First init
    device = ctx.init_group()
    tensor1 = torch.tensor([ctx.rank + 1], dtype=torch.int32, device=device)
    dist.all_reduce(tensor1, op=dist.ReduceOp.SUM)
    sum1 = int(tensor1.cpu().item())

    # Quiesce the old group's data plane before any rank starts releasing
    # RDMA-registered buffers.
    dist.barrier()

    # Destroy WORLD group
    dist.destroy_process_group(dist.group.WORLD)
    # Reinitialization should start after every old communicator unregisters.
    destroyed.wait(timeout=10)

    # PyTorch requires an out-of-band synchronization after destroying a
    # process group and before reinitializing it. RDMA teardown takes longer
    # than TCP teardown, which otherwise lets fast ranks connect to the old
    # TCPStore while rank 0 is still replacing it.
    barrier_prefix = "_destroy_and_reinit_destroyed_"
    ctx.result_map[f"{barrier_prefix}{ctx.rank}"] = True
    reinit_timeout_s = resolve_spawn_timeout(30.0)
    wait_until(
        lambda: all(
            ctx.result_map.get(f"{barrier_prefix}{rank}", False)
            for rank in range(ctx.world_size)
        ),
        timeout_s=reinit_timeout_s,
        description="all ranks to destroy the first process group",
    )

    # Use a fresh rendezvous endpoint for the new process group. Reusing the
    # previous MASTER_PORT is racy because the old rank-0 TCPStore may still
    # be shutting down even after all destroy calls have returned.
    reinit_port_key = "_destroy_and_reinit_master_port"
    if ctx.rank == 0:
        old_master_port = os.environ.get("MASTER_PORT")
        new_master_port = find_free_local_port()
        while new_master_port == old_master_port:
            new_master_port = find_free_local_port()
        ctx.result_map[reinit_port_key] = new_master_port

    reinit_master_port = wait_until(
        lambda: ctx.result_map.get(reinit_port_key),
        timeout_s=reinit_timeout_s,
        description="rank 0 to publish the re-init rendezvous port",
    )
    os.environ["MASTER_PORT"] = str(reinit_master_port)

    # Re-init
    device = ctx.init_group()
    tensor2 = torch.tensor([ctx.rank + 1], dtype=torch.int32, device=device)
    dist.all_reduce(tensor2, op=dist.ReduceOp.SUM)
    sum2 = int(tensor2.cpu().item())

    ctx.record_result({"sum1": sum1, "sum2": sum2})


class _InitFunctionalMixin:
    def test_basic_init(self) -> None:
        """Test basic init works and rank/world_size are correct."""
        rows = self.spawn_backend_and_collect(_basic_init_worker)
        self.assert_all_ok(rows)
        expected_sum = sum(range(1, self.world_size + 1))
        for row in rows:
            self.assertEqual(row["sum"], expected_sum)

    def test_null_init(self) -> None:
        """Test init without pg_options (using defaults)."""
        rows = self.spawn_backend_and_collect(_null_init_worker)
        self.assert_all_ok(rows)
        expected_sum = sum(range(1, self.world_size + 1))
        for row in rows:
            self.assertEqual(row["sum"], expected_sum)

    def test_world_size_one(self) -> None:
        """Test a process group with world size 1 initializes and works."""
        rows = self.spawn_backend_and_collect(_basic_init_worker, world_size=1)
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["sum"], 1)

    def test_subgroup_create_destroy(self) -> None:
        """Test subgroup creation and destruction."""
        if self.world_size < 4:
            self.skipTest("subgroup test requires at least 4 ranks")

        rows = self.spawn_backend_and_collect(_subgroup_create_destroy_worker)
        self.assert_all_ok(rows)

        # Verify world sum is correct
        expected_world = self.world_size
        for row in rows:
            self.assertEqual(row["world_sum"], expected_world)

        # Verify subgroup sums
        even_ranks = list(range(0, self.world_size, 2))
        odd_ranks = list(range(1, self.world_size, 2))
        expected_even = sum(even_ranks)
        expected_odd = sum(odd_ranks)

        for row in rows:
            if row["rank"] in even_ranks:
                self.assertEqual(row["subgroup_sum"], expected_even)
            else:
                self.assertEqual(row["subgroup_sum"], expected_odd)

    def test_subgroup_recreate_after_destroy(self) -> None:
        """Test subgroups recreated with the ranks of a destroyed one."""
        rounds = 3
        rank_sum = sum(range(self.world_size))
        expected = [[rank_sum + self.world_size * r] for r in range(rounds)]
        for barrier_first in (True, False):
            with self.subTest(barrier_first=barrier_first):
                rows = self.spawn_backend_and_collect(
                    _subgroup_recreate_worker, rounds, barrier_first
                )
                self.assert_all_ok(rows)
                for row in rows:
                    self.assertEqual(row["sums"], expected, f"rank {row['rank']}")
                    self.assertEqual(row["failed_writes"], 0, f"rank {row['rank']}")

    def test_destroy_and_reinit(self) -> None:
        """Test destroy and re-init process group."""
        destroyed = mp.get_context("spawn").Barrier(self.world_size)
        rows = self.spawn_backend_and_collect(_destroy_and_reinit_worker, destroyed)
        self.assert_all_ok(rows)

        expected = sum(range(1, self.world_size + 1))
        for row in rows:
            self.assertEqual(row["sum1"], expected)
            self.assertEqual(row["sum2"], expected)


class TestMooncakePGInitFunctionalCPU(
    _InitFunctionalMixin, MooncakePGCPUBackendTestCase
):
    world_size = 4


class TestMooncakePGInitFunctionalCUDA(
    _InitFunctionalMixin, MooncakePGCUDABackendTestCase
):
    world_size = 4

    @classmethod
    def configure_for_cuda_device_count(cls, device_count: int) -> None:
        if device_count < 2:
            return
        if device_count >= 4:
            cls.world_size = 4
            return
        cls.world_size = 2


class TestMooncakePGInitFunctionalXPU(
    _InitFunctionalMixin, MooncakePGXPUBackendTestCase
):
    world_size = 2

    def test_tent_locates_xpu_memory(self) -> None:
        """PG names no XPU device when it registers memory with TENT.

        TENT finds the device from the pointer, in its own numbering of the
        GPUs, which can differ from PyTorch's; an "xpu:N" from PG would
        replace the device TENT found.
        """
        with preload_transfer_fault() as fault_library:
            rows = self.spawn_backend_and_collect(
                _device_memory_location_worker, str(fault_library)
            )
        self.assert_all_ok(rows)
        expected = sum(range(1, self.world_size + 1))
        for row in rows:
            self.assertEqual(row["sum"], expected)
            self.assertGreater(row["registrations"], 0, f"rank {row['rank']}")
            self.assertEqual(row["xpu_registrations"], 0, f"rank {row['rank']}")


if __name__ == "__main__":
    unittest.main()
