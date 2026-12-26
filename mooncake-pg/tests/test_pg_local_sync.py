"""Same-host sync flags in the CPU and legacy CUDA collective worker."""

import os
import sys
import unittest
from contextlib import nullcontext
from functools import reduce

import torch
import torch.distributed as dist
import torch.multiprocessing as mp
from mooncake import pg

from pg_test_utils import (
    MooncakePGCPUBackendTestCase,
    MooncakePGCUDABackendTestCase,
    MooncakePGWorkerContext,
    wait_until,
)
from transfer_fault_injection import TransferFault, preload_transfer_fault

LOCAL_SYNC_ENV = "MOONCAKE_PG_LOCAL_SYNC"
BUFFER_BYTES = 1 << 24


def _configure(ctx, policy: str | None) -> None:
    if policy == "mixed":
        policy = "off" if ctx.rank % 2 else "on"
    os.environ["MOONCAKE_PG_PREFERRED_GPU_COLLECTIVE_BACKEND"] = "legacy"
    os.environ.pop("MC_TCP_PROTO", None)
    if policy is None:
        os.environ.pop(LOCAL_SYNC_ENV, None)
    else:
        os.environ[LOCAL_SYNC_ENV] = policy
    torch.set_num_threads(1)


def _stream(device):
    if device.type == "cpu":
        return nullcontext()
    # A TCP payload copy may synchronize with the legacy default stream.
    stream = torch.cuda.Stream(device=device)
    stream.wait_stream(torch.cuda.current_stream(device))
    return torch.cuda.stream(stream)


def _check_collectives(ctx: MooncakePGWorkerContext, n: int, dtype, ops) -> None:
    rank, world = ctx.rank, ctx.world_size
    ramp = torch.arange(n, dtype=torch.int32, device=ctx.device)

    # Every rank and destination gets a different pattern. Products of four
    # consecutive values modulo five are at most 120, exact even in int8.
    def piece(sender, destination=0):
        return ((ramp + sender + 3 * destination) % 5 + 1).to(dtype)

    pieces = [piece(peer) for peer in range(world)]
    received = [torch.empty_like(pieces[rank]) for _ in pieces]
    dist.all_gather(received, pieces[rank])
    for peer in range(world):
        assert torch.equal(received[peer], pieces[peer]), f"gather {peer} {dtype} {n}"
    broadcast = pieces[rank].clone()
    dist.broadcast(broadcast, src=world - 1)
    assert torch.equal(broadcast, pieces[-1]), f"broadcast {dtype} {n}"

    # checkReduction does not accept CPU half or bfloat16 reductions.
    if ctx.device_type == "cpu" and dtype in (torch.float16, torch.bfloat16):
        return
    shards = torch.cat([piece(rank, peer) for peer in range(world)])
    for op, combine in ops:
        result = pieces[rank].clone()
        dist.all_reduce(result, op=op)
        assert torch.equal(result, reduce(combine, pieces)), f"reduce {op} {dtype} {n}"
        out = torch.empty_like(result)
        dist.reduce_scatter_tensor(out, shards, op=op)
        expected = reduce(combine, (piece(peer, rank) for peer in range(world)))
        assert torch.equal(out, expected), f"reduce_scatter {op} {dtype} {n}"


def _collectives_worker(ctx: MooncakePGWorkerContext, policy: str) -> None:
    _configure(ctx, policy)
    ops = [
        (dist.ReduceOp.SUM, torch.add),
        (dist.ReduceOp.MAX, torch.maximum),
        (dist.ReduceOp.MIN, torch.minimum),
        (dist.ReduceOp.PRODUCT, torch.mul),
    ]
    with _stream(ctx.init_group()):
        for dtype in (torch.float32, torch.bfloat16, torch.float16, torch.int64):
            _check_collectives(ctx, 257, dtype, ops)
        _check_collectives(ctx, 513, torch.int8, ops[:1])
        # Each rank's piece fills a half divided among the ranks, or spans
        # more than a whole buffer with an odd tail.
        for n in (0, BUFFER_BYTES // ctx.world_size // 4, BUFFER_BYTES // 4 + 3):
            _check_collectives(ctx, n, torch.float32, ops[:1])
    ctx.record_result({})


def _invalid_worker(ctx: MooncakePGWorkerContext) -> None:
    _configure(ctx, "invalid")
    try:
        ctx.init_group()
    except RuntimeError as error:
        ctx.record_result({"error": str(error)})
    else:
        ctx.record_result({"error": ""})


def _sum(rank, device, scale):
    # Single chunk, 4 KiB. The preload counts batches of 16-byte writes, so
    # neither the payload nor a tail can be mistaken for a sync flag.
    tensor = torch.full((1024,), (rank + 1) * scale, device=device, dtype=torch.float32)
    dist.all_reduce(tensor)
    return tensor


def _flag_worker(
    ctx: MooncakePGWorkerContext, library: str, policy: str | None
) -> None:
    _configure(ctx, policy)
    with _stream(ctx.init_group()):
        fault = TransferFault(library, local_rank=ctx.rank)
        dist.barrier()
        barrier_flags = fault.flag_batches
        fault.reset_transfer_counts()
        tensor = _sum(ctx.rank, ctx.device, 1)
        assert bool((tensor == sum(range(1, ctx.world_size + 1))).all())
        all_reduce_flags = fault.flag_batches
        fault.reset_transfer_counts()
        # Non-root rank 0 sends only flags. Fail the initial submission of
        # its residual batch to odd ranks, then allow the retry.
        reject = policy == "mixed" and ctx.world_size == 4 and ctx.rank == 0
        with fault.rejecting_writes(
            period=2, min_writes=2
        ) if reject else nullcontext():
            tensor.fill_(ctx.rank)
            dist.broadcast(tensor, src=1)
            assert bool((tensor == 1).all())
        if reject:
            assert fault.injected_count == 1
        ctx.record_result(
            {
                "barrier": barrier_flags,
                "all_reduce": all_reduce_flags,
                "broadcast": fault.flag_batches,
            }
        )


def _legacy_tcp_worker(ctx, library) -> None:
    _configure(ctx, "on")
    os.environ["MC_TCP_PROTO"] = "1"
    ctx.init_group()
    fault = TransferFault(library, local_rank=ctx.rank)
    dist.barrier()
    ctx.record_result({"flags": fault.flag_batches})


def _crash_worker(ctx, library, ready, exited, replace) -> None:
    """A non-root broadcast exchanges only flags, even after the root dies."""
    _configure(ctx, "on")
    pg.set_collective_timeout_us(2_000_000)
    replacement = ctx.proc_rank == 2
    rank = 1 if replacement else ctx.rank
    if replacement and not replace.wait(timeout=60):
        raise TimeoutError("survivor did not detect the crash")
    with _stream(ctx.init_group(rank=rank, is_extension=replacement)):
        fault = TransferFault(library, local_rank=rank)
        backend = ctx.get_backend()
        if replacement:
            pg.join_group(backend)
        else:
            baseline = _sum(rank, ctx.device, 1)
            assert bool((baseline == 3).all())
            fault.reset_transfer_counts()
            dist.barrier()
            assert fault.flag_batches == 0
            ready.wait(timeout=30)
            if rank == 1:
                ctx.record_result({"role": "dead"})
                os._exit(0)
            if not exited.wait(timeout=30):
                raise TimeoutError("rank 1 did not exit")
            tensor = torch.zeros(1024, device=ctx.device)
            work = dist.broadcast(tensor, src=1, async_op=True)
            work.wait()
            assert not pg.get_local_success(work)
            assert pg.get_failed_ranks_hint(work).cpu().tolist() == [0, 1]
            assert pg.get_active_ranks(backend).cpu().tolist() == [1, 0]
            replace.set()
            wait_until(
                lambda: pg.get_peer_state(backend, [1])[0],
                timeout_s=60,
                description="waiting for replacement rank 1",
            )
            response = pg.activate_ranks(backend, [1])
            assert response.status == pg.ProposalStatus.Applied, response.reject_reason

        # A barrier has no payload or self-copy exemption. Rejecting its
        # first full batch proves that *every* route was retired, even self.
        with fault.rejecting_writes(period=2, min_writes=ctx.world_size):
            dist.barrier()
            ctx.synchronize()
        assert fault.injected_count == 1
        fault.reset_transfer_counts()
        # Admission restarts both halves and both flag sets.
        for scale in range(2, 6):
            result = _sum(rank, ctx.device, scale)
            assert bool((result == 3 * scale).all())
        ctx.record_result({"flags": fault.flag_batches})


def _slow_cpu_worker(ctx, library) -> None:
    # Rank 1 sends local flags to ranks 0 and 2. Its residual TE flag reaches
    # rank 3 immediately, but the delayed completion holds up rank 1's read.
    _configure(ctx, "off" if ctx.rank == 3 else "on")
    device = ctx.init_group()
    fault = TransferFault(library, local_rank=ctx.rank)
    for scale in (1, 2):
        baseline = _sum(ctx.rank, device, scale)
        assert bool((baseline == 10 * scale).all())
    tensors = [
        torch.full((1024,), float((ctx.rank + 1) * scale)) for scale in (3, 4, 5)
    ]
    fault.reset_transfer_counts()
    if ctx.rank == 1:
        fault.delay_flag_completion(0.5)
    a = dist.all_reduce(tensors[0], async_op=True)
    b = dist.all_reduce(tensors[1], async_op=True)
    a.wait()
    c = dist.all_reduce(tensors[2], async_op=True)
    b.wait()
    c.wait()
    fault.delay_flag_completion(0)
    counts = {"held": fault.held_flag_batches, "reads": fault.count_reads}
    dist.barrier()
    for scale, tensor in enumerate(tensors, 3):
        assert bool((tensor == 10 * scale).all())
    ctx.record_result(counts)


def _admission_worker(ctx, library, ready, issued) -> None:
    """Rank 3 returns while rank 1 still needs rank 0's local flag for X."""
    _configure(ctx, "off" if ctx.rank == 2 else "on")
    with _stream(ctx.init_group()):
        backend = ctx.get_backend()
        fault = TransferFault(library, local_rank=ctx.rank)
        # X is the second run of half 0. The first run after admission also
        # uses half 0, but a different flag set.
        for scale in (1, 2):
            baseline = _sum(ctx.rank, ctx.device, scale)
            assert bool((baseline == 10 * scale).all())
        ready.wait(timeout=30)
        if ctx.rank == 3:
            response = pg.deactivate_ranks(backend, [3])
            assert response.status == pg.ProposalStatus.Applied, response.reject_reason
            pg.join_group(backend)
        else:
            wait_until(
                lambda: pg.get_active_ranks(backend).cpu().tolist() == [1, 1, 1, 0],
                description="waiting for rank 3 to leave",
            )
            if ctx.rank == 1:
                fault.delay_flag_completion(5)
            x = _sum(ctx.rank, ctx.device, 3)
            if ctx.rank != 1:
                torch.cuda.current_stream(ctx.device).synchronize()
            issued.wait(timeout=30)
            fault.delay_flag_completion(0)
            wait_until(
                lambda: pg.get_peer_state(backend, [3])[0],
                description="waiting for rank 3 to rejoin",
            )
            response = pg.activate_ranks(backend, [3])
            assert response.status == pg.ProposalStatus.Applied, response.reject_reason

        held = fault.held_flag_batches
        fault.reset_transfer_counts()
        result = _sum(ctx.rank, ctx.device, 4)
        assert bool((result == 40).all())
        if ctx.rank != 3:
            assert bool((x == 18).all())
        ctx.record_result({"held": held, "reads": fault.count_reads})


def _graph_worker(ctx: MooncakePGWorkerContext, captured) -> None:
    _configure(ctx, "on")
    with _stream(ctx.init_group()):
        stream = torch.cuda.current_stream(ctx.device)
        # Both captures reuse the same half on consecutive replays.
        for n in (1024, BUFFER_BYTES // 4 + 3):
            tensor = torch.ones(n, device=ctx.device)
            dist.all_reduce(tensor)
            stream.synchronize()
            graph = torch.cuda.CUDAGraph()
            with torch.cuda.graph(graph, stream=stream):
                dist.all_reduce(tensor)
            # A faster rank must not send a TCP payload to a peer whose
            # CUDA context is still capturing.
            captured.wait(timeout=30)
            for scale in range(2, 8):
                tensor.fill_(scale * (ctx.rank + 1))
                graph.replay()
                expected = scale * sum(range(1, ctx.world_size + 1))
                assert bool((tensor == expected).all()), f"replay {scale} of {n}"
    ctx.record_result({})


class _LocalSyncMixin:
    world_size = 2
    spawn_timeout_s = 150.0

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        if not sys.platform.startswith("linux"):
            raise unittest.SkipTest("local synchronization requires Linux")

    def _spawn(self, worker, *args, world=2, **kwargs):
        if self.device_type == "cuda" and torch.cuda.device_count() < world:
            self.skipTest(f"needs {world} CUDA devices")
        rows = self.spawn_backend_and_collect(worker, *args, world_size=world, **kwargs)
        self.assert_all_ok(rows)
        return rows

    def test_collectives(self):
        for world in (2, 4):
            for policy in ("off", "on", "mixed"):
                with self.subTest(world=world, policy=policy):
                    self._spawn(_collectives_worker, policy, world=world)

    def test_invalid_policy(self):
        rows = self._spawn(_invalid_worker, world=1)
        self.assertIn(LOCAL_SYNC_ENV, rows[0]["error"])

    def test_transfer_engine_flag_batches(self):
        with preload_transfer_fault() as library:
            rows = self._spawn(_flag_worker, str(library), None)
            self.assertEqual([r["barrier"] for r in rows], [1, 1])
            self.assertEqual([r["all_reduce"] for r in rows], [1, 1])
            self.assertEqual([r["broadcast"] for r in rows], [1, 1])
            for world in (2, 4):
                for policy in ("off", "on", "mixed"):
                    with self.subTest(world=world, policy=policy):
                        rows = self._spawn(
                            _flag_worker, str(library), policy, world=world
                        )
                        if policy == "on":
                            # Payload-free runs always use the local inbox.
                            # Data-bearing runs keep TE flags on RDMA when data
                            # did not use peer copies.
                            self.assertEqual([r["barrier"] for r in rows], [0] * world)
                            self.assertEqual(
                                [r["broadcast"] for i, r in enumerate(rows) if i != 1],
                                [0] * (world - 1),
                            )
                            data_flag = rows[1]["broadcast"]
                            self.assertIn(data_flag, (0, 1))
                            self.assertEqual(
                                [r["all_reduce"] for r in rows], [data_flag] * world
                            )
                        else:
                            self.assertEqual([r["barrier"] for r in rows], [1] * world)
                            self.assertEqual(
                                [r["all_reduce"] for r in rows], [1] * world
                            )
                            self.assertEqual(
                                [r["broadcast"] for r in rows], [1] * world
                            )

    def test_crash_and_replacement(self):
        spawn = mp.get_context("spawn")
        exited = spawn.Event()
        with preload_transfer_fault() as library:
            rows = self._spawn(
                _crash_worker,
                str(library),
                spawn.Barrier(2),
                exited,
                spawn.Event(),
                nprocs=3,
                process_exit_events={1: exited},
            )
        self.assertEqual(rows[1]["role"], "dead")
        self.assertEqual([rows[i]["flags"] for i in (0, 2)], [4, 4])


class TestPGLocalSyncCPU(_LocalSyncMixin, MooncakePGCPUBackendTestCase):
    def test_legacy_tcp_keeps_transfer_engine_flags(self):
        with preload_transfer_fault() as library:
            rows = self._spawn(_legacy_tcp_worker, str(library))
        self.assertEqual([r["flags"] for r in rows], [1, 1])

    def test_slow_receiver(self):
        with preload_transfer_fault() as library:
            rows = self._spawn(_slow_cpu_worker, str(library), world=4)
        self.assertGreater(rows[1]["held"], 0)
        self.assertGreater(rows[0]["reads"], 0)


class TestPGLocalSyncCUDA(_LocalSyncMixin, MooncakePGCUDABackendTestCase):
    def test_graph_replay(self):
        spawn = mp.get_context("spawn")
        for world in (2, 4):
            with self.subTest(world=world):
                self._spawn(_graph_worker, spawn.Barrier(world), world=world)

    def test_admission_during_slow_read(self):
        spawn = mp.get_context("spawn")
        with preload_transfer_fault() as library:
            rows = self._spawn(
                _admission_worker,
                str(library),
                spawn.Barrier(4),
                spawn.Barrier(3),
                world=4,
            )
        self.assertGreater(rows[1]["held"], 0)
        self.assertGreater(rows[0]["reads"], 0)
        self.assertGreater(rows[3]["reads"], 0)


if __name__ == "__main__":
    unittest.main()
