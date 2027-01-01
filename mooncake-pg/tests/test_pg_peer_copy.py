"""Same-host peer copies in the legacy GPU collective worker.

Every case needs at least two CUDA devices on one host.
"""

import ctypes
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path

import torch
import torch.distributed as dist
import torch.multiprocessing as mp
from mooncake import pg

from pg_test_utils import (
    ROCM_TORCH,
    MooncakePGCUDABackendTestCase,
    MooncakePGWorkerContext,
    native_stderr,
    temporary_env,
    wait_until,
)

NVLINK_COPY_ENV = "MOONCAKE_PG_NVLINK_COPY"
GPU_COLLECTIVE_BACKEND_ENV = "MOONCAKE_PG_PREFERRED_GPU_COLLECTIVE_BACKEND"
# Logged at INFO level once for every same-host peer a communicator maps.
PEER_COPY_LOG = "use peer copies"
# Logged once for every same-host peer whose receive buffers a communicator
# cannot map.
UNMAPPED_PEER_LOG = "Cannot map the collective receive buffer"
# Logged once for a same-host peer slot whose kept mappings reached the limit.
KEPT_LIMIT_LOG = "use Transfer Engine from now on"

# Each collective below moves more than one 16 MiB collective buffer per
# rank, so it is split into several chunks, and odd element counts leave a
# short, unaligned last chunk.
ALL_REDUCE_NUMEL = 5 * 1024 * 1024 + 3
PER_RANK_NUMEL = 2 * 1024 * 1024 + 401
INT8_NUMEL = 20 * 1024 * 1024 + 7

# The replacement cases give this in-group rank's slot to new processes.
REPLACED_RANK = 1
# 8000001 floats split into an even number of chunks (4, 6, 8) for 2, 3 and 4
# ranks; see _replacement_worker.
REPLACEMENT_NUMEL = 8_000_001
# The import failure case fails the imports of this rank.
UNMAPPING_RANK = 1


def _use_legacy_worker(policy: str | None) -> None:
    """Selects the legacy worker and the peer-copy policy; None leaves the
    policy at its default."""
    # Both are read when a communicator is created, before init_group().
    os.environ[GPU_COLLECTIVE_BACKEND_ENV] = "legacy"
    if policy is None:
        os.environ.pop(NVLINK_COPY_ENV, None)
    else:
        os.environ[NVLINK_COPY_ENV] = policy


def _pattern(numel: int, salt: int, dtype, device, modulus: int = 61):
    # Small integers keep sums exact in every tested dtype.
    values = torch.arange(numel, dtype=torch.int64, device=device)
    return ((values * 7 + salt) % modulus).to(dtype)


def _sum_patterns(numel, salts, dtype, device, modulus: int = 61):
    total = torch.zeros(numel, dtype=torch.int64, device=device)
    for salt in salts:
        total += _pattern(numel, salt, torch.int64, device, modulus)
    return total.to(dtype)


def _check(errors: list, name: str, actual, expected) -> None:
    actual = actual.cpu()
    expected = expected.cpu()
    if torch.equal(actual, expected):
        return
    mismatch = (actual != expected).nonzero()
    first = mismatch[0].tolist() if mismatch.numel() else "shape"
    errors.append(
        f"{name}: {mismatch.shape[0]} mismatches, first at {first} "
        f"(shape {tuple(actual.shape)})"
    )


def _routing_errors(ctx: MooncakePGWorkerContext) -> list:
    """Runs every legacy collective over several chunks with odd tails."""
    device = ctx.device
    rank = ctx.rank
    world_size = ctx.world_size
    root = world_size - 1
    ranks = range(world_size)
    errors = []

    for dtype, numel, modulus in (
        (torch.float32, ALL_REDUCE_NUMEL, 61),
        (torch.bfloat16, ALL_REDUCE_NUMEL, 61),
        # 65,537 int4 vectors exercise the aligned loop and its remainder.
        (torch.int8, 1024 * 1024 + 16, 31),
        (torch.int8, INT8_NUMEL, 31),
    ):
        tensor = _pattern(numel, rank, dtype, device, modulus)
        dist.all_reduce(tensor, op=dist.ReduceOp.SUM)
        _check(
            errors,
            f"all_reduce {dtype}",
            tensor,
            _sum_patterns(numel, ranks, dtype, device, modulus),
        )

    numel = PER_RANK_NUMEL
    dtype = torch.float32

    tensor = _pattern(numel, 100 + rank, dtype, device)
    dist.broadcast(tensor, src=root)
    _check(errors, "broadcast", tensor, _pattern(numel, 100 + root, dtype, device))

    gathered = torch.empty(world_size * numel, dtype=dtype, device=device)
    dist.all_gather_into_tensor(gathered, _pattern(numel, rank, dtype, device))
    _check(
        errors,
        "all_gather_into_tensor",
        gathered,
        torch.cat([_pattern(numel, peer, dtype, device) for peer in ranks]),
    )

    # Other values than above, so that a piece left from all_gather_into_tensor
    # in the receive buffer cannot pass.
    gathered_list = [torch.empty(numel, dtype=dtype, device=device) for _ in ranks]
    dist.all_gather(gathered_list, _pattern(numel, 500 + rank, dtype, device))
    _check(
        errors,
        "all_gather",
        torch.cat(gathered_list),
        torch.cat([_pattern(numel, 500 + peer, dtype, device) for peer in ranks]),
    )

    scattered = torch.empty(numel, dtype=dtype, device=device)
    dist.reduce_scatter_tensor(
        scattered,
        _pattern(world_size * numel, rank, dtype, device),
        op=dist.ReduceOp.SUM,
    )
    expected = _sum_patterns(world_size * numel, ranks, dtype, device)
    _check(
        errors,
        "reduce_scatter_tensor",
        scattered,
        expected[rank * numel : (rank + 1) * numel],
    )

    outputs = [torch.empty(numel, dtype=dtype, device=device) for _ in ranks]
    inputs = [
        _pattern(numel, rank * world_size + peer, dtype, device) for peer in ranks
    ]
    dist.all_to_all(outputs, inputs)
    _check(
        errors,
        "all_to_all",
        torch.cat(outputs),
        torch.cat(
            [_pattern(numel, peer * world_size + rank, dtype, device) for peer in ranks]
        ),
    )

    contribution = _pattern(numel, 200 + rank, dtype, device)
    if rank == root:
        gather_list = [torch.empty(numel, dtype=dtype, device=device) for _ in ranks]
        dist.gather(contribution, gather_list, dst=root)
        _check(
            errors,
            "gather",
            torch.cat(gather_list),
            torch.cat([_pattern(numel, 200 + peer, dtype, device) for peer in ranks]),
        )
    else:
        dist.gather(contribution, dst=root)

    received = torch.empty(numel, dtype=dtype, device=device)
    if rank == root:
        scatter_list = [_pattern(numel, 300 + peer, dtype, device) for peer in ranks]
        dist.scatter(received, scatter_list, src=root)
    else:
        dist.scatter(received, src=root)
    _check(errors, "scatter", received, _pattern(numel, 300 + rank, dtype, device))

    tensor = _pattern(numel, 400 + rank, dtype, device)
    dist.reduce(tensor, dst=root, op=dist.ReduceOp.SUM)
    if rank == root:
        _check(
            errors,
            "reduce",
            tensor,
            _sum_patterns(numel, [400 + peer for peer in ranks], dtype, device),
        )

    return errors


def _routing_worker(
    ctx: MooncakePGWorkerContext,
    policy: str | None,
    extra_slots: int,
) -> None:
    _use_legacy_worker(policy)
    # Count the mapped peers from the INFO log, so that a peer left unmapped
    # cannot pass for the peer-copy path. The log does not show that a copy ran,
    # so a fallback to Transfer Engine after mapping still passes.
    os.environ.pop("MC_LOG_DIR", None)
    os.environ["MC_LOG_LEVEL"] = "INFO"
    lines = []
    with native_stderr(lines):
        # Unassigned extension slots leave inactive in-group ranks after the
        # active ones and change the chunk geometry.
        ctx.init_group(max_group_size=ctx.world_size + extra_slots)
        errors = _routing_errors(ctx)
    ctx.record_result(
        {
            "errors": errors,
            "mapped_peers": sum(PEER_COPY_LOG in line for line in lines),
        }
    )


def _invalid_policy_worker(ctx: MooncakePGWorkerContext, policy: str) -> None:
    _use_legacy_worker(policy)
    try:
        ctx.init_group()
    except RuntimeError as error:
        ctx.record_result({"error": str(error)})
    else:
        ctx.record_result({"error": None})


def _all_gather_slices_worker(ctx: MooncakePGWorkerContext) -> None:
    """Alternate staged in-place and disjoint outputs across half reuse."""
    _use_legacy_worker("on")
    device = ctx.init_group()
    # Two 8 MiB chunks and a short tail. Rank 1's final output stride is
    # the full input size, while the tail in staging has a stride of 29.
    errors = []
    odd = 16 * 1024 * 1024 + 29
    # With the same odd pitch, align neither local slice, only rank 0,
    # then only rank 1 (3 + 29 is a multiple of 16).
    cases = ((24 * 1024 * 1024, 16), (odd, 1), (odd, 16), (odd, 3))
    for case, (n, guard) in enumerate(cases):
        storage = torch.empty(2 * n + 2 * guard, dtype=torch.int8, device=device)
        output = storage[guard:-guard]
        if output.data_ptr() % 16 != guard % 16:
            errors.append(f"unexpected output alignment for {n=} {guard=}")
        for in_place in (True, False):
            # Distinguish fresh data from the previous call's staged slice.
            salt = 4 * case + (0 if in_place else 2)
            parts = [_pattern(n, salt + rank, torch.int8, device) for rank in range(2)]
            storage.fill_(-1)
            source = parts[ctx.rank]
            if in_place:
                source = output.narrow(0, ctx.rank * n, n).copy_(source)
            dist.all_gather_into_tensor(output, source)
            name = f"all_gather {n=} {guard=} {in_place=}"
            _check(errors, name, output, torch.cat(parts))
            if (storage[:guard] != -1).any() or (storage[-guard:] != -1).any():
                errors.append(f"{name} wrote outside the output")
    ctx.record_result({"errors": errors})


def _back_to_back_worker(ctx: MooncakePGWorkerContext) -> None:
    """Consecutive multi-chunk collectives on one stream alternate task slots
    and buffer halves while earlier ones are still in flight."""
    _use_legacy_worker("auto")
    device = ctx.init_group()
    stream = torch.cuda.Stream(device=device)
    stream.wait_stream(torch.cuda.current_stream(device))
    tensors = []
    works = []
    with torch.cuda.stream(stream):
        for step in range(4):
            tensor = _pattern(
                ALL_REDUCE_NUMEL, step * 10 + ctx.rank, torch.float32, device
            )
            works.append(dist.all_reduce(tensor, async_op=True))
            tensors.append(tensor)
    for work in works:
        work.wait()
    errors = []
    for step, tensor in enumerate(tensors):
        _check(
            errors,
            f"all_reduce {step}",
            tensor,
            _sum_patterns(
                ALL_REDUCE_NUMEL,
                [step * 10 + peer for peer in range(ctx.world_size)],
                torch.float32,
                device,
            ),
        )
    ctx.record_result({"errors": errors})


def _default_stream_dependency_worker(
    ctx: MooncakePGWorkerContext, rank_zero_submitted
) -> None:
    """Issues a collective while the default stream waits for an earlier one.

    Rank 0 makes the legacy default stream wait for collective A, which cannot
    finish before the other ranks join it, and then issues collective B on
    another stream. The other ranks join only after B was issued on rank 0.
    If submitting B on the host worker synchronizes with the legacy default
    stream (as the TENT NVLink transport does through cudaStreamPerThread),
    rank 0 never returns from B and the case times out.
    """
    _use_legacy_worker("auto")
    device = ctx.init_group()
    stream_a = torch.cuda.Stream(device=device)
    stream_b = torch.cuda.Stream(device=device)

    submitted_in_time = True
    if ctx.rank != 0:
        submitted_in_time = rank_zero_submitted.wait(timeout=60.0)

    with torch.cuda.stream(stream_a):
        tensor_a = torch.full((4096,), ctx.rank + 1, dtype=torch.float32, device=device)
        work_a = dist.all_reduce(tensor_a, async_op=True)
    # The current stream is the legacy default stream.
    work_a.wait()

    with torch.cuda.stream(stream_b):
        tensor_b = torch.full(
            (4096,), (ctx.rank + 1) * 10, dtype=torch.float32, device=device
        )
        work_b = dist.all_reduce(tensor_b, async_op=True)
    if ctx.rank == 0:
        rank_zero_submitted.set()
    work_b.wait()

    # Pageable device-to-host copies on the default stream, as .cpu() and
    # .item() do in training loops.
    ctx.record_result(
        {
            "submitted_in_time": submitted_in_time,
            "values": [
                float(tensor_a.cpu()[0].item()),
                float(tensor_b.cpu()[-1].item()),
            ],
        }
    )


def _graph_worker(ctx: MooncakePGWorkerContext) -> None:
    """Replays a captured multi-chunk all_reduce with fresh inputs."""
    _use_legacy_worker("auto")
    device = ctx.init_group()
    # A replay reuses the receive-buffer halves fixed at capture. 8000001
    # floats split into an even number of chunks (4, 6, 8) for 2, 3 and 4
    # ranks, so back-to-back replays keep alternating halves and this case
    # does not wait for read counts; test_pg_half_reuse covers reused halves.
    numel = 8_000_001
    tensor = _pattern(numel, ctx.rank, torch.float32, device)

    stream = torch.cuda.Stream(device=device)
    stream.wait_stream(torch.cuda.current_stream(device))
    with torch.cuda.stream(stream):
        dist.all_reduce(tensor)  # Eager warm-up before capture.
    torch.cuda.current_stream(device).wait_stream(stream)
    torch.cuda.synchronize(device)

    graph = torch.cuda.CUDAGraph()
    with torch.cuda.graph(graph):
        dist.all_reduce(tensor)

    errors = []
    for step in range(3):
        salt = 1000 * (step + 1)
        tensor.copy_(_pattern(numel, salt + ctx.rank, torch.float32, device))
        graph.replay()
        torch.cuda.synchronize(device)
        _check(
            errors,
            f"replay {step}",
            tensor,
            _sum_patterns(
                numel,
                [salt + peer for peer in range(ctx.world_size)],
                torch.float32,
                device,
            ),
        )
    ctx.record_result({"errors": errors})


def _subgroup_lifecycle_worker(ctx: MooncakePGWorkerContext) -> None:
    """Creates and destroys communicators that map each other's buffers.

    A recreated communicator usually registers memory at the addresses that the
    destroyed one used, under new rkeys. With peer copies only its sync flags go
    through Transfer Engine, and a flag write with an old rkey fails with a remote
    access error. A retry that succeeds does not show in the collective's result.
    """
    _use_legacy_worker("auto")
    # Count failed writes from the Transfer Engine log on stderr.
    os.environ.pop("MC_LOG_DIR", None)
    device = ctx.init_group()
    ranks = list(range(ctx.world_size))
    errors = []
    lines = []
    with native_stderr(lines):
        for round_index in range(3):
            group = dist.new_group(ranks=ranks, backend=ctx.backend_name)
            tensor = _pattern(
                ALL_REDUCE_NUMEL, round_index + ctx.rank, torch.float32, device
            )
            dist.all_reduce(tensor, group=group)
            _check(
                errors,
                f"subgroup round {round_index}",
                tensor,
                _sum_patterns(
                    ALL_REDUCE_NUMEL,
                    [round_index + peer for peer in ranks],
                    torch.float32,
                    device,
                ),
            )
            torch.cuda.synchronize(device)
            dist.destroy_process_group(group)

        tensor = _pattern(ALL_REDUCE_NUMEL, 50 + ctx.rank, torch.float32, device)
        dist.all_reduce(tensor)
        _check(
            errors,
            "world after subgroups",
            tensor,
            _sum_patterns(
                ALL_REDUCE_NUMEL,
                [50 + peer for peer in ranks],
                torch.float32,
                device,
            ),
        )
    failed_writes = sum("remote access error" in line for line in lines)
    if failed_writes:
        errors.append(f"{failed_writes} writes failed with a remote access error")
    ctx.record_result({"errors": errors})


class _ReplacementCollectives:
    """An all_reduce and a reduce_scatter_tensor on fixed tensors, so that
    the same calls can be issued eagerly or captured."""

    def __init__(self, device, rank: int, world_size: int) -> None:
        self.device = device
        self.rank = rank
        self.world_size = world_size
        numel = REPLACEMENT_NUMEL
        self.reduced = torch.empty(numel, dtype=torch.float32, device=device)
        self.scatter_input = torch.empty(
            world_size * numel, dtype=torch.float32, device=device
        )
        self.scattered = torch.empty(numel, dtype=torch.float32, device=device)

    def fill(self, salt: int) -> None:
        numel = REPLACEMENT_NUMEL
        self.reduced.copy_(
            _pattern(numel, salt + self.rank, torch.float32, self.device)
        )
        self.scatter_input.copy_(
            _pattern(
                self.world_size * numel,
                salt + 50 + self.rank,
                torch.float32,
                self.device,
            )
        )

    def run(self) -> None:
        dist.all_reduce(self.reduced)
        dist.reduce_scatter_tensor(self.scattered, self.scatter_input)

    def check(self, errors: list, name: str, salt: int) -> None:
        numel = REPLACEMENT_NUMEL
        ranks = range(self.world_size)
        _check(
            errors,
            f"{name}: all_reduce",
            self.reduced,
            _sum_patterns(
                numel, [salt + peer for peer in ranks], torch.float32, self.device
            ),
        )
        expected = _sum_patterns(
            self.world_size * numel,
            [salt + 50 + peer for peer in ranks],
            torch.float32,
            self.device,
        )
        _check(
            errors,
            f"{name}: reduce_scatter_tensor",
            self.scattered,
            expected[self.rank * numel : (self.rank + 1) * numel],
        )


def _replacement_worker(ctx: MooncakePGWorkerContext, rank_one_exited) -> None:
    """Replays collectives captured before a same-host peer was replaced.

    Rank 1 leaves after the capture and a new process takes its slot. The new
    endpoint exports other receive buffers, so the survivors retire their
    mapping of rank 1. Their graphs hold copies resolved from the old mapping:
    a replay must skip rank 1, and the host worker must send rank 1's pieces
    through Transfer Engine, or the replacement misses them. The replacement
    issues the same collectives eagerly.

    A replay runs on the buffer halves fixed at capture, and after the
    admission the replacement's collectives start on half 0. The survivors
    capture on half 0, after collectives of an even number of chunks, so both
    use the same halves.
    """
    _use_legacy_worker("auto")
    # Count the mappings from the INFO log, as in _routing_worker.
    os.environ.pop("MC_LOG_DIR", None)
    os.environ["MC_LOG_LEVEL"] = "INFO"
    replacement = ctx.proc_rank == ctx.world_size
    rank = REPLACED_RANK if replacement else ctx.rank
    errors = []
    lines = []
    with native_stderr(lines):
        if replacement:
            if not rank_one_exited.wait(timeout=120.0):
                raise TimeoutError("timed out waiting for rank 1 to exit")
            device = ctx.init_group(rank=rank, is_extension=True)
            pg.join_group(ctx.get_backend())
            ops = _ReplacementCollectives(device, rank, ctx.world_size)
            ops.fill(200)
            ops.run()
        else:
            device = ctx.init_group()
            backend = ctx.get_backend()
            ops = _ReplacementCollectives(device, rank, ctx.world_size)
            ops.fill(0)
            stream = torch.cuda.Stream(device=device)
            stream.wait_stream(torch.cuda.current_stream(device))
            with torch.cuda.stream(stream):
                ops.run()  # Eager warm-up before capture.
            torch.cuda.current_stream(device).wait_stream(stream)
            torch.cuda.synchronize(device)
            ops.check(errors, "eager", 0)

            graph = torch.cuda.CUDAGraph()
            with torch.cuda.graph(graph):
                ops.run()
            ops.fill(100)
            graph.replay()
            torch.cuda.synchronize(device)
            ops.check(errors, "replay", 100)

            if rank == REPLACED_RANK:
                response = pg.deactivate_ranks(backend, [REPLACED_RANK])
                assert response.status == pg.ProposalStatus.Applied, (
                    "self-deactivation should apply, "
                    f"got {response.status}: {response.reject_reason}"
                )
                dist.destroy_process_group()
                ctx.record_result({"role": "removed", "errors": errors})
                return

            if not rank_one_exited.wait(timeout=120.0):
                raise TimeoutError("timed out waiting for rank 1 to exit")
            wait_until(
                lambda: pg.get_peer_state(backend, [REPLACED_RANK])[0],
                timeout_s=60.0,
                poll_interval_s=0.05,
                description=f"rank {rank} waiting for the replacement",
            )
            response = pg.activate_ranks(backend, [REPLACED_RANK])
            assert response.status == pg.ProposalStatus.Applied, (
                "activating the replacement should apply, "
                f"got {response.status}: {response.reject_reason}"
            )
            ops.fill(200)
            graph.replay()
        torch.cuda.synchronize(device)
        ops.check(errors, "replay after the replacement", 200)

        # Eager collectives resolve the peers again and map the replacement.
        ops.fill(300)
        ops.run()
        torch.cuda.synchronize(device)
        ops.check(errors, "eager after the replacement", 300)
    ctx.record_result(
        {
            "role": "replacement" if replacement else "survivor",
            "errors": errors,
            "mapped_peers": sum(PEER_COPY_LOG in line for line in lines),
            "mapped_replaced_rank": sum(
                f"rank {REPLACED_RANK} {PEER_COPY_LOG}" in line for line in lines
            ),
        }
    )


def _repeated_replacement_worker(ctx: MooncakePGWorkerContext, slot_freed) -> None:
    """Gives rank 1's slot to a new process twice.

    Each replacement retires the survivors' mapping of the process before, and
    the survivors keep it open. After two kept mappings of the slot, they map
    no further process in it: they send the last one's pieces through Transfer
    Engine, while it still stores into them through its own mappings.
    `slot_freed[i]` is set once the i-th process of the slot has exited.
    """
    _use_legacy_worker("auto")
    # Count the mappings from the INFO log, as in _routing_worker.
    os.environ.pop("MC_LOG_DIR", None)
    os.environ["MC_LOG_LEVEL"] = "INFO"
    if ctx.proc_rank == REPLACED_RANK:
        occupant = 0
    elif ctx.proc_rank >= ctx.world_size:
        occupant = ctx.proc_rank - ctx.world_size + 1
    else:
        occupant = None
    rank = REPLACED_RANK if occupant is not None else ctx.rank
    errors = []
    lines = []
    with native_stderr(lines):
        if occupant:
            if not slot_freed[occupant - 1].wait(timeout=240.0):
                raise TimeoutError("timed out waiting for the slot to be freed")
            device = ctx.init_group(rank=rank, is_extension=True)
            pg.join_group(ctx.get_backend())
        else:
            device = ctx.init_group()
        backend = ctx.get_backend()
        ops = _ReplacementCollectives(device, rank, ctx.world_size)
        for round_index in range(len(slot_freed) + 1):
            if occupant is not None and round_index != occupant:
                continue
            if occupant is None and round_index:
                if not slot_freed[round_index - 1].wait(timeout=120.0):
                    raise TimeoutError("timed out waiting for the slot to be freed")
                wait_until(
                    lambda: pg.get_peer_state(backend, [REPLACED_RANK])[0],
                    timeout_s=60.0,
                    poll_interval_s=0.05,
                    description=f"rank {rank} waiting for replacement {round_index}",
                )
                response = pg.activate_ranks(backend, [REPLACED_RANK])
                assert response.status == pg.ProposalStatus.Applied, (
                    "activating the replacement should apply, "
                    f"got {response.status}: {response.reject_reason}"
                )
            salt = 100 * round_index
            ops.fill(salt)
            ops.run()
            torch.cuda.synchronize(device)
            ops.check(errors, f"round {round_index}", salt)
        if occupant is not None and occupant < len(slot_freed):
            response = pg.deactivate_ranks(backend, [REPLACED_RANK])
            assert response.status == pg.ProposalStatus.Applied, (
                "self-deactivation should apply, "
                f"got {response.status}: {response.reject_reason}"
            )
            dist.destroy_process_group()
    ctx.record_result(
        {
            "role": "survivor" if occupant is None else "occupant",
            "errors": errors,
            "mapped_peers": sum(PEER_COPY_LOG in line for line in lines),
            "mapped_replaced_rank": sum(
                f"rank {REPLACED_RANK} {PEER_COPY_LOG}" in line for line in lines
            ),
            "kept_limit": sum(KEPT_LIMIT_LOG in line for line in lines),
            "unmapped_peers": sum(UNMAPPED_PEER_LOG in line for line in lines),
        }
    )


@contextmanager
def _preload_ipc_open_fault():
    """Builds the cudaIpcOpenMemHandle shim and preloads it into the workers
    spawned within this scope."""
    if not sys.platform.startswith("linux"):
        raise unittest.SkipTest("LD_PRELOAD fault injection requires Linux")
    source = Path(__file__).with_name("ipc_open_fault_preload.cpp")
    with tempfile.TemporaryDirectory(prefix="mooncake-pg-ipc-fault-") as temp_dir:
        library = Path(temp_dir) / "libmooncake_pg_ipc_fault.so"
        command = [
            os.environ.get("CXX", "c++"),
            "-std=c++17",
            "-O2",
            "-shared",
            "-fPIC",
            str(source),
            "-ldl",
            "-o",
            str(library),
        ]
        try:
            subprocess.run(command, check=True, capture_output=True, text=True)
        except OSError as error:
            raise unittest.SkipTest(
                f"the IPC open shim cannot invoke the compiler: {error}"
            ) from error
        except subprocess.CalledProcessError as error:
            reason = (error.stderr or "").strip()
            raise unittest.SkipTest(
                f"the IPC open shim cannot be built: {reason or error}"
            ) from error

        preload = [str(library)]
        if previous_preload := os.environ.get("LD_PRELOAD"):
            preload.append(previous_preload)
        with temporary_env({"LD_PRELOAD": os.pathsep.join(preload)}):
            yield str(library)


def _import_failure_worker(ctx: MooncakePGWorkerContext, fault_library: str) -> None:
    """Rank 1 cannot map the receive buffers of its peers, which still map its
    own. Its pieces of every chunk must go through Transfer Engine."""
    _use_legacy_worker("auto")
    fault = ctypes.CDLL(fault_library)
    fault.mooncakePgTestFailIpcOpens.argtypes = [ctypes.c_int]
    fault.mooncakePgTestFailIpcOpens.restype = None
    fault.mooncakePgTestGetFailedIpcOpenCount.argtypes = []
    fault.mooncakePgTestGetFailedIpcOpenCount.restype = ctypes.c_uint64
    # A communicator maps its peers when it is created.
    fault.mooncakePgTestFailIpcOpens(int(ctx.rank == UNMAPPING_RANK))
    # Count the mapped and unmapped peers from the log, as in _routing_worker.
    os.environ.pop("MC_LOG_DIR", None)
    os.environ["MC_LOG_LEVEL"] = "INFO"
    lines = []
    with native_stderr(lines):
        ctx.init_group()
        errors = _routing_errors(ctx)
    ctx.record_result(
        {
            "errors": errors,
            "mapped_peers": sum(PEER_COPY_LOG in line for line in lines),
            "unmapped_peers": sum(UNMAPPED_PEER_LOG in line for line in lines),
            "failed_opens": fault.mooncakePgTestGetFailedIpcOpenCount(),
        }
    )


def _copies_into(src: int, dst: int, nvlink_only: bool) -> bool:
    """Whether GPU `src` stores peer copies into GPU `dst`, as the backend's
    findCopyPeers() decides: peer access and, with `nvlink_only` (auto), native
    atomics, which it takes as NVLink."""
    if not torch.cuda.can_device_access_peer(src, dst):
        return False
    if not nvlink_only:
        return True
    # torch has loaded the CUDA runtime, so its soname resolves to that copy.
    cudart = ctypes.CDLL(f"libcudart.so.{torch.version.cuda.split('.')[0]}")
    native_atomic_supported = 3  # cudaDevP2PAttrNativeAtomicSupported
    native_atomics = ctypes.c_int()
    return (
        cudart.cudaDeviceGetP2PAttribute(
            ctypes.byref(native_atomics), native_atomic_supported, src, dst
        )
        == 0
        and native_atomics.value != 0
    )


def _copy_peer_counts(device_count: int, nvlink_only: bool) -> list[int]:
    """For each of the first `device_count` GPUs, how many of the others it
    stores peer copies into."""
    return [
        sum(
            _copies_into(src, dst, nvlink_only)
            for dst in range(device_count)
            if dst != src
        )
        for src in range(device_count)
    ]


def _all_pairs_have_nvlink(device_count: int) -> bool:
    """True when NVLink connects every pair of the first `device_count` GPUs."""
    return all(
        count == device_count - 1
        for count in _copy_peer_counts(device_count, nvlink_only=True)
    )


@unittest.skipIf(ROCM_TORCH, "same-host peer copies are CUDA-only")
class TestMooncakePGPeerCopyCUDA(MooncakePGCUDABackendTestCase):
    world_size = 2
    spawn_timeout_s = 180.0

    @classmethod
    def configure_for_cuda_device_count(cls, device_count: int) -> None:
        cls.world_size = min(max(device_count, 2), 4)

    def assert_no_errors(self, rows: list[dict]) -> None:
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["errors"], [], f"rank {row['rank']}")

    def assert_mapped_peers(self, rows: list[dict], expected: int) -> None:
        for row in rows:
            self.assertEqual(
                row["mapped_peers"],
                expected,
                f"rank {row['rank']} mapped an unexpected number of same-host "
                "peers; check its '[PG] Cannot ...' warnings",
            )

    def assert_copy_peers(self, rows: list[dict], nvlink_only: bool) -> None:
        expected = _copy_peer_counts(self.world_size, nvlink_only)
        for row in rows:
            self.assertEqual(
                row["mapped_peers"],
                expected[row["rank"]],
                f"rank {row['rank']} mapped an unexpected number of same-host "
                "peers; check its '[PG] Cannot ...' warnings",
            )

    def test_collective_routing_with_peer_copies(self) -> None:
        # The default policy, auto.
        rows = self.spawn_backend_and_collect(_routing_worker, None, 0)
        self.assert_no_errors(rows)
        self.assert_copy_peers(rows, nvlink_only=True)

    def test_collective_routing_with_peer_copies_on(self) -> None:
        rows = self.spawn_backend_and_collect(_routing_worker, "on", 0)
        self.assert_no_errors(rows)
        self.assert_copy_peers(rows, nvlink_only=False)

    def test_collective_routing_through_transfer_engine(self) -> None:
        # The fallback when peer copies are unavailable or disabled.
        rows = self.spawn_backend_and_collect(_routing_worker, "off", 0)
        self.assert_no_errors(rows)
        self.assert_mapped_peers(rows, 0)

    def test_invalid_policy_fails_group_creation(self) -> None:
        # A value of the old 0/1 switch, and an empty one. One rank only: a
        # rank that fails first ends the store and the Coordinator it hosts,
        # which others may still wait on, so they would fail with another
        # error.
        for policy in ("1", ""):
            rows = self.spawn_backend_and_collect(
                _invalid_policy_worker, policy, world_size=1
            )
            self.assert_all_ok(rows)
            for row in rows:
                self.assertIn(
                    "MOONCAKE_PG_NVLINK_COPY must be",
                    row["error"] or "",
                    f"rank {row['rank']} with {policy!r}",
                )

    def test_collective_routing_with_inactive_rank_slots(self) -> None:
        rows = self.spawn_backend_and_collect(_routing_worker, "auto", 2)
        self.assert_no_errors(rows)
        self.assert_copy_peers(rows, nvlink_only=True)

    def test_back_to_back_multichunk_collectives(self) -> None:
        self.assert_no_errors(self.spawn_backend_and_collect(_back_to_back_worker))

    def test_two_rank_all_gather_local_slice_and_tail(self) -> None:
        if _copy_peer_counts(2, nvlink_only=False) != [1, 1]:
            self.skipTest("requires bidirectional CUDA peer access")
        rows = self.spawn_backend_and_collect(_all_gather_slices_worker, world_size=2)
        self.assert_no_errors(rows)

    def test_collective_while_default_stream_waits(self) -> None:
        if not _all_pairs_have_nvlink(self.world_size):
            self.skipTest("peer copies need NVLink between all ranks")
        rank_zero_submitted = mp.get_context("spawn").Event()
        rows = self.spawn_backend_and_collect(
            _default_stream_dependency_worker, rank_zero_submitted
        )
        self.assert_all_ok(rows)
        world_sum = sum(range(1, self.world_size + 1))
        for row in rows:
            self.assertTrue(row["submitted_in_time"], f"rank {row['rank']}")
            self.assertEqual(row["values"], [world_sum, world_sum * 10])

    def test_graph_replay_with_peer_copies(self) -> None:
        self.assert_no_errors(self.spawn_backend_and_collect(_graph_worker))

    def test_subgroup_create_destroy_with_peer_copies(self) -> None:
        self.assert_no_errors(
            self.spawn_backend_and_collect(_subgroup_lifecycle_worker)
        )

    def test_graph_replay_after_peer_replacement(self) -> None:
        rank_one_exited = mp.get_context("spawn").Event()
        rows = self.spawn_backend_and_collect(
            _replacement_worker,
            rank_one_exited,
            nprocs=self.world_size + 1,
            # The old process cannot signal once its own teardown has run.
            process_exit_events={REPLACED_RANK: rank_one_exited},
        )
        self.assert_no_errors(rows)
        if not _all_pairs_have_nvlink(self.world_size):
            return
        for row in rows:
            if row["role"] == "survivor":
                # The old process of rank 1, then the replacement.
                self.assertEqual(row["mapped_replaced_rank"], 2, f"rank {row['rank']}")
            elif row["role"] == "replacement":
                self.assertEqual(row["mapped_peers"], self.world_size - 1)

    def test_peer_slot_unmapped_after_two_replacements(self) -> None:
        # Without NVLink nothing is mapped, so nothing could be kept.
        if not _all_pairs_have_nvlink(self.world_size):
            self.skipTest("peer copies need NVLink between all ranks")
        context = mp.get_context("spawn")
        slot_freed = (context.Event(), context.Event())
        rows = self.spawn_backend_and_collect(
            _repeated_replacement_worker,
            slot_freed,
            nprocs=self.world_size + 2,
            timeout_s=300.0,
            # The processes that leave cannot signal once their teardown has run.
            process_exit_events={
                REPLACED_RANK: slot_freed[0],
                self.world_size: slot_freed[1],
            },
        )
        self.assert_no_errors(rows)
        for row in rows:
            rank = row["rank"]
            self.assertEqual(row["unmapped_peers"], 0, f"rank {rank}")
            if row["role"] == "survivor":
                # The first two processes of rank 1, not the third.
                self.assertEqual(row["mapped_replaced_rank"], 2, f"rank {rank}")
                self.assertEqual(row["kept_limit"], 1, f"rank {rank}")
            else:
                self.assertEqual(
                    row["mapped_peers"], self.world_size - 1, f"rank {rank}"
                )
                self.assertEqual(row["kept_limit"], 0, f"rank {rank}")

    def test_collective_routing_after_failed_peer_import(self) -> None:
        # Without NVLink a rank imports nothing, so nothing could fail.
        if not _all_pairs_have_nvlink(self.world_size):
            self.skipTest("peer copies need NVLink between all ranks")
        with _preload_ipc_open_fault() as fault_library:
            rows = self.spawn_backend_and_collect(_import_failure_worker, fault_library)
        self.assert_no_errors(rows)
        for row in rows:
            rank = row["rank"]
            if rank == UNMAPPING_RANK:
                self.assertGreater(row["failed_opens"], 0, "no IPC open failed")
                # Once per peer, although every collective resolves the peers.
                self.assertEqual(row["unmapped_peers"], self.world_size - 1)
                self.assertEqual(row["mapped_peers"], 0)
            else:
                self.assertEqual(row["unmapped_peers"], 0, f"rank {rank}")
        self.assert_mapped_peers(
            [row for row in rows if row["rank"] != UNMAPPING_RANK],
            self.world_size - 1,
        )


if __name__ == "__main__":
    unittest.main()
