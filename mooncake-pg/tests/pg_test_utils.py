import os
import signal
import socket
import sys
import tempfile
import time
import unittest
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Sequence

import torch
import torch.distributed as dist
import torch.multiprocessing as mp
from mooncake import pg

DEVICE_FILTER_ENV_VAR = "MOONCAKE_PGTEST_DEVICE_FILTERS"
MIN_SPAWN_TIMEOUT_ENV_VAR = "MOONCAKE_PGTEST_MIN_SPAWN_TIMEOUT_S"
MASTER_ADDR_ENV_VAR = "MOONCAKE_PGTEST_MASTER_ADDR"
MASTER_PORT_ENV_VAR = "MOONCAKE_PGTEST_MASTER_PORT"
DEFAULT_MASTER_ADDR = "127.0.0.1"
DEFAULT_WAIT_TIMEOUT_S = 30.0
DEFAULT_SPAWN_TIMEOUT_S = 30.0
ROCM_TORCH = bool(getattr(torch.version, "hip", None))

# Mooncake PG on ROCm requires the host transport; spawned ranks inherit it.
if ROCM_TORCH:
    os.environ.setdefault("MC_HIP_HOST_TRANSPORT", "1")


def parse_device_filters(raw: str | None) -> list[str] | None:
    if raw is None:
        return None
    filters = [item.strip() for item in raw.split(",") if item.strip()]
    return filters or None


def resolve_device_filters(
    device_filters: Sequence[str] | None = None,
) -> list[str] | None:
    if device_filters is not None:
        resolved = [item.strip() for item in device_filters if item.strip()]
        return resolved or None
    return parse_device_filters(os.getenv(DEVICE_FILTER_ENV_VAR))


def configure_mooncake_device_filter(
    device_filters: Sequence[str] | None = None,
) -> list[str] | None:
    resolved = resolve_device_filters(device_filters)
    if resolved is not None:
        pg.set_device_filter(resolved)
    return resolved


def resolve_env_value(env_var: str, default: str) -> str:
    value = os.getenv(env_var)
    if value:
        return value
    return default


def resolve_spawn_timeout(timeout_s: float) -> float:
    """Apply an optional lower bound to a multiprocessing test timeout."""
    raw = os.getenv(MIN_SPAWN_TIMEOUT_ENV_VAR)
    if not raw:
        return timeout_s
    try:
        minimum_timeout_s = float(raw)
    except ValueError as exc:
        raise ValueError(
            f"{MIN_SPAWN_TIMEOUT_ENV_VAR} must be a positive number, got {raw!r}"
        ) from exc
    if minimum_timeout_s <= 0:
        raise ValueError(f"{MIN_SPAWN_TIMEOUT_ENV_VAR} must be positive, got {raw!r}")
    return max(timeout_s, minimum_timeout_s)


def find_free_local_port() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((DEFAULT_MASTER_ADDR, 0))
        return str(sock.getsockname()[1])


@contextmanager
def temporary_env(updates: dict[str, str]):
    previous = {key: os.environ.get(key) for key in updates}
    os.environ.update(updates)
    try:
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value


@contextmanager
def native_stderr(lines: list):
    """Collects what native code writes to stderr and echoes it afterwards.

    Mooncake logs go to stderr unless MC_LOG_DIR is set. A worker killed
    before the block ends, for example by a spawn timeout, loses the output.
    """
    sys.stderr.flush()
    saved_fd = os.dup(2)
    with tempfile.TemporaryFile() as sink:
        os.dup2(sink.fileno(), 2)
        try:
            yield
        finally:
            os.dup2(saved_fd, 2)
            os.close(saved_fd)
            sink.seek(0)
            output = sink.read()
            os.write(2, output)
            lines.extend(output.decode(errors="replace").splitlines())


def musa_runtime_available(min_devices: int = 1) -> bool:
    if not hasattr(torch, "musa") or not torch.musa.is_available():
        return False
    return torch.musa.device_count() >= min_devices


def cuda_runtime_available(min_devices: int = 1) -> bool:
    if not torch.cuda.is_available():
        return False
    return torch.cuda.device_count() >= min_devices


def xpu_runtime_available(min_devices: int = 1) -> bool:
    if not hasattr(torch, "xpu") or not torch.xpu.is_available():
        return False
    return torch.xpu.device_count() >= min_devices


def require_test_device(rank: int, device_type: str) -> torch.device:
    if device_type == "xpu":
        device_count = torch.xpu.device_count()
        if rank >= device_count:
            raise RuntimeError(
                f"rank {rank} requires a dedicated XPU device but only {device_count} are visible"
            )
        torch.xpu.set_device(rank)
        return torch.device("xpu", rank)
    if device_type == "musa":
        device_count = torch.musa.device_count()
        if device_count <= 0:
            raise RuntimeError(
                "MUSA backend requested but no MUSA devices are available"
            )
        if rank >= device_count:
            raise RuntimeError(
                f"rank {rank} requires a dedicated MUSA device but only {device_count} are visible"
            )
        torch.musa.set_device(rank)
        return torch.device("musa", rank)
    if device_type == "cuda":
        device_count = torch.cuda.device_count()
        if device_count <= 0:
            raise RuntimeError(
                "CUDA backend requested but no CUDA devices are available"
            )
        if rank >= device_count:
            raise RuntimeError(
                f"rank {rank} requires a dedicated CUDA device but only {device_count} are visible"
            )
        torch.cuda.set_device(rank)
        return torch.device("cuda", rank)
    if device_type != "cpu":
        raise ValueError(f"unsupported device_type: {device_type}")
    return torch.device("cpu")


def mooncake_backend_options(
    max_group_size: int,
    *,
    is_extension: bool = False,
    auto_deactivate_on_failure: bool = True,
    auto_sync_on_failure: bool = True,
) -> pg.MooncakeBackendOptions:
    return pg.MooncakeBackendOptions(
        int(max_group_size),
        bool(is_extension),
        bool(auto_deactivate_on_failure),
        bool(auto_sync_on_failure),
    )


def init_mooncake_group(
    rank: int,
    world_size: int,
    *,
    backend_name: str,
    device_type: str,
    device_filters: Sequence[str] | None = None,
    use_pg_options: bool = True,
    max_group_size: int | None = None,
    is_extension: bool = False,
    auto_deactivate_on_failure: bool = True,
    auto_sync_on_failure: bool = True,
) -> torch.device:
    device = require_test_device(rank, device_type)
    configure_mooncake_device_filter(device_filters)
    kwargs = {
        "backend": backend_name,
        "rank": rank,
        "world_size": world_size,
    }
    if use_pg_options:
        kwargs["pg_options"] = mooncake_backend_options(
            max_group_size if max_group_size is not None else world_size,
            is_extension=is_extension,
            auto_deactivate_on_failure=auto_deactivate_on_failure,
            auto_sync_on_failure=auto_sync_on_failure,
        )
    dist.init_process_group(**kwargs)
    return device


def get_mooncake_backend(group=None, device_type: str = "cpu"):
    if group is None:
        group = dist.group.WORLD
    return group


@dataclass(slots=True)
class MooncakePGWorkerContext:
    proc_rank: int
    world_size: int
    result_map: object
    device_filters: Sequence[str] | None
    backend_name: str
    device_type: str
    _device: torch.device | None = None

    @property
    def rank(self) -> int:
        return self.proc_rank

    @property
    def device(self) -> torch.device:
        if self._device is None:
            raise RuntimeError("worker device is unavailable before init_group()")
        return self._device

    def init_group(
        self,
        *,
        rank: int | None = None,
        world_size: int | None = None,
        device_filters: Sequence[str] | None = None,
        use_pg_options: bool = True,
        max_group_size: int | None = None,
        is_extension: bool = False,
        auto_deactivate_on_failure: bool = True,
        auto_sync_on_failure: bool = True,
    ) -> torch.device:
        self._device = init_mooncake_group(
            self.proc_rank if rank is None else rank,
            self.world_size if world_size is None else world_size,
            backend_name=self.backend_name,
            device_type=self.device_type,
            device_filters=self.device_filters
            if device_filters is None
            else device_filters,
            use_pg_options=use_pg_options,
            max_group_size=max_group_size,
            is_extension=is_extension,
            auto_deactivate_on_failure=auto_deactivate_on_failure,
            auto_sync_on_failure=auto_sync_on_failure,
        )
        return self._device

    def get_backend(self, group=None):
        return get_mooncake_backend(group=group, device_type=self.device_type)

    def record_result(self, payload: dict) -> None:
        record_rank_result(
            self.result_map,
            self.proc_rank,
            {"ok": True, "rank": self.proc_rank, **payload},
        )

    def record_error(self, exc: Exception) -> None:
        record_rank_error(self.result_map, self.proc_rank, exc)

    def synchronize(self) -> None:
        if self.device_type == "cuda" and self._device is not None:
            torch.cuda.synchronize(self._device)
        if self.device_type == "xpu" and self._device is not None:
            torch.xpu.synchronize(self._device)


def destroy_process_groups(*groups) -> None:
    for group in reversed([item for item in groups if item is not None]):
        try:
            dist.destroy_process_group(group)
        except Exception:
            pass
    if dist.is_available() and dist.is_initialized():
        try:
            dist.destroy_process_group()
        except Exception:
            pass


def record_rank_result(result_map, rank: int, payload: dict) -> None:
    result_map[rank] = payload


def record_rank_error(result_map, rank: int, exc: Exception) -> None:
    record_rank_result(
        result_map,
        rank,
        {
            "ok": False,
            "rank": rank,
            "error_type": type(exc).__name__,
            "error": str(exc),
        },
    )


def collect_rank_results(result_map, count: int) -> list[dict]:
    results = []
    for rank in range(count):
        if rank in result_map:
            results.append(result_map[rank])
        else:
            results.append(
                {
                    "ok": False,
                    "rank": rank,
                    "error_type": "MissingResult",
                    "error": f"Rank {rank} did not report a result (process may have crashed or timed out)",
                }
            )
    return results


def finalize_worker_results(result_map, count: int, *groups) -> None:
    # Clean up process groups; result collection and timeouts are handled by the parent process.
    destroy_process_groups(*groups)


def _run_worker_with_finalizer(
    rank: int,
    world_size: int,
    result_map,
    device_filters,
    worker,
    args: tuple,
) -> None:
    try:
        worker(rank, world_size, result_map, device_filters, *args)
    except Exception as exc:  # noqa: BLE001
        record_rank_error(result_map, rank, exc)
    finally:
        finalize_worker_results(result_map, world_size)


def _run_backend_worker_with_finalizer(
    rank: int,
    world_size: int,
    result_map,
    device_filters,
    result_count: int,
    backend_name: str,
    device_type: str,
    worker,
    args: tuple,
) -> None:
    ctx = MooncakePGWorkerContext(
        proc_rank=rank,
        world_size=world_size,
        result_map=result_map,
        device_filters=device_filters,
        backend_name=backend_name,
        device_type=device_type,
    )
    try:
        worker(ctx, *args)
    except Exception as exc:  # noqa: BLE001
        record_rank_error(result_map, rank, exc)
    finally:
        finalize_worker_results(result_map, result_count)


def wait_until(
    predicate,
    *,
    timeout_s: float = DEFAULT_WAIT_TIMEOUT_S,
    poll_interval_s: float = 0.05,
    description: str = "condition",
):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(poll_interval_s)
    raise TimeoutError(f"timed out waiting for {description}")


def _describe_signal(signum: int) -> str:
    """Return a human-readable description for a signal number."""
    names = {
        signal.SIGSEGV: "SIGSEGV (segmentation fault)",
        signal.SIGABRT: "SIGABRT (abort)",
        signal.SIGBUS: "SIGBUS (bus error)",
        signal.SIGFPE: "SIGFPE (floating-point exception)",
        signal.SIGILL: "SIGILL (illegal instruction)",
        signal.SIGTERM: "SIGTERM (terminated)",
        signal.SIGKILL: "SIGKILL (killed)",
        signal.SIGQUIT: "SIGQUIT (quit)",
    }
    return names.get(signum, f"signal {signum}")


def _capture_signal_deaths(ctx, result_map) -> None:
    """Inspect process exit codes and record any signal-killed processes.

    A negative exit code N means the process was killed by signal -N.
    We only record a signal death when the worker did NOT already report
    a result — otherwise we would overwrite a more specific error (e.g., an
    AssertionError from a survivor) that happened before the crash.
    """
    for rank_idx, process in enumerate(ctx.processes):
        exitcode = process.exitcode
        if exitcode is not None and exitcode < 0:
            # Only fill in missing results; don't overwrite existing ones
            if rank_idx in result_map:
                continue
            signum = -exitcode
            description = _describe_signal(signum)
            record_rank_error(
                result_map,
                rank_idx,
                RuntimeError(
                    f"Rank {rank_idx} was killed by {description}. "
                    f"This usually indicates a native crash (segfault, abort, etc.). "
                    f"Check core dumps (ulimit -c) or run under a debugger."
                ),
            )


def wait_for_spawn_context(
    ctx,
    timeout_s: float,
    result_map=None,
    process_exit_events: dict[int, object] | None = None,
) -> None:
    """Wait for spawn context with timeout; force kill if hung.

    When *result_map* is provided, process exit codes are inspected and
    any signal-killed ranks are recorded in the map before returning.
    """
    deadline = time.monotonic() + timeout_s

    def publish_process_exits() -> None:
        if process_exit_events is None:
            return
        for rank, event in process_exit_events.items():
            if not ctx.processes[rank].is_alive():
                event.set()

    # Phase 1: Normal wait
    while time.monotonic() < deadline:
        publish_process_exits()
        if not any(p.is_alive() for p in ctx.processes):
            # All processes exited (success or failure)
            if result_map is not None:
                _capture_signal_deaths(ctx, result_map)
            return
        time.sleep(0.1)

    # Phase 2: Timeout - try graceful termination
    for process in ctx.processes:
        if process.is_alive():
            try:
                process.terminate()
            except Exception:
                pass

    # Phase 3: Wait for terminations with hard timeout
    term_deadline = time.monotonic() + 5.0
    while time.monotonic() < term_deadline:
        if not any(p.is_alive() for p in ctx.processes):
            break
        time.sleep(0.1)

    # Phase 4: SIGKILL any survivors
    for process in ctx.processes:
        if process.is_alive():
            try:
                os.kill(process.pid, signal.SIGKILL)
            except Exception:
                pass

    # Phase 5: Final wait (don't block forever)
    final_deadline = time.monotonic() + 3.0
    while time.monotonic() < final_deadline:
        if not any(p.is_alive() for p in ctx.processes):
            break
        time.sleep(0.1)

    if result_map is not None:
        _capture_signal_deaths(ctx, result_map)

    raise AssertionError(f"Spawn timed out after {timeout_s} seconds")


def spawn_and_collect(
    worker,
    world_size: int,
    *args,
    device_filters: Sequence[str] | None = None,
    nprocs: int | None = None,
    timeout_s: float | None = None,
) -> list[dict]:
    resolved_filters = resolve_device_filters(device_filters)
    master_addr = resolve_env_value(MASTER_ADDR_ENV_VAR, DEFAULT_MASTER_ADDR)
    default_master_port = find_free_local_port()
    master_port = resolve_env_value(MASTER_PORT_ENV_VAR, default_master_port)
    actual_nprocs = world_size if nprocs is None else nprocs
    spawn_ctx = mp.get_context("spawn")

    with spawn_ctx.Manager() as manager:
        result_map = manager.dict()

        with temporary_env(
            {
                "MASTER_ADDR": master_addr,
                "MASTER_PORT": master_port,
            }
        ):
            spawn_args = (
                world_size,
                result_map,
                resolved_filters,
                worker,
                args,
            )
            if timeout_s is None:
                mp.spawn(
                    _run_worker_with_finalizer,
                    args=spawn_args,
                    nprocs=actual_nprocs,
                    join=True,
                )
            else:
                ctx = mp.spawn(
                    _run_worker_with_finalizer,
                    args=spawn_args,
                    nprocs=actual_nprocs,
                    join=False,
                )
                wait_for_spawn_context(
                    ctx, resolve_spawn_timeout(timeout_s), result_map=result_map
                )

        return collect_rank_results(result_map, actual_nprocs)


class MultiProcessTestCase(unittest.TestCase):
    world_size = 4
    device_filters = None
    spawn_timeout_s = DEFAULT_SPAWN_TIMEOUT_S

    def spawn_and_collect(
        self,
        worker,
        *args,
        device_filters=None,
        nprocs: int | None = None,
        timeout_s: float | None = None,
    ) -> list[dict]:
        resolved_filters = (
            self.device_filters if device_filters is None else device_filters
        )
        return spawn_and_collect(
            worker,
            self.world_size,
            *args,
            device_filters=resolved_filters,
            nprocs=nprocs,
            timeout_s=self.spawn_timeout_s if timeout_s is None else timeout_s,
        )

    def assert_all_ok(self, rows: list[dict]) -> None:
        failures: list[str] = []
        for row in rows:
            if row.get("ok", False):
                continue
            rank = row.get("rank", "?")
            error_type = row.get("error_type", "UnknownError")
            error_msg = row.get("error", "")
            failures.append(
                f"  rank {rank}: {error_type}"
                + (f" -- {error_msg}" if error_msg else "")
            )

        if not failures:
            return

        succeeded_ranks = sorted(r.get("rank", "?") for r in rows if r.get("ok", False))
        failed_ranks = sorted(
            r.get("rank", "?") for r in rows if not r.get("ok", False)
        )

        report = (
            [
                f"\n{'='*60}",
                f"RANK ERROR REPORT ({len(failures)} failure(s))",
                f"{'='*60}",
                f"Succeeded ranks: {succeeded_ranks or '(none)'}",
                f"Failed ranks: {failed_ranks or '(none)'}",
                f"{'-'*60}",
                "Failures:",
            ]
            + failures
            + [f"{'='*60}"]
        )

        self.fail("\n".join(report))


class BackendMultiProcessTestCase(MultiProcessTestCase):
    backend_name: str | None = None
    device_type: str | None = None

    @classmethod
    def configure_for_cuda_device_count(cls, device_count: int) -> None:
        del device_count

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        if cls.backend_name is None or cls.device_type is None:
            raise RuntimeError(
                f"{cls.__name__} must inherit a concrete Mooncake PG backend test base class"
            )
        if cls.device_type == "musa":
            device_count = (
                torch.musa.device_count()
                if hasattr(torch, "musa") and torch.musa.is_available()
                else 0
            )
            cls.configure_for_cuda_device_count(device_count)
        if cls.device_type == "cuda":
            device_count = torch.cuda.device_count() if torch.cuda.is_available() else 0
            cls.configure_for_cuda_device_count(device_count)
        if cls.device_type == "musa" and not musa_runtime_available(cls.world_size):
            raise unittest.SkipTest(
                f"{cls.__name__} requires {cls.world_size} visible MUSA devices"
            )
        if cls.device_type == "cuda" and not cuda_runtime_available(cls.world_size):
            raise unittest.SkipTest(
                f"{cls.__name__} requires {cls.world_size} visible CUDA devices"
            )
        if cls.device_type == "xpu" and not xpu_runtime_available(cls.world_size):
            raise unittest.SkipTest(
                f"{cls.__name__} requires {cls.world_size} visible XPU devices"
            )

    def spawn_backend_and_collect(
        self,
        worker,
        *args,
        device_filters=None,
        nprocs: int | None = None,
        timeout_s: float | None = None,
        world_size: int | None = None,
        process_exit_events: dict[int, object] | None = None,
    ) -> list[dict]:
        if self.backend_name is None or self.device_type is None:
            raise RuntimeError(
                f"{type(self).__name__} must inherit a concrete Mooncake PG backend test base class"
            )

        resolved_filters = (
            self.device_filters if device_filters is None else device_filters
        )
        resolved_world_size = self.world_size if world_size is None else world_size
        master_addr = resolve_env_value(MASTER_ADDR_ENV_VAR, DEFAULT_MASTER_ADDR)
        default_master_port = find_free_local_port()
        master_port = resolve_env_value(MASTER_PORT_ENV_VAR, default_master_port)
        actual_nprocs = resolved_world_size if nprocs is None else nprocs
        spawn_ctx = mp.get_context("spawn")

        with spawn_ctx.Manager() as manager:
            result_map = manager.dict()

            with temporary_env(
                {
                    "MASTER_ADDR": master_addr,
                    "MASTER_PORT": master_port,
                }
            ):
                spawn_args = (
                    resolved_world_size,
                    result_map,
                    resolved_filters,
                    actual_nprocs,
                    self.backend_name,
                    self.device_type,
                    worker,
                    args,
                )
                # Always use non-blocking spawn with timeout to avoid hangs
                resolved_timeout = (
                    self.spawn_timeout_s if timeout_s is None else timeout_s
                )
                resolved_timeout = resolve_spawn_timeout(resolved_timeout)
                ctx = mp.spawn(
                    _run_backend_worker_with_finalizer,
                    args=spawn_args,
                    nprocs=actual_nprocs,
                    join=False,
                )
                wait_for_spawn_context(
                    ctx,
                    resolved_timeout,
                    result_map=result_map,
                    process_exit_events=process_exit_events,
                )

            return collect_rank_results(result_map, actual_nprocs)


class MooncakePGCPUBackendTestCase(BackendMultiProcessTestCase):
    backend_name = "mooncake-cpu"
    device_type = "cpu"


class MooncakePGCUDABackendTestCase(BackendMultiProcessTestCase):
    backend_name = "mooncake"
    device_type = "cuda"


class MooncakePGMUSABackendTestCase(BackendMultiProcessTestCase):
    backend_name = "mooncake"
    device_type = "musa"


class MooncakePGXPUBackendTestCase(BackendMultiProcessTestCase):
    backend_name = "mooncake"
    device_type = "xpu"
