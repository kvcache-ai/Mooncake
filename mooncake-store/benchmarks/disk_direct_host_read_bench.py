"""Benchmark whole-object DISK reads into ordinary host buffers.

Build ``mooncake_master`` and ``store``, then run with PYTHONPATH pointing to
``build/mooncake-integration``. Set ``MOONCAKE_OFFLOAD_USE_URING=false`` to
exercise buffered POSIX reads. Run each version on the same host, alternating
the order of baseline and candidate builds.
"""

import argparse
import ctypes
import json
import mmap
import socket
import subprocess
import tempfile
import time
import uuid
from pathlib import Path

from _store import MooncakeDistributedStore


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_for_master(process, port):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"master exited with code {process.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError("master did not start within 10 seconds")


def connect(port):
    store = MooncakeDistributedStore()
    store.setup(
        local_hostname=socket.gethostname(),
        metadata_server="P2PHANDSHAKE",
        global_segment_size=512 * 1024 * 1024,
        local_buffer_size=128 * 1024 * 1024,
        protocol="tcp",
        rdma_devices="",
        master_server_addr=f"127.0.0.1:{port}",
    )
    return store


def run(args):
    run_id = uuid.uuid4().hex[:12]
    keys = [f"disk_read_bench_{run_id}_{i}" for i in range(args.keys)]
    values = [bytes([i % 251 + 1]) * args.size for i in range(args.keys)]
    port = free_port()
    with (
        tempfile.TemporaryDirectory(prefix="mooncake_disk_read_bench_") as root,
        (Path(root) / "master.log").open("w") as master_log,
    ):
        master = subprocess.Popen(
            [
                str(args.master_bin),
                f"--port={port}",
                f"--root_fs_dir={root}",
                f"--cluster_id={run_id}",
            ],
            stdout=master_log,
            stderr=subprocess.STDOUT,
        )
        writer = None
        reader = None
        try:
            wait_for_master(master, port)
            writer = connect(port)
            for key, value in zip(keys, values):
                if writer.put(key, value) != 0:
                    raise RuntimeError(f"put failed: {key}")
            deadline = time.monotonic() + 60
            while not any(
                r.is_disk_replica() for r in writer.get_replica_desc(keys[0])
            ):
                if time.monotonic() >= deadline:
                    raise TimeoutError("DISK replica was not published")
                time.sleep(0.05)
            writer.close()
            writer = None

            reader = connect(port)
            for key in keys:
                replicas = reader.get_replica_desc(key)
                if not any(r.is_disk_replica() for r in replicas) or any(
                    r.is_memory_replica() for r in replicas
                ):
                    raise RuntimeError(f"not disk-only: {key}")

            mapped = mmap.mmap(-1, args.size * args.keys)
            base_ref = ctypes.c_char.from_buffer(mapped)
            ptr = ctypes.addressof(base_ref)
            ptrs = [ptr + i * args.size for i in range(args.keys)]
            try:
                expected = [args.size] * args.keys
                if reader.get_into(keys[0], ptrs[0], args.size) != args.size:
                    raise RuntimeError("single-object read failed")
                for _ in range(2):
                    if list(reader.batch_get_into(keys, ptrs, expected)) != expected:
                        raise RuntimeError("warm-up batch failed")
                for i, value in enumerate(values):
                    if ctypes.string_at(ptrs[i], args.size) != value:
                        raise RuntimeError(f"warm-up mismatch: {keys[i]}")

                samples = []
                start = time.perf_counter_ns()
                for _ in range(args.batches):
                    batch_start = time.perf_counter_ns()
                    if list(reader.batch_get_into(keys, ptrs, expected)) != expected:
                        raise RuntimeError("timed batch failed")
                    samples.append((time.perf_counter_ns() - batch_start) / 1e6)
                elapsed = (time.perf_counter_ns() - start) / 1e9
                for i, value in enumerate(values):
                    if ctypes.string_at(ptrs[i], args.size) != value:
                        raise RuntimeError(f"final mismatch: {keys[i]}")
                samples.sort()
                print(
                    json.dumps(
                        {
                            "label": args.label,
                            "size": args.size,
                            "keys": args.keys,
                            "batches": args.batches,
                            "mib_per_s": round(
                                args.size
                                * args.keys
                                * args.batches
                                / elapsed
                                / (1 << 20),
                                2,
                            ),
                            "p50_ms": round(samples[len(samples) // 2], 4),
                            "p95_ms": round(samples[int(len(samples) * 0.95)], 4),
                            "correctness": True,
                        },
                        sort_keys=True,
                    )
                )
            finally:
                del base_ref
                mapped.close()
        finally:
            if reader is not None:
                reader.close()
            if writer is not None:
                writer.close()
            master.terminate()
            try:
                master.wait(timeout=5)
            except subprocess.TimeoutExpired:
                master.kill()
                master.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--master-bin",
        type=Path,
        default=Path("build/mooncake-store/src/mooncake_master"),
    )
    parser.add_argument("--size", type=int, default=1 << 20)
    parser.add_argument("--keys", type=int, default=16)
    parser.add_argument("--batches", type=int, default=2048)
    parser.add_argument("--label", default="candidate")
    run_args = parser.parse_args()
    if run_args.size <= 0 or run_args.keys <= 0 or run_args.batches <= 0:
        parser.error("size, keys, and batches must be positive")
    run(run_args)
