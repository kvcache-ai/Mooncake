"""Compare raw, zlib and QAT Store operations against an isolated loopback master.

Run with a QAT-enabled _store on PYTHONPATH and Python assertions enabled.
Pass --master HOST:PORT and --master-pid PID. CSV is written to stdout.
"""

import argparse
import csv
import ctypes
import math
import multiprocessing
import os
import random
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import _store


def connect(master, segment):
    store = _store.MooncakeDistributedStore()
    code = store.setup(
        "127.0.0.1", "P2PHANDSHAKE", segment, 32 << 20, "tcp", "", master
    )
    if code:
        raise RuntimeError(f"Store setup: {code}")
    return store


def payload(shape, size):
    rng = random.Random(6022)
    if shape == "entropy":
        return rng.randbytes(size)
    shift, bias = (7, 127) if shape == "bf16" else (10, 15)
    return b"".join(
        (
            (bits & (0x8000 | ((1 << shift) - 1)))
            | ((bias - ((bits >> 16) & 3)) << shift)
        ).to_bytes(2, "little")
        for bits in (rng.getrandbits(32) for _ in range(size // 2))
    )


def cpu_seconds(pids):
    ticks = 0
    for pid in pids:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        ticks += int(fields[11]) + int(fields[12])
    return ticks / os.sysconf("SC_CLK_TCK")


def timed(keys, operation):
    for key in keys:
        start = time.perf_counter_ns()
        result = operation(key)
        yield result, time.perf_counter_ns() - start


def completions():
    library = ctypes.CDLL(os.environ.get("MC_BENCH_QAT_LIBRARY", "libqat.so"))
    count = int(os.environ.get("MC_QAT_NUM_INSTANCES", "1"))
    if not 1 <= count <= 65535:
        raise ValueError("invalid QAT instance count")
    instances = (ctypes.c_void_p * count)()
    if library.cpaDcGetInstances(count, instances):
        raise RuntimeError("could not enumerate CPA DC instances")
    compressed = decompressed = 0
    for instance in instances:
        counters = (ctypes.c_uint64 * 9)()
        if library.cpaDcGetStats(ctypes.c_void_p(instance), counters):
            raise RuntimeError("could not read CPA DC instance statistics")
        compressed += counters[2]
        decompressed += counters[7]
    return compressed, decompressed


def worker(master, segment, pipe):
    store = connect(master, segment)
    try:
        pipe.send("ready")
        while True:
            message = pipe.recv()
            if message is None:
                break
            action, *args = message
            if action == "mixed":
                keys, values = args
                assert (
                    store.get_compressed_batch(keys, max(map(len, values)), "cpu")
                    == values
                )
                pipe.send(True)
            elif action == "truncated":
                try:
                    store.get_compressed(args[0], 65536, "cpu")
                except (ValueError, RuntimeError):
                    pipe.send(True)
                else:
                    raise AssertionError("accepted truncated record")
            else:
                keys, value, mode, pids, measure = args
                read = (
                    store.get
                    if mode == "raw"
                    else lambda key: store.get_compressed(key, len(value), mode)
                )
                samples = []
                count = completions()[1] if mode == "qat" and measure else 0
                before = cpu_seconds(pids)
                for result, duration in timed(keys, read):
                    assert result == value
                    samples.append(duration)
                cpu = cpu_seconds(pids) - before
                done = completions()[1] - count if mode == "qat" and measure else 0
                pipe.send((samples, cpu, done))
    finally:
        store.close()


def receive(pipe):
    if not pipe.poll(90):
        raise TimeoutError("Store worker timed out")
    return pipe.recv()


def percentiles(samples):
    ordered = sorted(samples)
    return [
        round(ordered[math.ceil(len(ordered) * quantile) - 1] / 1000, 2)
        for quantile in (0.50, 0.99)
    ]


def check_mutable_inputs(store, prefix):
    patterns = (b"a" * (4 << 20), b"b" * (4 << 20))
    source = bytearray(patterns[0])
    view = memoryview(source).toreadonly()
    stop = threading.Event()

    def mutate():
        while not stop.is_set():
            for pattern in patterns:
                source[:] = pattern

    single, batch = prefix + "mutable", prefix + "alias"
    thread = threading.Thread(target=mutate)
    thread.start()
    try:
        assert store.put_compressed(single, source, "cpu") == 0
        assert store.put_compressed_batch([batch], [view], "cpu") == 0
    finally:
        stop.set()
        thread.join()
    assert store.get_compressed(single, len(source)) in patterns
    assert store.get_compressed_batch([batch], len(source))[0] in patterns
    for key in (single, batch):
        assert store.remove(store.compressed_storage_key(key), True) == 0


def check_batch_error(store, prefix):
    keys = [prefix + suffix for suffix in ("small", "large")]
    assert store.put_compressed_batch(keys, [b"a", b"bc"], "cpu") == 0
    try:
        mixed = [keys[0], prefix + "absent", keys[1]]
        assert store.get_compressed_batch(mixed, 2) == [b"a", None, b"bc"]
        try:
            store.get_compressed_batch(keys, 1)
        except ValueError as error:
            assert "item[1]" in str(error) and "exceeds limit" in str(error), error
        else:
            raise AssertionError("accepted oversized batch item")
        corrupt = prefix + "corrupt"
        frame = bytearray(store.get(store.compressed_storage_key(keys[1])))
        frame[-1] ^= 1
        assert store.put(store.compressed_storage_key(corrupt), bytes(frame)) == 0
        keys.append(corrupt)
        try:
            store.get_compressed_batch(mixed + [corrupt], 2)
        except ValueError as error:
            assert "item[3]" in str(error) and "checksum mismatch" in str(error), error
        else:
            raise AssertionError("accepted corrupt batch item")
    finally:
        for key in keys:
            assert store.remove(store.compressed_storage_key(key), True) == 0


def check_compressed_into(store, prefix, backend):
    key = prefix + "into"
    bad = prefix + "bad-crc"
    value = bytes(32768 * 9) + b"tail"
    size = len(value)
    assert store.put_compressed(key, value, "cpu") == 0
    frame = bytearray(store.get(store.compressed_storage_key(key)))
    frame[12] ^= 1
    assert store.put(store.compressed_storage_key(bad), bytes(frame)) == 0
    try:
        targets = [ctypes.create_string_buffer(size + 2) for _ in range(5)]
        pointers = [ctypes.addressof(target) + 1 for target in targets]
        assert store.get_compressed_into(key, pointers[0], size, backend) == size
        assert targets[0].raw == b"\0" + value + b"\0"
        missing = prefix + "absent"
        invalid = store.get_compressed_into(key, 0, size, backend)
        absent = store.get_compressed_into(missing, pointers[1], size, backend)
        assert invalid < 0 and absent < 0 and invalid != absent
        assert store.get_compressed_into(missing, 0, size, backend) == invalid
        assert store.batch_get_compressed_into(
            [missing, key, missing, key],
            [0, pointers[0], pointers[1], 0],
            [size] * 4,
            backend,
        ) == [invalid, size, absent, invalid]
        assert store.batch_get_compressed_into([missing], [0], [size], backend) == [
            invalid
        ]
        assert store.batch_get_compressed_into([], [], [], backend) == []
        results = store.batch_get_compressed_into(
            [key, prefix + "absent", key, bad, key],
            pointers,
            [size, size, size - 1, size, size + 1],
            backend,
        )
        assert results[0] == results[4] == size, results
        assert all(code < 0 for code in results[1:4]), results
        assert targets[1].raw == targets[2].raw == bytes(size + 2)
        assert targets[4].raw == b"\0" + value + b"\0"
        for method, args in (
            (store.get_compressed_into, ("", pointers[0], size, backend)),
            (store.get_compressed_into, (key, pointers[0], size, "unknown")),
            (store.batch_get_compressed_into, ([key], [], [size], backend)),
            (store.batch_get_compressed_into, ([""], [0], [size], backend)),
            (store.batch_get_compressed_into, ([], [], [], "unknown")),
        ):
            try:
                method(*args)
            except ValueError:
                pass
            else:
                raise AssertionError(f"{method.__name__} accepted invalid arguments")
    finally:
        for name in (key, bad):
            assert store.remove(store.compressed_storage_key(name), True) == 0


def check_active_close(store, prefix):
    if sys.version_info < (3, 12):
        return

    class PausedBuffer:
        def __init__(self):
            self.entered = threading.Event()
            self.resume = threading.Event()

        def __buffer__(self, flags):
            self.entered.set()
            assert self.resume.wait(15)
            return memoryview(b"payload")

    buffers = [PausedBuffer(), PausedBuffer()]
    keys = [prefix + suffix for suffix in ("first", "second")]
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(store.put_compressed, key, buf, "cpu")
            for key, buf in zip(keys, buffers)
        ]
        try:
            assert all(buf.entered.wait(15) for buf in buffers)
            for buf, future in zip(buffers, futures):
                try:
                    store.close()
                except RuntimeError as error:
                    assert "active" in str(error)
                else:
                    raise AssertionError("closed a store with active writes")
                buf.resume.set()
                assert future.result(timeout=15) == 0
        finally:
            for buf in buffers:
                buf.resume.set()
    for key in keys:
        assert store.get_compressed(key, 7) == b"payload"
        assert store.remove(store.compressed_storage_key(key), True) == 0


def concurrent_run(store, args, value, mode, workload, threads):
    prefix = uuid.uuid4().hex
    keys = [f"{prefix}:{index}" for index in range(args.samples)]
    reads = [
        workload == "get" or (workload == "mixed" and index % 2 == 0)
        for index in range(args.samples)
    ]

    def put(key):
        if mode == "raw":
            return store.put(key, value)
        return store.put_compressed(key, value, mode)

    def get(key):
        if mode == "raw":
            return store.get(key)
        return store.get_compressed(key, len(value), mode)

    start = threading.Barrier(threads + 1, timeout=30)

    def run(worker_id):
        results = []
        start.wait()
        for index in range(worker_id, len(keys), threads):
            operation = get if reads[index] else put
            begin = time.perf_counter_ns()
            result = operation(keys[index])
            results.append((index, time.perf_counter_ns() - begin, result))
        return results

    physical = (
        keys if mode == "raw" else [store.compressed_storage_key(key) for key in keys]
    )
    warm = prefix + ":warm"
    assert put(warm) == 0 and get(warm) == value
    assert (
        store.remove(
            warm if mode == "raw" else store.compressed_storage_key(warm), True
        )
        == 0
    )
    for key, read in zip(keys, reads):
        if read:
            assert put(key) == 0
    pids = (args.master_pid, os.getpid())
    with ThreadPoolExecutor(max_workers=threads) as pool:
        futures = [pool.submit(run, index) for index in range(threads)]
        before = completions() if mode == "qat" else (0, 0)
        cpu = cpu_seconds(pids)
        begin = time.perf_counter()
        start.wait()
        rows = [row for future in futures for row in future.result()]
        elapsed = time.perf_counter() - begin
        cpu = cpu_seconds(pids) - cpu
        after = completions() if mode == "qat" else (0, 0)
    latencies = [[], []]
    for index, duration, result in rows:
        if reads[index]:
            assert result == value
        else:
            assert result == 0 and get(keys[index]) == value
        latencies[reads[index]].append(duration)
    for key in physical:
        assert store.remove(key, True) == 0
    return [
        round(len(rows) * len(value) / elapsed / 2**20, 2),
        round(cpu, 3),
        *(
            metric
            for group in latencies
            for metric in (percentiles(group) if group else [None, None])
        ),
        *(end - initial for end, initial in zip(after, before)),
    ]


def concurrent_matrix(store, args):
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(
        "round shape bytes mode threads workload MiBs cpu_s put_p50_us put_p99_us get_p50_us get_p99_us comp_done decomp_done".split()
    )
    for shape in args.shapes:
        for size in args.sizes:
            value = payload(shape, size)
            for run in range(args.rounds):
                for mode in args.backends:
                    for threads in args.threads:
                        for workload in ("put", "get", "mixed"):
                            metrics = concurrent_run(
                                store, args, value, mode, workload, threads
                            )
                            writer.writerow(
                                [run, shape, size, mode, threads, workload, *metrics]
                            )
                            sys.stdout.flush()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--master", required=True)
    parser.add_argument("--master-pid", type=int, required=True)
    parser.add_argument("--samples", type=int, default=100)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--threads", nargs="+", type=int, choices=range(1, 17))
    parser.add_argument(
        "--backends",
        nargs="+",
        choices=["raw", "cpu", "qat"],
        default=["raw", "cpu", "qat"],
    )
    parser.add_argument(
        "--shapes",
        nargs="+",
        choices=["bf16", "fp16", "entropy"],
        default=["bf16", "entropy"],
    )
    parser.add_argument(
        "--sizes",
        nargs="+",
        type=int,
        choices=[32768, 262144, 1048576],
        default=[32768, 262144, 1048576],
    )
    args = parser.parse_args()
    if not __debug__:
        parser.error("run with Python assertions enabled")
    if args.threads and (args.samples < max(args.threads) or args.samples % 2):
        parser.error("concurrent samples must be even and at least the thread count")
    if not 1 <= args.samples <= 200 or args.rounds < 1:
        parser.error("samples must be 1..200 and rounds positive")
    ctx = multiprocessing.get_context("spawn")
    prefix = uuid.uuid4().hex
    store = connect(args.master, 512 << 20)
    workers = []
    try:
        check_mutable_inputs(store, prefix)
        check_batch_error(store, prefix)
        for backend in args.backends:
            if backend != "raw":
                check_compressed_into(store, prefix, backend)
        check_active_close(store, prefix)
        if args.threads:
            concurrent_matrix(store, args)
            return
        for segment in (512 << 20, 0):
            parent, child = ctx.Pipe()
            process = ctx.Process(target=worker, args=(args.master, segment, child))
            process.start()
            child.close()
            workers.append((process, parent))
            assert receive(parent) == "ready"
        reader = workers[-1][1]
        pids = [args.master_pid, os.getpid(), *(proc.pid for proc, _ in workers)]
        config = _store.ReplicateConfig()
        config.replica_num = 2
        values = [bytes(65536), payload("entropy", 65536)]
        keys = [prefix + "mixed0", prefix + "mixed1"]
        assert store.put_compressed_batch(keys, values, "qat", config) == 0
        reader.send(("mixed", keys, values))
        assert receive(reader)
        frames = [store.get(store.compressed_storage_key(key)) for key in keys]
        assert frames[0][16] == 1 and frames[1][16] == 0
        bad = prefix + "truncated"
        assert store.put(store.compressed_storage_key(bad), frames[0][:-1], config) == 0
        reader.send(("truncated", bad))
        assert receive(reader)
        writer = csv.writer(sys.stdout, lineterminator="\n")
        writer.writerow(
            "round shape bytes mode rf replica_bytes put_p50_us put_p99_us get_p50_us get_p99_us put_MiBs get_MiBs put_cpu_s get_cpu_s comp_done decomp_done".split()
        )
        modes = ["raw", "cpu", "qat"]
        for run in range(args.rounds):
            for shape in ("bf16", "fp16", "entropy"):
                for size in (32768, 65536, 262144, 1048576):
                    value = payload(shape, size)
                    for mode in modes[run % 3 :] + modes[: run % 3]:
                        keys = [
                            f"{prefix}:{run}:{shape}:{size}:{mode}:{index}"
                            for index in range(args.samples + 5)
                        ]
                        put = (
                            (lambda key: store.put(key, value, config))
                            if mode == "raw"
                            else (
                                lambda key: store.put_compressed(
                                    key, value, mode, config
                                )
                            )
                        )
                        for key in keys[:5]:
                            assert put(key) == 0
                        reader.send(("read", keys[:5], value, mode, pids, False))
                        receive(reader)
                        count = completions()[0] if mode == "qat" else 0
                        before = cpu_seconds(pids)
                        puts = []
                        for result, duration in timed(keys[5:], put):
                            assert result == 0
                            puts.append(duration)
                        put_cpu = cpu_seconds(pids) - before
                        done = completions()[0] - count if mode == "qat" else 0
                        reader.send(("read", keys[5:], value, mode, pids, True))
                        gets, get_cpu, inflated = receive(reader)
                        physical = (
                            keys
                            if mode == "raw"
                            else [store.compressed_storage_key(key) for key in keys]
                        )
                        descs = store.batch_get_replica_desc(physical)
                        sizes = set()
                        for key in physical:
                            buffers = [
                                desc.get_memory_descriptor().buffer_descriptor
                                for desc in descs[key]
                            ]
                            assert (
                                len(buffers)
                                == len({buf.transport_endpoint for buf in buffers})
                                == 2
                            )
                            sizes.add(sum(buf.size for buf in buffers))
                        assert len(sizes) == 1
                        if mode == "qat":
                            chunks = math.ceil(size / 32768)
                            frame = store.get(physical[0])
                            assert done == args.samples * chunks
                            assert inflated == args.samples * sum(
                                frame[16 : 16 + 5 * chunks : 5]
                            )
                        throughput = [
                            round(size * len(times) * 1e9 / sum(times) / (1 << 20), 2)
                            for times in (puts, gets)
                        ]
                        writer.writerow(
                            [
                                run,
                                shape,
                                size,
                                mode,
                                2,
                                sizes.pop(),
                                *percentiles(puts),
                                *percentiles(gets),
                                *throughput,
                                round(put_cpu, 3),
                                round(get_cpu, 3),
                                done,
                                inflated,
                            ]
                        )
                        sys.stdout.flush()
                        for key in physical:
                            assert store.remove(key, True) == 0
    finally:
        for process, pipe in reversed(workers):
            if process.is_alive():
                pipe.send(None)
            process.join(8)
            if process.is_alive():
                process.terminate()
                process.join()
            pipe.close()
        store.close()


if __name__ == "__main__":
    main()
