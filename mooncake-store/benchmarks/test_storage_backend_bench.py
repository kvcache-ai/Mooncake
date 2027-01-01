"""CLI regression tests for the built storage_backend_bench executable."""

import os
from pathlib import Path
import re
import resource
import signal
import subprocess
import tempfile
import time
import unittest


BINARY = Path(
    os.environ.get(
        "STORAGE_BACKEND_BENCH",
        Path(__file__).resolve().parents[2]
        / "build/mooncake-store/benchmarks/storage_backend_bench",
    )
)


def limit_writes():
    signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    resource.setrlimit(resource.RLIMIT_FSIZE, (4096, 4096))


@unittest.skipUnless(BINARY.is_file(), "build storage_backend_bench first")
class StorageBackendBenchTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def bench(
        self,
        backend,
        test,
        *,
        path=None,
        direct_write="0",
        limited=False,
        extra=(),
    ):
        return subprocess.run(
            [
                str(BINARY),
                f"--backend={backend}",
                f"--test={test}",
                f"--storage_path={path or self.root}",
                "--num_operations=2",
                "--batch_size=2",
                "--value_size=8193",
                "--warmup_operations=0",
                *extra,
            ],
            env=dict(
                os.environ,
                MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE=direct_write,
            ),
            preexec_fn=limit_writes if limited else None,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=30,
        )

    def test_multi_disk_preserves_existing_files(self):
        roots = [self.root / "a", self.root / "b"]
        for root in roots:
            root.mkdir()
            (root / "unrelated").touch()
        result = self.bench(
            "bucket",
            "concurrent_load",
            path=", ".join(map(str, roots)),
            extra=("--cache_mode=fadvise_dontneed",),
        )
        self.assertEqual(result.returncode, 0, result.stdout)
        for root in roots:
            self.assertEqual(list(root.iterdir()), [root / "unrelated"])

    def test_skip_cleanup_retains_only_private_run_data(self):
        root = self.root / "parent"
        root.mkdir()
        sentinel = root / "unrelated"
        sentinel.touch()
        result = self.bench(
            "file_per_key", "load", path=f"{root} ", extra=("--skip_cleanup",)
        )
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertTrue(sentinel.exists())
        self.assertEqual(len(list(root.glob("*/file_per_key_bench"))), 1)

    @unittest.skipIf(os.geteuid() == 0, "never drop system caches in tests")
    def test_unavailable_cache_drop_aborts_before_timing(self):
        result = self.bench(
            "bucket", "load", extra=("--cache_mode=drop_cache_external",)
        )
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertNotIn("Throughput:", result.stdout)

    def test_packed_direct_verification(self):
        # The first value follows a 15-byte key. Run under UBSan to catch
        # unaligned loads in verification even on platforms that allow them.
        # Include a 4096-aligned value (where AlignUp leaves no room for the
        # leading key bytes) and restart (post-recovery slice.ptr verification).
        for test, extra in [
            (
                "load",
                ("--cache_mode=direct", "--warmup_operations=1", "--batch_size=1"),
            ),
            ("load", ("--cache_mode=direct", "--value_size=8192")),
            ("offload", ("--cache_mode=direct", "--value_size=8192")),
            (
                "concurrent_offload",
                ("--cache_mode=direct", "--num_threads=2", "--value_size=8193"),
            ),
            ("restart", ("--cache_mode=direct", "--value_size=8192")),
        ]:
            with self.subTest(test=test, extra=extra):
                result = self.bench(
                    "bucket",
                    test,
                    direct_write="packed",
                    extra=extra,
                )
                if (
                    "requires a build with USE_URING" in result.stdout
                    or "io_uring unavailable:" in result.stdout
                    or "Requested io_uring is unavailable at runtime" in result.stdout
                ):
                    self.skipTest("io_uring unavailable")
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertNotIn("runtime error:", result.stdout)
                if test == "restart":
                    self.assertIn("FIRST-LOAD LATENCY", result.stdout)

    def test_churn_counts_only_submitted_keys(self):
        # A single populated key collapses each batch to one request.
        for ratio in (0, 1):
            with self.subTest(read_ratio=ratio):
                result = self.bench(
                    "offset_allocator",
                    "churn",
                    extra=(
                        "--capacity_gb=1",
                        "--fill_ratio=0.00001",
                        "--batch_size=16",
                        f"--read_ratio={ratio}",
                    ),
                )
                self.assertEqual(result.returncode, 0, result.stdout)
                self.assertIn("(16386 bytes)", result.stdout)

    def test_offset_mixed_has_one_writer(self):
        result = self.bench("offset_allocator", "mixed_rw", extra=("--capacity_gb=1",))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("Writer threads: 1", result.stdout)
        result = self.bench(
            "offset_allocator",
            "mixed_rw",
            extra=("--write_threads=2", "--capacity_gb=1"),
        )
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("--write_threads", result.stdout)

    def test_mixed_writes_do_not_reuse_read_keys(self):
        result = self.bench(
            "file_per_key",
            "mixed_rw",
            extra=("--read_threads=1", "--write_threads=3", "--skip_cleanup"),
        )
        self.assertEqual(result.returncode, 0, result.stdout)
        # Eight initial keys plus three writers submitting four keys each.
        self.assertEqual(len(list(self.root.rglob("kvcache_block_*"))), 20)

    def test_empty_workloads_fail_before_timing(self):
        for test, flags in [
            ("concurrent_load", ("--num_threads=0",)),
            ("concurrent_offload", ("--num_threads=0",)),
            ("mixed_rw", ("--read_threads=0", "--write_threads=0")),
            ("churn", ("--fill_ratio=0",)),
            ("unknown", ()),
        ]:
            with self.subTest(test=test):
                result = self.bench("bucket", test, extra=flags)
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertNotIn("Benchmark directories:", result.stdout)

    def test_mixed_reads_count_distinct_keys(self):
        result = self.bench(
            "bucket",
            "mixed_rw",
            extra=(
                "--read_threads=1",
                "--write_threads=1",
                "--pattern=zipf",
                "--zipf_skew=100",
            ),
        )
        self.assertEqual(result.returncode, 0, result.stdout)
        reads, writes = result.stdout.split("--- WRITE Performance ---")
        self.assertIn("(16386 bytes)", reads)
        self.assertIn("(32772 bytes)", writes)

    def test_sparse_write_verification_includes_last_sample(self):
        result = self.bench(
            "bucket", "offload", extra=("--num_operations=5", "--verify_rate=2")
        )
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("6 keys, 3 ops sampled", result.stdout)

    def test_packed_requires_uring(self):
        result = self.bench("bucket", "offload", direct_write="packed")
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertIn("--use_uring", result.stdout)

    def test_aligned_direct_write_env(self):
        result = self.bench(
            "bucket", "offload", direct_write="aligned", extra=("--skip_cleanup",)
        )
        self.assertIn("Direct write: aligned", result.stdout)
        if "Required O_DIRECT unavailable" in result.stdout:
            self.skipTest("storage_path does not support O_DIRECT on this host")
        self.assertEqual(result.returncode, 0, result.stdout)
        bucket_files = list(self.root.rglob("*.bucket"))
        self.assertTrue(bucket_files, result.stdout)
        # Aligned layout pads each entry to 4 KiB boundaries (32768 B for two
        # 8193-byte values), whereas buffered writes pack them into 16416 B.
        for bucket_file in bucket_files:
            size = bucket_file.stat().st_size
            self.assertGreaterEqual(size, 32768, result.stdout)
            self.assertEqual(size % 4096, 0, result.stdout)

    def test_offset_restart_recovers_populated_keys(self):
        result = self.bench("offset_allocator", "restart", extra=("--capacity_gb=1",))
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("FIRST-LOAD LATENCY", result.stdout)
        self.assertNotIn("Key not found", result.stdout)

    def test_failed_restart_population_has_no_latency(self):
        result = self.bench("file_per_key", "restart", limited=True)
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertNotIn("FIRST-LOAD LATENCY", result.stdout)

    def test_failed_writes_are_not_latency_samples(self):
        result = self.bench(
            "file_per_key", "offload", limited=True, extra=("--noverify",)
        )
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertNotIn("Latency (ms)", result.stdout)

    def test_aligned_direct_write_rejects_tmpfs(self):
        if not hasattr(os, "O_DIRECT") or not Path("/dev/shm").is_dir():
            self.skipTest("no Linux /dev/shm available")
        try:
            tmpfs_dir = tempfile.TemporaryDirectory(dir="/dev/shm")
        except OSError:
            self.skipTest("/dev/shm is not writable")
        self.addCleanup(tmpfs_dir.cleanup)

        probe = Path(tmpfs_dir.name) / "probe"
        try:
            fd = os.open(probe, os.O_CREAT | os.O_RDWR | os.O_DIRECT, 0o600)
        except OSError:
            pass
        else:
            os.close(fd)
            probe.unlink(missing_ok=True)
            self.skipTest("/dev/shm accepts O_DIRECT on this host")

        for mode, kwargs in [
            ("flag", {"extra": ("--bucket_aligned_direct_write",)}),
            ("env", {"direct_write": "aligned"}),
        ]:
            with self.subTest(mode=mode):
                result = self.bench(
                    "bucket",
                    "offload",
                    path=tmpfs_dir.name,
                    **kwargs,
                )
                self.assertEqual(result.returncode, 1, result.stdout)
                self.assertIn("Required O_DIRECT unavailable", result.stdout)
                self.assertNotIn("Throughput:", result.stdout)

    def test_concurrent_offload_bucket_and_offset_constraints(self):
        roots = [self.root / "d0", self.root / "d1"]
        for root in roots:
            root.mkdir()
        result = self.bench(
            "bucket",
            "concurrent_offload",
            path=",".join(map(str, roots)),
            extra=("--num_threads=3", "--num_operations=3", "--verify_rate=2"),
        )
        self.assertEqual(result.returncode, 0, result.stdout)
        # 3 threads * 3 ops * 2 keys * 8193 B = 147474 bytes
        self.assertIn("(147474 bytes)", result.stdout)
        # verify_rate=2 on 3 ops -> ops 0 and 2 per thread -> 6 ops, 12 keys
        self.assertIn(
            "Write verification passed (12 keys, 6 ops sampled)", result.stdout
        )

        # offset_allocator allows --num_threads=1 and rejects >1.
        ok_offset = self.bench(
            "offset_allocator",
            "concurrent_offload",
            extra=("--num_threads=1", "--capacity_gb=1"),
        )
        self.assertEqual(ok_offset.returncode, 0, ok_offset.stdout)

        bad_offset = self.bench(
            "offset_allocator",
            "concurrent_offload",
            extra=("--num_threads=2", "--capacity_gb=1"),
        )
        self.assertEqual(bad_offset.returncode, 1, bad_offset.stdout)
        self.assertIn("--num_threads=1", bad_offset.stdout)
        self.assertNotIn("Benchmark directories:", bad_offset.stdout)

        # Warmup operations run untimed before the measurement barrier.
        warmup_root = self.root / "warmup_check"
        warmup_root.mkdir()
        warmed = self.bench(
            "bucket",
            "concurrent_offload",
            path=str(warmup_root),
            extra=(
                "--num_threads=2",
                "--num_operations=2",
                "--warmup_operations=3",
                "--skip_cleanup",
            ),
        )
        self.assertEqual(warmed.returncode, 0, warmed.stdout)
        # 2 threads * (3 warmup + 2 measured) = 10 bucket files; 4 measured ops.
        self.assertEqual(len(list(warmup_root.rglob("*.bucket"))), 10)
        self.assertIn("Operations:     4 (errors: 0)", warmed.stdout)
        self.assertIn(
            "Write verification passed (8 keys, 4 ops sampled) + 6 warmup ops verified",
            warmed.stdout,
        )

        # Capacity too small for concurrent_offload fails fast before creating dirs.
        too_small = self.bench(
            "bucket", "concurrent_offload", extra=("--capacity_gb=0",)
        )
        self.assertEqual(too_small.returncode, 1, too_small.stdout)
        self.assertIn("requires logical payload capacity", too_small.stdout)
        self.assertNotIn("Benchmark directories:", too_small.stdout)

    def test_concurrent_offload_failed_writes_excluded_from_latency(self):
        result = self.bench(
            "file_per_key",
            "concurrent_offload",
            limited=True,
            extra=("--num_threads=2", "--noverify"),
        )
        self.assertEqual(result.returncode, 1, result.stdout)
        self.assertNotIn("Latency (ms)", result.stdout)

        # With --verify=true, failed paced writes must skip readback of
        # unsubmitted/failed batches instead of logging spurious readback errors.
        for test, extra in [
            (
                "offload",
                ("--num_operations=4", "--write_rate_mbps=0.1", "--verify=true"),
            ),
            (
                "concurrent_offload",
                (
                    "--num_threads=2",
                    "--num_operations=4",
                    "--write_rate_mbps=0.1",
                    "--verify=true",
                ),
            ),
        ]:
            with self.subTest(skip_verify_after_fail=test):
                res = self.bench("file_per_key", test, limited=True, extra=extra)
                self.assertEqual(res.returncode, 1, res.stdout)
                self.assertNotIn("readback failed", res.stdout)
                self.assertNotIn("Write verification passed", res.stdout)

    def test_stamped_slot_buffers_and_verify_self_test(self):
        # Verify built-in tampering / key-misplacement / unaligned checks.
        selftest = subprocess.run(
            [str(BINARY), "--verify_self_test"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=30,
        )
        self.assertEqual(selftest.returncode, 0, selftest.stdout)
        self.assertIn("Verify self-test passed", selftest.stdout)

        # Confirm on-disk files from concurrent_offload reuse slot interior
        # across batches while writing distinct head/tail markers per key.
        result = self.bench(
            "file_per_key",
            "concurrent_offload",
            extra=("--num_threads=2", "--num_operations=2", "--skip_cleanup"),
        )
        self.assertEqual(result.returncode, 0, result.stdout)
        files = {
            p.name: p.read_bytes()
            for p in self.root.rglob("kvcache_block_*")
            if p.is_file()
        }
        # 2 threads * 2 ops * 2 keys = 8 disjoint keys
        self.assertEqual(len(files), 8)
        # file_per_key stores protobuf [key_field][value_header][value_bytes].
        k0 = files["kvcache_block_0"][-8193:]
        k1 = files["kvcache_block_1"][-8193:]
        k2 = files["kvcache_block_2"][-8193:]
        self.assertEqual(len(k0), 8193)
        # Same slot (slot 0) across op 0 and op 1: identical interior, distinct head/tail.
        self.assertEqual(k0[8:-8], k2[8:-8])
        self.assertNotEqual(k0[:8], k2[:8])
        self.assertNotEqual(k0[-8:], k2[-8:])
        # Different slots (slot 0 vs slot 1): distinct interior as well.
        self.assertNotEqual(k0[8:-8], k1[8:-8])

    def test_mixed_rw_duration_mode_and_disjoint_writer_keys(self):
        result = self.bench(
            "file_per_key",
            "mixed_rw",
            extra=(
                "--read_threads=2",
                "--write_threads=2",
                "--duration_sec=0.25",
                "--skip_cleanup",
            ),
        )
        self.assertEqual(result.returncode, 0, result.stdout)
        self.assertIn("Duration: 0.25 s", result.stdout)
        reads, writes = result.stdout.split("--- WRITE Performance ---")
        self.assertIn("Samples:", reads)
        self.assertIn("Samples:", writes)

        read_wall = re.search(r"Wall clock:\s+([0-9.]+)\s+s", reads)
        write_wall = re.search(r"Wall clock:\s+([0-9.]+)\s+s", writes)
        self.assertIsNotNone(read_wall, reads)
        self.assertIsNotNone(write_wall, writes)
        self.assertGreaterEqual(float(read_wall.group(1)), 0.2)
        self.assertGreaterEqual(float(write_wall.group(1)), 0.2)

        # initial_keys = (2 * 2) * 4 / 2 = 8 -> keys 0..7 are read-only;
        # writers must create new keys >= 8 without wrapping into 0..7.
        key_indices = {
            int(p.name.removeprefix("kvcache_block_"))
            for p in self.root.rglob("kvcache_block_*")
            if p.is_file()
        }
        self.assertTrue(set(range(8)).issubset(key_indices))
        self.assertTrue(any(idx >= 8 for idx in key_indices), key_indices)
        # Verify read keys 0..7 still hold their initial slot/key markers
        # (never overwritten by writers).
        write_ops_match = re.search(r"Operations:\s+(\d+)", writes)
        self.assertIsNotNone(write_ops_match, writes)
        write_ops = int(write_ops_match.group(1))
        self.assertGreaterEqual(write_ops, 1)
        self.assertEqual(len(key_indices), 8 + write_ops * 2)

        bad_dur = self.bench("bucket", "mixed_rw", extra=("--duration_sec=-0.5",))
        self.assertEqual(bad_dur.returncode, 1, bad_dur.stdout)
        self.assertIn("--duration_sec", bad_dur.stdout)

    def test_mixed_rw_duration_capacity_bound_and_empty_window(self):
        # Capacity too small for pre-population (including read-only runs) or
        # for pre-population + one write batch fails fast before creating dirs.
        for r, w in [(1, 0), (1, 1)]:
            with self.subTest(precheck_read_threads=r, precheck_write_threads=w):
                no_room = self.bench(
                    "bucket",
                    "mixed_rw",
                    extra=(
                        f"--read_threads={r}",
                        f"--write_threads={w}",
                        "--duration_sec=0.05",
                        "--capacity_gb=0",
                    ),
                )
                self.assertEqual(no_room.returncode, 1, no_room.stdout)
                self.assertIn("requires logical payload capacity", no_room.stdout)
                self.assertNotIn("Benchmark directories:", no_room.stdout)

        # Positive duration that truncates to 0 steady_clock ticks guarantees
        # an expired deadline before worker loops start, deterministically
        # testing zero-op rejection without depending on thread wakeup speed.
        empty_win = self.bench(
            "bucket",
            "mixed_rw",
            extra=(
                "--read_threads=1",
                "--write_threads=1",
                "--duration_sec=1e-12",
            ),
        )
        self.assertEqual(empty_win.returncode, 1, empty_win.stdout)
        self.assertIn("expired before any", empty_win.stdout)

        # Explicitly disabled reader or writer group is still allowed.
        for r, w in [(0, 1), (1, 0)]:
            with self.subTest(read_threads=r, write_threads=w):
                res = self.bench(
                    "bucket",
                    "mixed_rw",
                    extra=(
                        f"--read_threads={r}",
                        f"--write_threads={w}",
                        "--duration_sec=0.1",
                    ),
                )
                self.assertEqual(res.returncode, 0, res.stdout)

        # Unsupported --duration_sec combinations and huge values fail fast
        # before creating directories.
        for test, extra in [
            ("concurrent_offload", ("--duration_sec=1",)),
            ("load", ("--duration_sec=1",)),
            ("mixed_rw", ("--duration_sec=1e20",)),
        ]:
            with self.subTest(invalid_duration_test=test, extra=extra):
                res = self.bench("bucket", test, extra=extra)
                self.assertEqual(res.returncode, 1, res.stdout)
                self.assertIn("--duration_sec", res.stdout)
                self.assertNotIn("Benchmark directories:", res.stdout)

        # A backend write error in duration mode must stop immediately and wake
        # sleeping paced writers instead of waiting out the duration window.
        start_t = time.monotonic()
        backend_err = self.bench(
            "file_per_key",
            "mixed_rw",
            limited=True,
            extra=(
                "--read_threads=0",
                "--write_threads=2",
                "--value_size=8192",
                "--batch_size=1",
                "--write_rate_mbps=0.001",
                "--duration_sec=10",
            ),
        )
        elapsed_t = time.monotonic() - start_t
        self.assertEqual(backend_err.returncode, 1, backend_err.stdout)
        self.assertIn("stopped early after a backend I/O error", backend_err.stdout)
        self.assertNotIn(
            "exhausted logical payload capacity budget", backend_err.stdout
        )
        self.assertLess(elapsed_t, 2.0, backend_err.stdout)

    def test_write_rate_mbps_pacing_and_validation(self):
        # 4 ops * 2 keys * 8193 B = 65544 B (~0.0625 MiB).
        # At 0.15 MiB/s across 3 inter-op intervals (49158 B), pacing takes ~0.31 s.
        result = self.bench(
            "bucket",
            "offload",
            extra=(
                "--num_operations=4",
                "--write_rate_mbps=0.15",
                "--noverify",
            ),
        )
        self.assertEqual(result.returncode, 0, result.stdout)
        wall_match = re.search(r"Wall clock:\s+([0-9.]+)\s+s", result.stdout)
        self.assertIsNotNone(wall_match, result.stdout)
        self.assertGreaterEqual(float(wall_match.group(1)), 0.25, result.stdout)

        # Also check duration + rate-limited mixed_rw doesn't overshoot wildly.
        mixed = self.bench(
            "bucket",
            "mixed_rw",
            extra=(
                "--read_threads=1",
                "--write_threads=2",
                "--duration_sec=0.3",
                "--write_rate_mbps=0.2",
            ),
        )
        self.assertEqual(mixed.returncode, 0, mixed.stdout)
        _, writes = mixed.stdout.split("--- WRITE Performance ---")
        tp_match = re.search(r"Throughput:\s+([0-9.]+)\s+MB/s \(wall clock\)", writes)
        self.assertIsNotNone(tp_match, writes)
        # Allow headroom for the initial burst at t=0 across 2 writers.
        self.assertLess(float(tp_match.group(1)), 1.0, writes)

        # Tiny rate in duration mode must clamp before tick conversion so only
        # the initial write executes instead of overflowing and disabling pacing.
        tiny_rate = self.bench(
            "bucket",
            "mixed_rw",
            extra=(
                "--read_threads=0",
                "--write_threads=1",
                "--duration_sec=0.05",
                "--write_rate_mbps=1e-12",
                "--value_size=16384",
                "--batch_size=1",
            ),
        )
        self.assertEqual(tiny_rate.returncode, 0, tiny_rate.stdout)
        _, tiny_writes = tiny_rate.stdout.split("--- WRITE Performance ---")
        self.assertIn("Operations:     1 (errors: 0)", tiny_writes)

        # Failed fixed-op writes must not charge the rate limiter or sleep.
        for test, extra in [
            (
                "offload",
                (
                    "--value_size=1048576",
                    "--batch_size=1",
                    "--num_operations=2",
                    "--write_rate_mbps=0.1",
                    "--noverify",
                ),
            ),
            (
                "concurrent_offload",
                (
                    "--num_threads=2",
                    "--value_size=1048576",
                    "--batch_size=1",
                    "--num_operations=2",
                    "--write_rate_mbps=0.1",
                    "--noverify",
                ),
            ),
            (
                "mixed_rw",
                (
                    "--read_threads=0",
                    "--write_threads=2",
                    "--value_size=1048576",
                    "--batch_size=1",
                    "--num_operations=2",
                    "--write_rate_mbps=0.1",
                ),
            ),
        ]:
            with self.subTest(failed_paced_test=test):
                start_t = time.monotonic()
                failed = self.bench("file_per_key", test, limited=True, extra=extra)
                elapsed_t = time.monotonic() - start_t
                self.assertEqual(failed.returncode, 1, failed.stdout)
                self.assertLess(elapsed_t, 2.0, failed.stdout)

        # Invalid/unsupported --write_rate_mbps combinations fail fast.
        for backend, test, extra in [
            ("bucket", "mixed_rw", ("--write_rate_mbps=-1",)),
            ("bucket", "load", ("--write_rate_mbps=10",)),
            ("bucket", "churn", ("--write_rate_mbps=10",)),
            ("all", "all", ("--write_rate_mbps=10",)),
            ("bucket", "all", ("--run_all", "--write_rate_mbps=10")),
        ]:
            with self.subTest(
                invalid_rate_backend=backend, invalid_rate_test=test, extra=extra
            ):
                bad_rate = self.bench(backend, test, extra=extra)
                self.assertEqual(bad_rate.returncode, 1, bad_rate.stdout)
                self.assertIn("--write_rate_mbps", bad_rate.stdout)
                self.assertNotIn("Benchmark directories:", bad_rate.stdout)

    def test_load_patterns_default_validation_and_zipf_dedup(self):
        # Default load stays sequential even though --pattern's flag default is uniform.
        default_load = self.bench("bucket", "load")
        self.assertEqual(default_load.returncode, 0, default_load.stdout)
        self.assertIn("Pattern:      sequential", default_load.stdout)
        self.assertIn("Pattern: sequential", default_load.stdout)

        for test in ("load", "concurrent_load"):
            for pattern in ("uniform", "zipf", "scattered"):
                with self.subTest(test=test, pattern=pattern):
                    extra = [f"--pattern={pattern}"]
                    if test == "concurrent_load":
                        extra.append("--num_threads=2")
                    result = self.bench("bucket", test, extra=tuple(extra))
                    self.assertEqual(result.returncode, 0, result.stdout)
                    self.assertIn(f"Pattern: {pattern}", result.stdout)

        # Warmup in load reads [0, warmup_keys) sequentially and measures
        # scattered over the disjoint [warmup_keys, total_keys) range.
        scattered_warm = self.bench(
            "bucket",
            "load",
            extra=(
                "--pattern=scattered",
                "--cache_mode=fadvise_dontneed",
                "--warmup_operations=2",
                "--num_operations=3",
                "--batch_size=4",
                "--verify_rate=2",
            ),
        )
        self.assertEqual(scattered_warm.returncode, 0, scattered_warm.stdout)
        self.assertIn("Pattern: scattered", scattered_warm.stdout)

        # Multi-threaded scattered where batch_size is a multiple of thread count
        # verifies cleanly across rotated bucket groups.
        scattered_mt = self.bench(
            "bucket",
            "concurrent_load",
            extra=(
                "--pattern=scattered",
                "--num_threads=4",
                "--batch_size=4",
                "--num_operations=4",
            ),
        )
        self.assertEqual(scattered_mt.returncode, 0, scattered_mt.stdout)
        self.assertIn("Pattern: scattered", scattered_mt.stdout)

        # High-skew zipf must not go out of bounds and must count distinct keys only.
        zipf_load = self.bench(
            "bucket",
            "load",
            extra=("--pattern=zipf", "--zipf_skew=100", "--warmup_operations=1"),
        )
        self.assertEqual(zipf_load.returncode, 0, zipf_load.stdout)
        # 2 measured ops * 1 distinct hot key * 8193 B = 16386 bytes.
        self.assertIn("(16386 bytes)", zipf_load.stdout)

        zipf_conc = self.bench(
            "bucket",
            "concurrent_load",
            extra=("--num_threads=2", "--pattern=zipf", "--zipf_skew=100"),
        )
        self.assertEqual(zipf_conc.returncode, 0, zipf_conc.stdout)
        # 2 threads * 2 ops * 1 distinct hot key * 8193 B = 32772 bytes.
        self.assertIn("(32772 bytes)", zipf_conc.stdout)

        # Multi-threaded shared Zipf CDF with moderate skew verifies cleanly.
        zipf_shared = self.bench(
            "bucket",
            "concurrent_load",
            extra=(
                "--num_threads=4",
                "--num_operations=4",
                "--pattern=zipf",
                "--zipf_skew=1.2",
            ),
        )
        self.assertEqual(zipf_shared.returncode, 0, zipf_shared.stdout)

        # Non-positive zipf_skew is ignored when Zipf is not selected.
        for test, extra in [
            ("offload", ("--zipf_skew=0",)),
            ("load", ("--pattern=uniform", "--zipf_skew=0")),
        ]:
            with self.subTest(non_zipf_test=test, extra=extra):
                ok = self.bench("bucket", test, extra=extra)
                self.assertEqual(ok.returncode, 0, ok.stdout)

        # Unknown pattern and non-positive zipf_skew (with --pattern=zipf) fail fast.
        for bad_flags, token in [
            (("--pattern=invalid_pat",), "--pattern"),
            (("--pattern=zipf", "--zipf_skew=0"), "--zipf_skew"),
            (("--pattern=zipf", "--zipf_skew=-2"), "--zipf_skew"),
        ]:
            with self.subTest(bad_flags=bad_flags):
                res = self.bench("bucket", "load", extra=bad_flags)
                self.assertEqual(res.returncode, 1, res.stdout)
                self.assertIn(token, res.stdout)
                self.assertNotIn("Benchmark directories:", res.stdout)

    def test_flush_between_ops_and_removed_hotset_ratio_fail_fast(self):
        flush_res = self.bench("bucket", "offload", extra=("--flush_between_ops=true",))
        self.assertEqual(flush_res.returncode, 1, flush_res.stdout)
        self.assertIn("--flush_between_ops", flush_res.stdout)
        self.assertNotIn("Benchmark directories:", flush_res.stdout)

        hotset_res = self.bench("bucket", "load", extra=("--hotset_ratio=0.5",))
        self.assertNotEqual(hotset_res.returncode, 0, hotset_res.stdout)


if __name__ == "__main__":
    unittest.main()
