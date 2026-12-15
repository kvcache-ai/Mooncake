"""CLI regression tests for the built storage_backend_bench executable."""

import os
from pathlib import Path
import resource
import signal
import subprocess
import tempfile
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


if __name__ == "__main__":
    unittest.main()
