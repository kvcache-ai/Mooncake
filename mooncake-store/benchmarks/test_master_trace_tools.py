#!/usr/bin/env python3
import copy
import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

BENCH_DIR = Path(__file__).resolve().parent
GATE_PATH = BENCH_DIR / "master_trace_gate.py"
RUNNER_PATH = BENCH_DIR / "master_trace_runner.py"
CONVERTER_PATH = BENCH_DIR / "tools" / "trace_to_profile.py"
SUITE_PATH = BENCH_DIR / "tools" / "run_suite.py"
PROFILE_DIR = BENCH_DIR / "profiles"


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


RUNNER = load_module("master_trace_runner", RUNNER_PATH)


def sample_report(**overrides):
    report = {
        "benchmark": "master_trace",
        "model": "fast25-toolagent",
        "profile_hash": "63018421c2224086",
        "seed": 42,
        "amplify": 2,
        "object_bytes": 24576,
        "key_bytes": 64,
        "keys_per_clone": 183300,
        "read_hit_ratio": 0.5525,
        "speed": 0,
        "clone_spread_us": 1000,
        "segment_bytes": 64 * 1024**3,
        "allow_eviction": False,
        "planned_ops": 19380,
        "completed_ops": 19380,
        "attempted_ops": 19380,
        "read_attempts": 488,
        "read_evicted": 0,
        "read_evicted_ratio": 0.0,
        "keys_planned": 2146154,
        "keys_total": 2146154,
        "failed_ops": 0,
        "errors": 0,
        "missing": 0,
        "read_evicted_keys": 0,
        "missed_deadlines": 0,
        "seconds": 15.0,
        "ops_per_second": 1292.0,
        "keys_per_second": 143076.0,
        "put_ops": 8894,
        "put_keys": 2146154,
        "get_ops": 488,
        "get_keys": 119080,
        "exist_ops": 9998,
        "exist_keys": 6936306,
        "exist_not_found": 2859112,
        "put_latency_us": {
            "count": 8894,
            "mean": 2150.0,
            "p50": 2100.0,
            "p95": 3000.0,
            "p99": 3400.0,
        },
        "get_latency_us": {
            "count": 488,
            "mean": 570.0,
            "p50": 540.0,
            "p95": 800.0,
            "p99": 880.0,
        },
        "exist_latency_us": {
            "count": 9998,
            "mean": 990.0,
            "p50": 370.0,
            "p95": 7100.0,
            "p99": 11800.0,
        },
    }
    report.update(overrides)
    return report


def run_gate(baseline, current, extra_args=()):
    with tempfile.TemporaryDirectory() as td:
        bp = Path(td) / "baseline.json"
        cp = Path(td) / "current.json"
        bp.write_text(json.dumps(baseline), encoding="utf-8")
        cp.write_text(json.dumps(current), encoding="utf-8")
        return subprocess.run(
            [
                sys.executable,
                str(GATE_PATH),
                "--baseline",
                str(bp),
                "--current",
                str(cp),
                *extra_args,
            ],
            capture_output=True,
            text=True,
            check=False,
        )


class TestProfiles(unittest.TestCase):
    def check_profile(self, name):
        profile = json.loads((PROFILE_DIR / f"{name}.json").read_text(encoding="utf-8"))
        self.assertEqual(profile["format"], "mooncake-master-profile-v1")
        self.assertEqual(profile["model"], name)
        self.assertTrue(profile["desensitized"])
        self.assertGreaterEqual(profile["key_bytes"], 24)
        self.assertGreater(profile["object_bytes"], 0)
        self.assertGreater(profile["keys_per_clone"], 0)
        self.assertLess(profile["read_hit_ratio"] + profile["prefix_probe_ratio"], 0.95)
        for field in ("put_batch_pmf", "get_batch_pmf", "prefix_probe_pmf"):
            self.assertTrue(profile[field])
            for entry in profile[field]:
                self.assertGreater(entry["size"], 0)
                self.assertGreater(entry["weight"], 0)
        return profile

    def test_profiles_are_valid(self):
        coldfill = self.check_profile("qwen3.5-9b-coldfill")
        self.assertLessEqual(coldfill["read_hit_ratio"], 0.1)
        expected = {
            "fast25-toolagent": (0.50, 0.60),
            "fast25-synthetic": (0.60, 0.70),
            "fast25-conversation": (0.30, 0.40),
        }
        for name, (low, high) in expected.items():
            profile = self.check_profile(name)
            self.assertGreaterEqual(profile["read_hit_ratio"], low)
            self.assertLessEqual(profile["read_hit_ratio"], high)
            self.assertIn("provenance", profile)
            self.assertTrue(profile["provenance"]["trace_sha256"])


class TestRunnerPlan(unittest.TestCase):
    def parse(self, *extra):
        return RUNNER.build_parser().parse_args(
            [
                "--base-master",
                "base",
                "--current-master",
                "current",
                "--bench",
                "bench",
                "--result-dir",
                "out",
                *extra,
            ]
        )

    def test_defaults_reproduce_the_trace_run(self):
        args = self.parse()
        self.assertEqual(args.model, "fast25-toolagent")
        self.assertEqual(args.segment_bytes, 4 * 1024**3)
        self.assertEqual(args.eviction_high_watermark_ratio, 0.7)
        self.assertEqual(args.eviction_worker_threads, 4)
        self.assertTrue(args.allow_eviction)
        self.assertIsNone(args.read_hit_ratio)

    def test_allow_eviction_flag(self):
        self.assertFalse(self.parse("--no-allow-eviction").allow_eviction)

    def test_capacity_requires_room_for_a_whole_clone(self):
        profile = RUNNER.load_profile(PROFILE_DIR, "qwen3.5-9b-coldfill")
        with self.assertRaises(SystemExit):
            RUNNER.validate_capacity(
                self.parse("--no-allow-eviction", "--segment-bytes", str(16 * 1024**3)),
                profile,
            )
        RUNNER.validate_capacity(
            self.parse(
                "--no-allow-eviction",
                "--segment-bytes",
                str(64 * 1024**3),
                "--eviction-high-watermark-ratio",
                "1.0",
            ),
            profile,
        )

    def test_eviction_needs_a_watermark_below_one(self):
        profile = RUNNER.load_profile(PROFILE_DIR, "qwen3.5-9b-coldfill")
        with self.assertRaises(SystemExit):
            RUNNER.validate_capacity(
                self.parse("--eviction-high-watermark-ratio", "1.0"), profile
            )

    def test_rejects_incomplete_profile(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "broken-example.json"
            path.write_text(json.dumps({"keys_per_clone": 10}), encoding="utf-8")
            with self.assertRaises(SystemExit):
                RUNNER.load_profile(td, "broken-example")
            path.write_text(
                json.dumps({"keys_per_clone": 10, "object_bytes": 24576}),
                encoding="utf-8",
            )
            with self.assertRaises(SystemExit):
                RUNNER.load_profile(td, "broken-example")

    def test_read_hit_ratio_ceiling_follows_the_profile(self):
        profile = RUNNER.load_profile(PROFILE_DIR, "fast25-toolagent")
        limit = 0.95 - profile["prefix_probe_ratio"]
        RUNNER.validate_read_ratio(
            self.parse("--read-hit-ratio", repr(limit - 0.01)), profile
        )
        for bad in (repr(limit), "1.0", "-0.1"):
            with self.assertRaises(SystemExit):
                RUNNER.validate_read_ratio(self.parse("--read-hit-ratio", bad), profile)


class TestGate(unittest.TestCase):
    def test_strict_pass_gates_all_three_ops(self):
        base = sample_report()
        proc = run_gate(base, copy.deepcopy(base))
        self.assertEqual(proc.returncode, 0, proc.stderr)
        out = json.loads(proc.stdout)
        self.assertTrue(out["passed"])
        self.assertEqual(out["verdict"], "pass")
        self.assertEqual(out["gated_ops"], ["put", "get", "exist"])
        self.assertEqual(out["advisory_ops"], [])
        self.assertEqual(out["baseline_ops_per_second"], 1292.0)
        self.assertEqual(out["op_metrics"]["put"]["baseline_p50_us"], 2100.0)

    def test_fails_on_rps_drop_or_p50_regression(self):
        base = sample_report()
        slow_rps = sample_report(ops_per_second=base["ops_per_second"] * 0.85)
        self.assertEqual(run_gate(base, slow_rps).returncode, 1)

        slow_get = sample_report()
        slow_get["get_latency_us"]["p50"] *= 1.15
        self.assertEqual(run_gate(base, slow_get).returncode, 1)

    def test_fails_on_p99_tail_regression(self):
        base = sample_report()
        slow_tail = sample_report()
        slow_tail["exist_latency_us"]["p99"] *= 1.4
        proc = run_gate(base, slow_tail)
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(json.loads(proc.stdout)["verdict"], "regression")

        inside_limit = sample_report()
        inside_limit["exist_latency_us"]["p99"] *= 1.15
        self.assertEqual(run_gate(base, inside_limit).returncode, 0)

    def test_noise_wider_than_the_delta_is_inconclusive(self):
        base = sample_report(runs_ops_per_second=[1200.0, 1292.0, 1420.0])
        noisy = sample_report(
            ops_per_second=1292.0 * 0.88,
            runs_ops_per_second=[1050.0, 1136.0, 1260.0],
        )
        proc = run_gate(base, noisy)
        self.assertEqual(proc.returncode, 3)
        out = json.loads(proc.stdout)
        self.assertEqual(out["verdict"], "inconclusive")
        self.assertGreater(out["rps_spread_pct"], out["rps_drop_pct"])

    def test_regression_wider_than_the_noise_still_fails(self):
        base = sample_report(runs_ops_per_second=[1200.0, 1292.0, 1420.0])
        slow = sample_report(
            ops_per_second=1292.0 * 0.70,
            runs_ops_per_second=[1180.0, 1290.0, 1400.0],
        )
        self.assertEqual(run_gate(base, slow).returncode, 1)

    def test_evicted_read_share_shift_is_inconclusive(self):
        base = sample_report(
            allow_eviction=True,
            completed_ops=19300,
            read_attempts=488,
            read_evicted=80,
            get_ops=408,
        )
        shifted = sample_report(
            allow_eviction=True,
            completed_ops=19200,
            read_attempts=488,
            read_evicted=180,
            get_ops=308,
        )
        proc = run_gate(base, shifted)
        self.assertEqual(proc.returncode, 3)
        out = json.loads(proc.stdout)
        self.assertEqual(out["read_evicted_verdict"], "inconclusive")
        self.assertAlmostEqual(out["baseline_read_evicted_pct"], 16.393, places=3)
        self.assertAlmostEqual(out["current_read_evicted_pct"], 36.885, places=3)

    def test_low_sample_op_is_advisory(self):
        base = sample_report(get_ops=5, read_attempts=5)
        cur = sample_report(get_ops=5, read_attempts=5)
        cur["get_latency_us"]["p50"] *= 1.5
        proc = run_gate(base, cur)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        out = json.loads(proc.stdout)
        self.assertEqual(out["gated_ops"], ["put", "exist"])
        self.assertEqual(out["advisory_ops"], ["get"])
        self.assertTrue(out["p50_ok"])
        self.assertTrue(out["p99_ok"])

    def test_rejects_plan_mismatch_and_malformed_fields(self):
        base = sample_report()
        self.assertEqual(run_gate(base, sample_report(seed=99)).returncode, 2)
        self.assertEqual(
            run_gate(base, sample_report(read_hit_ratio=0.7)).returncode, 2
        )
        self.assertEqual(run_gate(base, sample_report(errors=False)).returncode, 2)
        bad_split = sample_report(read_attempts=500, get_ops=488, read_evicted=0)
        self.assertEqual(run_gate(base, bad_split).returncode, 2)
        bad_attempted = sample_report(attempted_ops=19370)
        self.assertEqual(run_gate(base, bad_attempted).returncode, 2)

    def test_eviction_mode_allows_evicted_reads_and_forbids_mixing(self):
        ev_base = sample_report(
            allow_eviction=True,
            completed_ops=19300,
            read_attempts=488,
            read_evicted=80,
            get_ops=408,
            read_evicted_keys=12,
        )
        ev_cur = sample_report(
            allow_eviction=True,
            completed_ops=19290,
            read_attempts=488,
            read_evicted=90,
            get_ops=398,
            read_evicted_keys=18,
        )
        proc = run_gate(ev_base, ev_cur, ("--max-read-evicted-pct", "5"))
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(run_gate(sample_report(), ev_base).returncode, 2)


class TestRunnerHelpers(unittest.TestCase):
    def test_aggregate_keeps_per_run_series_for_spread(self):
        results = [
            sample_report(ops_per_second=1200.0, read_evicted=80, get_ops=408),
            sample_report(ops_per_second=1300.0, read_evicted=100, get_ops=388),
            sample_report(ops_per_second=1250.0, read_evicted=90, get_ops=398),
        ]
        agg = RUNNER.aggregate(results)
        self.assertEqual(agg["runs_ops_per_second"], [1200.0, 1300.0, 1250.0])
        self.assertEqual(agg["runs_read_attempts"], [488, 488, 488])
        self.assertEqual(agg["runs_read_evicted"], [80, 100, 90])
        self.assertEqual(len(agg["runs_read_evicted_pct"]), 3)
        self.assertAlmostEqual(agg["runs_read_evicted_pct"][0], 16.393, places=3)
        self.assertEqual(len(agg["runs_put_p50_us"]), 3)
        self.assertEqual(agg["runs_put_p50_us"][0], 2100.0)

    def test_validate_single_run_rejects_foreign_report(self):
        with self.assertRaises(RuntimeError):
            RUNNER.validate_single_run({"benchmark": "master_memory"}, "base", 0)

    def test_parser_accepts_the_gate_tolerances(self):
        args = TestRunnerPlan().parse()
        self.assertEqual(args.max_p99_increase_pct, 25.0)
        self.assertEqual(args.max_read_evicted_pct, 1.0)

    def test_aggregate_preserves_min_completed_and_max_evicted(self):
        r0 = sample_report(
            allow_eviction=True,
            completed_ops=19300,
            read_attempts=488,
            read_evicted=80,
            get_ops=408,
            read_evicted_keys=12,
            ops_per_second=1200.0,
        )
        r1 = sample_report(
            allow_eviction=True,
            completed_ops=19280,
            read_attempts=488,
            read_evicted=100,
            get_ops=388,
            read_evicted_keys=18,
            ops_per_second=1300.0,
        )
        r2 = sample_report(
            allow_eviction=True,
            completed_ops=19290,
            read_attempts=488,
            read_evicted=90,
            get_ops=398,
            read_evicted_keys=14,
            ops_per_second=1250.0,
        )
        agg = RUNNER.aggregate([r0, r1, r2])
        self.assertEqual(agg["completed_ops"], 19280)
        self.assertEqual(agg["attempted_ops"], 19380)
        self.assertEqual(agg["read_evicted"], 100)
        self.assertEqual(agg["read_evicted_keys"], 18)
        self.assertEqual(agg["completed_ops"] + agg["read_evicted"], 19380)
        self.assertEqual(agg["ops_per_second"], 1250.0)
        self.assertEqual(agg["get_ops"], 388)

    def test_validate_single_run_catches_short_run(self):
        bad = sample_report(attempted_ops=1000)
        with self.assertRaises(RuntimeError):
            RUNNER.validate_single_run(bad, "base", 0)


class TestConverter(unittest.TestCase):
    def write_trace(self, directory):
        rows = [
            {"timestamp": 0, "hash_ids": [0, 1, 2, 3]},
            {"timestamp": 10, "hash_ids": [0, 1, 2, 3]},
            {"timestamp": 20, "hash_ids": [0, 1, 2, 3, 4]},
            {"timestamp": 40, "hash_ids": [0, 1, 2, 3, 4, 5]},
        ]
        path = Path(directory) / "trace.jsonl"
        text = "\n".join(json.dumps(row) for row in rows) + "\n"
        path.write_text(text, encoding="utf-8")
        return path

    def run_converter(self, trace, out, *extra):
        return subprocess.run(
            [
                sys.executable,
                str(CONVERTER_PATH),
                "--trace",
                str(trace),
                "--out",
                str(out),
                "--name",
                "tiny-trace",
                *extra,
            ],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_replays_a_trace_into_a_valid_profile(self):
        with tempfile.TemporaryDirectory() as td:
            trace = self.write_trace(td)
            out = Path(td) / "profiles"
            completed = self.run_converter(trace, out)
            self.assertEqual(completed.returncode, 0, completed.stderr)
            profile = json.loads((out / "tiny-trace.json").read_text(encoding="utf-8"))
            self.assertEqual(profile["format"], "mooncake-master-profile-v1")
            self.assertEqual(profile["model"], "tiny-trace")
            self.assertTrue(profile["desensitized"])
            # 13 个命中键对 6 个新键
            self.assertAlmostEqual(profile["read_hit_ratio"], 13 / 19, places=4)
            self.assertEqual(profile["keys_per_clone"], 6)
            self.assertEqual(profile["prefix_probe_ratio"], 0.0)
            self.assertGreater(profile["hot_key_fraction"], 0)
            self.assertEqual(profile["provenance"]["rows"], 4)
            self.assertTrue(profile["provenance"]["trace_sha256"])

    def test_l3_filter_requires_a_session_field(self):
        with tempfile.TemporaryDirectory() as td:
            trace = self.write_trace(td)
            completed = self.run_converter(trace, Path(td) / "out", "--l3-filter")
            self.assertEqual(completed.returncode, 2)
            self.assertIn("--session-field", completed.stderr)

    def test_mix_check_rejects_a_wrong_expectation(self):
        with tempfile.TemporaryDirectory() as td:
            trace = self.write_trace(td)
            completed = self.run_converter(
                trace,
                Path(td) / "out",
                "--expect-key",
                "45:55",
                "--max-mix-delta",
                "0.05",
            )
            self.assertEqual(completed.returncode, 2)
            self.assertIn("read share", completed.stderr)


class TestSuite(unittest.TestCase):
    def test_worst_verdict_ranks_invalid_above_pass(self):
        suite = load_module("run_suite", SUITE_PATH)
        self.assertEqual(suite.worst_verdict(["pass", "pass"]), "pass")
        self.assertEqual(suite.worst_verdict(["pass", "inconclusive"]), "inconclusive")
        self.assertEqual(
            suite.worst_verdict(["inconclusive", "regression"]), "regression"
        )
        self.assertEqual(suite.worst_verdict(["regression", "invalid"]), "invalid")
        self.assertEqual(suite.VERDICT_EXIT[suite.worst_verdict(["invalid"])], 2)


if __name__ == "__main__":
    unittest.main()
