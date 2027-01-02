#!/usr/bin/env python3
import copy
import importlib.util
import io
import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import patch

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
CONVERTER = load_module("trace_to_profile", CONVERTER_PATH)


def sample_report(**overrides):
    report = {
        "benchmark": "master_trace",
        "model": "fast25-toolagent",
        "profile_hash": "63018421c2224086",
        "seed": 42,
        "amplify": 2,
        "object_bytes": 24576,
        "key_bytes": 64,
        "keys_per_clone": 1000000,
        "read_hit_ratio": 0.5027,
        "speed": 0,
        "clone_spread_us": 1000,
        "segment_bytes": 16 * 1024**3,
        "allow_eviction": True,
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


def evicted_report(evicted, **overrides):
    # A report whose read batches split into issued gets and evicted reads.
    report = sample_report(
        attempted_ops=19380,
        completed_ops=19380 - evicted,
        read_attempts=488,
        read_evicted=evicted,
        get_ops=488 - evicted,
        **overrides,
    )
    # The gate ties the latency sample count to the issued get count.
    report["get_latency_us"] = dict(report["get_latency_us"], count=488 - evicted)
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
        self.assertEqual(profile["object_bytes"], 24576)
        self.assertGreater(profile["keys_per_clone"], 0)
        self.assertLess(profile["read_hit_ratio"] + profile["prefix_probe_ratio"], 0.95)
        for field in ("put_batch_pmf", "get_batch_pmf", "prefix_probe_pmf"):
            self.assertTrue(profile[field])
            for entry in profile[field]:
                self.assertGreater(entry["size"], 0)
                self.assertGreater(entry["weight"], 0)
        # Every steady-state profile has to fill past a 16 GiB segment's
        # watermark, otherwise the default run never evicts.
        clone_bytes = profile["keys_per_clone"] * profile["object_bytes"]
        self.assertGreater(clone_bytes, 16 * 1024**3 * 0.7)
        return profile

    def test_profiles_are_valid(self):
        coldfill = self.check_profile("qwen3.5-9b-coldfill")
        self.assertLessEqual(coldfill["read_hit_ratio"], 0.1)
        expected = {
            "fast25-toolagent": (0.45, 0.55),
            "fast25-synthetic": (0.25, 0.35),
            "fast25-conversation": (0.45, 0.55),
            "qwen-bailian-tob": (0.45, 0.65),
            "freeinference-agent": (0.28, 0.38),
        }
        for name, (low, high) in expected.items():
            profile = self.check_profile(name)
            self.assertGreaterEqual(profile["read_hit_ratio"], low)
            self.assertLessEqual(profile["read_hit_ratio"], high)
            self.assertEqual(profile["keys_per_clone"], 1000000)
            self.assertEqual(profile["amplify_for_100m"], 100)
            provenance = profile["provenance"]
            self.assertTrue(provenance["trace_sha256"])
            self.assertEqual(provenance["page_tokens"], 64)
            self.assertEqual(provenance["keys_per_clone"], 1000000)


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
        self.assertEqual(args.segment_bytes, 16 * 1024**3)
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

    def test_eviction_needs_a_segment_it_can_fill(self):
        profile = RUNNER.load_profile(PROFILE_DIR, "fast25-toolagent")
        # 1M keys at 24 KiB is 22.89 GiB; a 64 GiB segment never reaches the
        # 0.7 watermark, so the default run would silently stop evicting.
        with self.assertRaises(SystemExit):
            RUNNER.validate_capacity(
                self.parse("--segment-bytes", str(64 * 1024**3)), profile
            )
        RUNNER.validate_capacity(
            self.parse("--segment-bytes", str(16 * 1024**3)), profile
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
        base = evicted_report(80)
        shifted = evicted_report(180)
        proc = run_gate(base, shifted)
        self.assertEqual(proc.returncode, 3)
        out = json.loads(proc.stdout)
        self.assertEqual(out["read_evicted_verdict"], "inconclusive")
        self.assertAlmostEqual(out["baseline_read_evicted_pct"], 16.393, places=3)
        self.assertAlmostEqual(out["current_read_evicted_pct"], 36.885, places=3)

    def test_latency_regression_requires_comparable_eviction_shares(self):
        base = evicted_report(0)
        current = evicted_report(5)
        current["put_latency_us"]["p99"] *= 1.3

        proc = run_gate(base, current)
        self.assertEqual(proc.returncode, 3, proc.stderr)
        out = json.loads(proc.stdout)
        self.assertEqual(out["verdict"], "inconclusive")
        self.assertEqual(out["op_metrics"]["put"]["p99_verdict"], "regression")

        comparable = run_gate(base, current, ("--max-read-evicted-pct", "2"))
        self.assertEqual(comparable.returncode, 1, comparable.stderr)

    def test_evicted_shift_stays_inconclusive_however_noisy(self):
        # 1.0% -> 5.1% is a 4.1 point shift; a relative spread of these three
        # samples would be ~33%, and a wide spread must not turn the shift into
        # a pass, so only the point tolerance may decide.
        base = evicted_report(
            5, runs_read_evicted_pct=[1.0, 1.2, 1.4], runs_read_evicted=[5, 6, 7]
        )
        current = evicted_report(
            25, runs_read_evicted_pct=[5.0, 5.1, 5.2], runs_read_evicted=[24, 25, 26]
        )
        proc = run_gate(base, current)
        self.assertEqual(proc.returncode, 3)
        out = json.loads(proc.stdout)
        self.assertEqual(out["read_evicted_verdict"], "inconclusive")
        self.assertLess(out["read_evicted_spread_pct"], 1.0)

    def test_non_positive_p99_is_invalid(self):
        base = sample_report()
        base["exist_latency_us"]["p99"] = 0.0
        cur = copy.deepcopy(base)
        cur["exist_latency_us"]["p99"] = 999999.0
        proc = run_gate(base, cur)
        self.assertEqual(proc.returncode, 2)
        self.assertIn("p99 must be positive", proc.stderr)

    def test_latency_sample_count_decides_the_gate(self):
        # Aggregated reports take the median of each field separately, so the
        # op count and the latency count can drift; the gate decides on the
        # samples the latency distribution actually holds.
        base = sample_report()
        base["get_latency_us"] = dict(base["get_latency_us"], count=5)
        proc = run_gate(base, sample_report())
        self.assertEqual(proc.returncode, 0, proc.stderr)
        out = json.loads(proc.stdout)
        self.assertEqual(out["advisory_ops"], ["get"])

    def test_low_sample_op_is_advisory(self):
        base = sample_report(get_ops=5, read_attempts=5)
        base["get_latency_us"] = dict(base["get_latency_us"], count=5)
        cur = copy.deepcopy(base)
        cur["get_latency_us"]["p50"] *= 1.5
        proc = run_gate(base, cur)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        out = json.loads(proc.stdout)
        self.assertEqual(out["gated_ops"], ["put", "exist"])
        self.assertEqual(out["advisory_ops"], ["get"])
        self.assertTrue(out["p50_ok"])
        self.assertTrue(out["p99_ok"])

    def test_inconclusive_latency_is_not_reported_as_ok(self):
        base = sample_report(runs_get_p50_us=[500.0, 600.0, 700.0])
        cur = copy.deepcopy(base)
        cur["get_latency_us"]["p50"] = 700.0
        proc = run_gate(base, cur)
        self.assertEqual(proc.returncode, 3)
        out = json.loads(proc.stdout)
        self.assertEqual(out["op_metrics"]["get"]["p50_verdict"], "inconclusive")
        self.assertFalse(out["p50_ok"])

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
        ev_base = evicted_report(80, read_evicted_keys=12)
        ev_cur = evicted_report(90, read_evicted_keys=18)
        proc = run_gate(ev_base, ev_cur, ("--max-read-evicted-pct", "5"))
        self.assertEqual(proc.returncode, 0, proc.stderr)
        mixed = sample_report(allow_eviction=False)
        self.assertEqual(run_gate(mixed, ev_base).returncode, 2)


class TestRunnerHelpers(unittest.TestCase):
    def test_mixed_rerun_leaves_no_previous_comparison(self):
        with tempfile.TemporaryDirectory() as td:
            paths = [
                Path(td) / name
                for name in ("baseline.json", "current.json", "gate.json")
            ]
            for path in paths:
                path.write_text("{}", encoding="utf-8")
            argv = [
                str(RUNNER_PATH),
                f"--base-master={sys.executable}",
                f"--current-master={sys.executable}",
                f"--bench={sys.executable}",
                f"--result-dir={td}",
                "--runs=3",
            ]
            rows = [sample_report() for _ in range(6)]
            rows[-1]["seed"] += 1
            with (
                patch.object(sys, "argv", argv),
                patch.object(RUNNER, "install_signal_handlers"),
                patch.object(RUNNER, "port_free", return_value=True),
                patch.object(RUNNER, "run_once", side_effect=rows),
                patch.object(subprocess, "run", side_effect=AssertionError("gate ran")),
                redirect_stderr(io.StringIO()) as stderr,
                self.assertRaises(SystemExit) as exc,
            ):
                RUNNER.main()
            self.assertEqual(exc.exception.code, 2)
            self.assertIn("current run 2: seed", stderr.getvalue())
            for path in paths:
                self.assertFalse(path.exists(), path)

    def test_aggregate_rejects_profile_changes_in_either_direction(self):
        a = sample_report()
        b = sample_report(profile_hash="13a1e8de5ddd3c07")
        # The first planned count can match the minimum attempted count in
        # one direction only. Neither order makes the profiles comparable.
        for field in ("planned_ops", "attempted_ops", "completed_ops", "put_ops"):
            b[field] += 1
        b["put_latency_us"]["count"] += 1

        # A swap halfway through three interleaved rounds gives ABB / AAB
        # or BAA / BBA on the base and current sides respectively.
        for first, other in ((a, b), (b, a)):
            for index in (1, 2):
                with self.subTest(first=first["profile_hash"], index=index):
                    rows = [first] * index + [other] * (3 - index)
                    with self.assertRaisesRegex(
                        ValueError, f"run {index}.*profile_hash"
                    ):
                        RUNNER.aggregate(rows)

    def test_aggregate_rejects_changed_or_missing_plan_fields(self):
        a = sample_report()
        for field, value in (
            ("profile_hash", "13a1e8de5ddd3c07"),
            ("seed", 99),
            ("read_hit_ratio", 0.7),
            ("allow_eviction", False),
        ):
            with self.subTest(field=field):
                with self.assertRaisesRegex(ValueError, f"run 1.*{field}"):
                    RUNNER.aggregate([a, sample_report(**{field: value}), a])

        missing = sample_report()
        del missing["profile_hash"]
        for index in (0, 2):
            with self.subTest(missing=index):
                with self.assertRaisesRegex(
                    ValueError, f"run {index}.*missing.*profile_hash"
                ):
                    RUNNER.aggregate([a] * index + [missing])

    def test_aggregate_keeps_per_run_series_for_spread(self):
        results = [
            evicted_report(80, ops_per_second=1200.0),
            evicted_report(100, ops_per_second=1300.0),
            evicted_report(90, ops_per_second=1250.0),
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

    def test_aggregate_takes_the_median_evicted_and_derives_issued_counts(self):
        results = [
            evicted_report(80, read_evicted_keys=12, ops_per_second=1200.0),
            evicted_report(100, read_evicted_keys=18, ops_per_second=1300.0),
            evicted_report(90, read_evicted_keys=14, ops_per_second=1250.0),
        ]
        agg = RUNNER.aggregate(results)
        self.assertEqual(agg["attempted_ops"], 19380)
        self.assertEqual(agg["read_attempts"], 488)
        self.assertEqual(agg["read_evicted"], 90)
        self.assertEqual(agg["read_evicted_keys"], 18)
        # The issued counts follow from the median instead of an independent min.
        self.assertEqual(agg["get_ops"], 398)
        self.assertEqual(agg["completed_ops"], 19290)
        self.assertEqual(agg["completed_ops"] + agg["read_evicted"], 19380)
        self.assertEqual(agg["ops_per_second"], 1250.0)

    def test_validate_single_run_catches_short_run(self):
        bad = sample_report(attempted_ops=1000)
        with self.assertRaises(RuntimeError):
            RUNNER.validate_single_run(bad, "base", 0)

    def test_validate_single_run_catches_missing_latency_samples(self):
        bad = sample_report()
        bad["get_latency_us"] = dict(bad["get_latency_us"], count=7)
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
                "--trace-block-tokens",
                "64",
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
            completed = self.run_converter(trace, out, "--global-share", "1.0")
            self.assertEqual(completed.returncode, 0, completed.stderr)
            profile = json.loads((out / "tiny-trace.json").read_text(encoding="utf-8"))
            self.assertEqual(profile["format"], "mooncake-master-profile-v1")
            self.assertEqual(profile["model"], "tiny-trace")
            self.assertTrue(profile["desensitized"])
            # Three read batches against three write batches, so the per-batch
            # probability is 0.5 whatever the key counts are.
            self.assertAlmostEqual(profile["read_hit_ratio"], 0.5, places=4)
            self.assertEqual(profile["keys_per_clone"], 6)
            self.assertEqual(profile["prefix_probe_ratio"], 0.0)
            self.assertGreater(profile["hot_key_fraction"], 0)
            self.assertEqual(profile["provenance"]["rows"], 4)
            self.assertTrue(profile["provenance"]["trace_sha256"])
            self.assertEqual(profile["provenance"]["replay_write_keys"], 6)

    def test_batch_ratio_reproduces_the_key_share(self):
        with tempfile.TemporaryDirectory() as td:
            trace = self.write_trace(td)
            out = Path(td) / "profiles"
            completed = self.run_converter(trace, out, "--global-share", "1.0")
            self.assertEqual(completed.returncode, 0, completed.stderr)
            profile = json.loads((out / "tiny-trace.json").read_text(encoding="utf-8"))
            provenance = profile["provenance"]
            ratio = profile["read_hit_ratio"]
            self.assertAlmostEqual(ratio, provenance["read_share_batch"], places=4)
            implied = (
                ratio
                * provenance["mean_get_batch"]
                / ((1.0 - ratio) * provenance["mean_put_batch"])
            )
            self.assertAlmostEqual(
                implied / (1.0 + implied), provenance["read_share_key"], places=2
            )

    def test_prefix_break_writes_the_miss_suffix(self):
        replay = CONVERTER.GatewayReplay(1.0, 0)
        hits, new_keys = replay.resolve([0, 1, 2, 3], None, 0)
        self.assertEqual((len(hits), new_keys), (0, 4))
        hits, new_keys = replay.resolve([0, 99, 2, 3], None, 1)
        self.assertEqual((len(hits), new_keys), (1, 3))

    def test_l1_l2_hits_absorb_before_the_l3(self):
        replay = CONVERTER.FilteredReplay(8, 0.03, 1.0, 0.5, distinct=1000, seed=42)
        blocks = list(range(1, 11))
        hits, new_keys = replay.resolve(blocks, "session-a", 0)
        self.assertEqual((len(hits), new_keys), (0, 10))
        # The node that served the request keeps it, so the repeat turn never
        # reaches L3 and records no read.
        hits, new_keys = replay.resolve(blocks, "session-a", 1)
        self.assertEqual((len(hits), new_keys), (0, 0))

    def test_l3_serves_the_node_a_session_moved_to(self):
        # One session, no stickiness: the second turn has to land on the other
        # node, whose local L1/L2 missed, so the L3 is what serves it.
        replay = CONVERTER.FilteredReplay(2, 0.5, 0.0, 1.0, distinct=1000, seed=1)
        hits, new_keys = replay.resolve([1, 2, 3], "session-a", 0)
        self.assertEqual((len(hits), new_keys), (0, 3))
        first_node = replay.owner["session-a"]
        hits, new_keys = replay.resolve([1, 2, 3], "session-a", 1)
        self.assertNotEqual(replay.owner["session-a"], first_node)
        self.assertEqual((len(hits), new_keys), (3, 0))

    def test_zero_nodes_is_rejected(self):
        with tempfile.TemporaryDirectory() as td:
            trace = self.write_trace(td)
            completed = self.run_converter(
                trace,
                Path(td) / "out",
                "--l3-filter",
                "--session-field",
                "chat_id",
                "--nodes",
                "0",
            )
            self.assertEqual(completed.returncode, 2)
            self.assertIn("--nodes", completed.stderr)

    def test_hot_fraction_is_measured_against_written_keys(self):
        # 80% of the hits sit on one key; the hot window is a share of the keys
        # the plan writes, not a share of the keys that were hit.
        self.assertEqual(CONVERTER.hot_fraction({1: 90, 2: 10}, 1000), 0.001)

    def test_hot_fraction_counts_pages_in_expanded_blocks(self):
        with tempfile.TemporaryDirectory() as td:
            trace = Path(td) / "trace.jsonl"
            trace.write_text('{"hash_ids": [0, 1, 2, 3, 4]}\n' * 2, encoding="utf-8")
            out = Path(td) / "profiles"
            completed = self.run_converter(
                trace, out, "--global-share", "1.0", "--trace-block-tokens", "512"
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)
            profile = json.loads((out / "tiny-trace.json").read_text(encoding="utf-8"))
            self.assertEqual(profile["provenance"]["replay_write_keys"], 40)
            self.assertEqual(profile["hot_key_fraction"], 0.8)

    def test_hot_fraction_can_stop_inside_a_block(self):
        # 26 of 32 hits need all eight pages with frequency 3 and two with 1.
        self.assertEqual(CONVERTER.hot_fraction({1: 3, 2: 1}, 16, 8.0), 0.625)
        self.assertEqual(CONVERTER.hot_fraction({}, 16, 8.0), 0.15)
        self.assertEqual(CONVERTER.hot_fraction({1: 0}, 16), 0.15)

    def test_hot_counts_preserve_large_block_ids_in_both_replays(self):
        for blocks in ([0, 1], [2**53, 2**53 + 1]):
            for replay in (
                CONVERTER.GatewayReplay(1.0, 2),
                CONVERTER.FilteredReplay(2, 0.5, 1.0, 1.0, 2, 42),
            ):
                rows = [({}, blocks)] * 2
                stats = CONVERTER.summarize(rows, replay, 1, 0, 0, 1.0)
                self.assertEqual(stats["read_access"], dict.fromkeys(blocks, 1))

    def test_fractional_scale_keeps_existing_buckets(self):
        rows = [({}, [0, 1, 2, 3, 4])] * 2
        replay = CONVERTER.GatewayReplay(1.0, 5)
        stats = CONVERTER.summarize(rows, replay, 1, 0, 0, 0.25)
        self.assertEqual(stats["read_access"], {0: 4, 1: 1})

    def test_l3_filter_requires_a_session_field_on_a_flat_trace(self):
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

    def write_session_trace(self, directory):
        rows = [
            {
                "session_id": "a",
                "requests": [
                    {
                        "start_ms": 0,
                        "block_ids": [0, 1, 2],
                        "tool_calls": [
                            {
                                "subagent": {
                                    "requests": [
                                        {"start_ms": 500, "block_ids": [9, 10]}
                                    ]
                                }
                            }
                        ],
                    },
                    {"start_ms": 1000, "block_ids": [0, 1, 2, 3]},
                ],
            },
            {
                "session_id": "b",
                "requests": [
                    {"start_ms": 2000, "block_ids": [0, 1, 2, 3]},
                    {"start_ms": 3000, "block_ids": [7, 8]},
                ],
            },
        ]
        path = Path(directory) / "sessions.jsonl"
        text = "\n".join(json.dumps(row) for row in rows) + "\n"
        path.write_text(text, encoding="utf-8")
        return path

    def test_reads_nested_sessions_and_records_the_block_size(self):
        with tempfile.TemporaryDirectory() as td:
            trace = self.write_session_trace(td)
            out = Path(td) / "profiles"
            completed = self.run_converter(
                trace, out, "--format", "freeinference", "--max-keys", "1000"
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)
            profile = json.loads((out / "tiny-trace.json").read_text(encoding="utf-8"))
            provenance = profile["provenance"]
            self.assertEqual(profile["block_tokens"], 64)
            self.assertEqual(provenance["format"], "freeinference")
            self.assertEqual(provenance["rows"], 5)
            self.assertEqual(provenance["trace_block_tokens"], 64)
            self.assertGreater(profile["read_hit_ratio"], 0)

    def test_freeinference_requests_are_sorted_across_sessions(self):
        with tempfile.TemporaryDirectory() as td:
            trace = self.write_session_trace(td)
            rows = CONVERTER.read_rows(trace, "freeinference", None, 0)
            stamps = [row["timestamp"] for row, _ in rows]
            # Sessions are interleaved on the block-level replay and on the
            # arrival gaps, so one session's turns must not stay grouped.
            self.assertEqual(stamps, [0, 500, 1000, 2000, 3000])

    def test_global_share_one_still_sizes_the_l3(self):
        with tempfile.TemporaryDirectory() as td:
            trace = self.write_session_trace(td)
            out = Path(td) / "profiles"
            completed = self.run_converter(
                trace,
                out,
                "--format",
                "freeinference",
                "--l3-filter",
                "--sticky",
                "1.0",
                "--global-share",
                "1.0",
                "--max-keys",
                "1000",
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)
            profile = json.loads((out / "tiny-trace.json").read_text(encoding="utf-8"))
            # Every block of the fixture is written once; a capacity clamped to
            # one key would count the repeated turns as writes again.
            self.assertEqual(profile["provenance"]["replay_write_keys"], 8)

    def test_timestamp_unit_scales_the_arrival_gaps(self):
        with tempfile.TemporaryDirectory() as td:
            trace = self.write_trace(td)
            out = Path(td) / "profiles"
            completed = self.run_converter(trace, out, "--timestamp-unit", "s")
            self.assertEqual(completed.returncode, 0, completed.stderr)
            profile = json.loads((out / "tiny-trace.json").read_text(encoding="utf-8"))
            # A 10 second gap is 10,000,000 microseconds.
            self.assertEqual(profile["arrival_us"]["intra_burst_p50"], 10000000)


STUB_RUNNER = """
import json
import sys
from pathlib import Path

args = {}
for item in sys.argv[1:]:
    if item.startswith("--") and "=" in item:
        key, value = item.split("=", 1)
        args[key] = value
result_dir = Path(args["--result-dir"])
result_dir.mkdir(parents=True, exist_ok=True)
(result_dir / "argv.json").write_text(json.dumps(sys.argv[1:]), encoding="utf-8")
if args.get("--stub-verdict") == "none":
    sys.exit(2)
verdict = args.get("--stub-verdict", "pass")
raw = args.get("--stub-gate-raw")
if raw is not None:
    (result_dir / "gate.json").write_text(raw, encoding="utf-8")
else:
    (result_dir / "gate.json").write_text(
        json.dumps({"verdict": verdict}), encoding="utf-8"
    )
sys.exit(int(args.get("--stub-exit", "0")))
"""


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

    def run_suite(self, directory, *extra):
        stub = Path(directory) / "stub_runner.py"
        stub.write_text(STUB_RUNNER, encoding="utf-8")
        suite_dir = Path(directory) / "suite"
        completed = subprocess.run(
            [
                sys.executable,
                str(SUITE_PATH),
                "--models",
                "alpha",
                "--suite-result-dir",
                str(suite_dir),
                "--runner",
                str(stub),
                "--workdir",
                directory,
                *extra,
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        return completed, suite_dir

    def test_forwards_runner_flags_without_a_separator(self):
        with tempfile.TemporaryDirectory() as td:
            completed, suite_dir = self.run_suite(td, "--amplify=1")
            self.assertEqual(completed.returncode, 0, completed.stderr)
            argv = json.loads(
                (suite_dir / "alpha" / "argv.json").read_text(encoding="utf-8")
            )
            self.assertIn("--amplify=1", argv)
            suite = json.loads((suite_dir / "suite.json").read_text(encoding="utf-8"))
            self.assertEqual(suite["worst_verdict"], "pass")

    def test_stale_gate_is_not_reused(self):
        with tempfile.TemporaryDirectory() as td:
            stale = Path(td) / "suite" / "alpha" / "gate.json"
            stale.parent.mkdir(parents=True, exist_ok=True)
            stale.write_text(json.dumps({"verdict": "pass"}), encoding="utf-8")
            completed, suite_dir = self.run_suite(td, "--stub-verdict=none")
            self.assertEqual(completed.returncode, 2)
            suite = json.loads((suite_dir / "suite.json").read_text(encoding="utf-8"))
            self.assertEqual(suite["reports"][0]["verdict"], "invalid")
            self.assertEqual(suite["worst_verdict"], "invalid")

    def test_exit_code_must_agree_with_the_gate(self):
        with tempfile.TemporaryDirectory() as td:
            # A regression verdict is reported by exit 1; a pass verdict that
            # arrives with any other exit code is not a measurement.
            completed, suite_dir = self.run_suite(td, "--stub-exit=1")
            self.assertEqual(completed.returncode, 2, completed.stderr)
            suite = json.loads((suite_dir / "suite.json").read_text(encoding="utf-8"))
            self.assertEqual(suite["reports"][0]["verdict"], "invalid")

    def test_malformed_gate_is_invalid(self) -> None:
        for raw in ("{", '{"verdict":[]}', '{"verdict":{}}'):
            with self.subTest(raw=raw), tempfile.TemporaryDirectory() as td:
                completed, suite_dir = self.run_suite(td, f"--stub-gate-raw={raw}")
                self.assertEqual(completed.returncode, 2, completed.stderr)
                suite = json.loads(
                    (suite_dir / "suite.json").read_text(encoding="utf-8")
                )
                self.assertEqual(suite["reports"][0]["verdict"], "invalid")

    def test_managed_flags_cannot_be_forwarded(self):
        with tempfile.TemporaryDirectory() as td:
            completed, _ = self.run_suite(td, "--model=beta")
            self.assertEqual(completed.returncode, 2)
            self.assertIn("assigned per profile", completed.stderr)


if __name__ == "__main__":
    unittest.main()
