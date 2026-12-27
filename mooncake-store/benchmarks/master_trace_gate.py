#!/usr/bin/env python3
import argparse
import json
import math
import statistics
import sys

PLAN_FIELDS = (
    "model",
    "profile_hash",
    "seed",
    "amplify",
    "object_bytes",
    "key_bytes",
    "keys_per_clone",
    "read_hit_ratio",
    "speed",
    "clone_spread_us",
    "segment_bytes",
    "allow_eviction",
    "planned_ops",
    "keys_planned",
)

OP_KINDS = ("put", "get", "exist")

PASS = "pass"
REGRESSION = "regression"
INCONCLUSIVE = "inconclusive"

EXIT_PASS = 0
EXIT_REGRESSION = 1
EXIT_INVALID = 2
EXIT_INCONCLUSIVE = 3


def fail(message):
    print(message, file=sys.stderr)
    raise SystemExit(EXIT_INVALID)


def load(path):
    try:
        with open(path, "r", encoding="utf-8") as stream:
            report = json.load(stream)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        fail(f"cannot read {path}: {error}")
    if not isinstance(report, dict) or report.get("benchmark") != "master_trace":
        fail(f"not a master_trace result: {path}")
    return report


def finite_number(value, field):
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
    ):
        fail(f"invalid result: {field} is not a finite number")
    return float(value)


def non_negative_int(report, field, path):
    if field not in report:
        fail(f"invalid result ({path}): missing {field}")
    value = report[field]
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        fail(f"invalid result ({path}): {field} must be a non-negative integer")
    return value


def latency_stats(report, op, path):
    field = f"{op}_latency_us"
    value = report.get(field)
    if not isinstance(value, dict):
        fail(f"invalid result ({path}): {field} is missing")
    count = non_negative_int(value, "count", path)
    p50 = finite_number(value.get("p50"), f"{field}.p50")
    p99 = finite_number(value.get("p99"), f"{field}.p99")
    p95 = finite_number(value.get("p95", 0.0), f"{field}.p95")
    return count, p50, p95, p99


def numeric_samples(values):
    if not isinstance(values, list):
        return None
    samples = [
        float(value)
        for value in values
        if isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    ]
    return samples if len(samples) >= 3 else None


def spread_pct(values):
    samples = numeric_samples(values)
    if samples is None:
        return None
    middle = statistics.median(samples)
    if middle <= 0:
        return None
    return (max(samples) - min(samples)) / middle * 100.0


def abs_spread(values):
    # Absolute spread in the metric's own unit: on a small percentage the
    # relative form inflates run-to-run noise into a wide tolerance.
    samples = numeric_samples(values)
    if samples is None:
        return None
    return max(samples) - min(samples)


def combine_spread(*values):
    known = [value for value in values if value is not None]
    return max(known) if known else None


def read_evicted_pct(report):
    attempts = report.get("read_attempts", 0)
    if attempts <= 0:
        return 0.0
    return report.get("read_evicted", 0) / attempts * 100.0


def format_pct(value):
    return None if value is None else round(value, 3)


def describe_spread(spread):
    return "unknown" if spread is None else f"{spread:.2f}%"


def pct_increase(base, cur):
    if base <= 0:
        return None
    return (cur - base) / base * 100.0


def judge(delta, limit, spread):
    if delta is None:
        return PASS
    if delta <= limit:
        return PASS
    if spread is not None and delta <= spread:
        return INCONCLUSIVE
    return REGRESSION


def worst_verdict(verdicts):
    if REGRESSION in verdicts:
        return REGRESSION
    if INCONCLUSIVE in verdicts:
        return INCONCLUSIVE
    return PASS


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline", required=True)
    parser.add_argument("--current", required=True)
    parser.add_argument("--max-rps-drop-pct", type=float, default=10.0)
    parser.add_argument("--max-p50-increase-pct", type=float, default=10.0)
    parser.add_argument("--max-p99-increase-pct", type=float, default=25.0)
    parser.add_argument("--max-read-evicted-pct", type=float, default=1.0)
    parser.add_argument("--min-latency-samples", type=int, default=30)
    args = parser.parse_args()

    for name in (
        "max_rps_drop_pct",
        "max_p50_increase_pct",
        "max_p99_increase_pct",
        "max_read_evicted_pct",
    ):
        value = getattr(args, name)
        if value < 0 or not math.isfinite(value):
            fail(f"--{name.replace('_', '-')} must be a non-negative number")
    if args.min_latency_samples < 1:
        fail("--min-latency-samples must be >= 1")

    baseline = load(args.baseline)
    current = load(args.current)
    for field in PLAN_FIELDS:
        if field not in baseline or field not in current:
            fail(f"missing workload plan field: {field}")
        if baseline[field] != current[field]:
            fail(f"results were produced by different workloads: {field}")

    allow_eviction = baseline["allow_eviction"]
    if not isinstance(allow_eviction, bool):
        fail("invalid result: allow_eviction must be a boolean")

    for report, path in ((baseline, args.baseline), (current, args.current)):
        errors = non_negative_int(report, "errors", path)
        missing = non_negative_int(report, "missing", path)
        failed_ops = non_negative_int(report, "failed_ops", path)
        planned_ops = non_negative_int(report, "planned_ops", path)
        completed_ops = non_negative_int(report, "completed_ops", path)
        attempted_ops = non_negative_int(report, "attempted_ops", path)
        read_attempts = non_negative_int(report, "read_attempts", path)
        read_evicted = non_negative_int(report, "read_evicted", path)
        get_ops = non_negative_int(report, "get_ops", path)
        keys_planned = non_negative_int(report, "keys_planned", path)
        keys_total = non_negative_int(report, "keys_total", path)
        if errors != 0 or missing != 0 or failed_ops != 0:
            fail(f"result has errors, missing reads, or failed ops: {path}")
        if not allow_eviction and read_evicted != 0:
            fail(f"non-eviction result has read_evicted={read_evicted}: {path}")
        if read_attempts != get_ops + read_evicted:
            fail(
                f"read_attempts={read_attempts} does not split into "
                f"get_ops={get_ops} and read_evicted={read_evicted}: {path}"
            )
        if completed_ops + read_evicted != attempted_ops:
            fail(
                f"completed_ops={completed_ops} plus read_evicted={read_evicted} "
                f"does not reach attempted_ops={attempted_ops}: {path}"
            )
        if planned_ops == 0 or attempted_ops != planned_ops:
            fail(f"result did not attempt the planned trace: {path}")
        if keys_planned == 0 or keys_total != keys_planned:
            fail(f"result did not create the planned keys: {path}")

    base_rps = finite_number(baseline.get("ops_per_second"), "ops_per_second")
    cur_rps = finite_number(current.get("ops_per_second"), "ops_per_second")
    base_ops = non_negative_int(baseline, "completed_ops", args.baseline)
    cur_ops = non_negative_int(current, "completed_ops", args.current)
    if not allow_eviction and base_ops != cur_ops:
        fail("baseline and current completed_ops differ")
    if base_ops == 0 or cur_ops == 0:
        fail("baseline and current completed_ops must be positive")
    if base_rps <= 0 or cur_rps <= 0:
        fail("baseline and current ops_per_second must be positive")

    reasons = []

    rps_drop = (base_rps - cur_rps) / base_rps * 100.0
    rps_spread = combine_spread(
        spread_pct(baseline.get("runs_ops_per_second")),
        spread_pct(current.get("runs_ops_per_second")),
    )
    rps_verdict = judge(rps_drop, args.max_rps_drop_pct, rps_spread)
    if rps_verdict == INCONCLUSIVE:
        reasons.append(
            f"ops_per_second dropped {rps_drop:.2f}% with a {rps_spread:.2f}% "
            f"run-to-run spread; raise --runs instead of gating on this pair"
        )
    elif rps_verdict == REGRESSION:
        reasons.append(f"ops_per_second dropped {rps_drop:.2f}%")

    base_kps = (
        finite_number(baseline["keys_per_second"], "keys_per_second")
        if "keys_per_second" in baseline
        else 0.0
    )
    cur_kps = (
        finite_number(current["keys_per_second"], "keys_per_second")
        if "keys_per_second" in current
        else 0.0
    )
    kps_drop = (
        (base_kps - cur_kps) / base_kps * 100.0 if base_kps > 0 and cur_kps > 0 else 0.0
    )

    verdicts = [rps_verdict]
    gated_ops = []
    advisory_ops = []
    op_metrics = {}

    for op in OP_KINDS:
        count_field = f"{op}_ops"
        base_count = non_negative_int(baseline, count_field, args.baseline)
        cur_count = non_negative_int(current, count_field, args.current)
        if not (allow_eviction and op == "get") and base_count != cur_count:
            fail(f"baseline and current {count_field} differ")

        base_latency_count, base_p50, base_p95, base_p99 = latency_stats(
            baseline, op, args.baseline
        )
        cur_latency_count, cur_p50, cur_p95, cur_p99 = latency_stats(
            current, op, args.current
        )
        # The sample count is what the latency distribution actually holds.
        # Aggregated reports take the median of each field separately, so the
        # op count and the latency count can differ by a few runs; the runner
        # checks their equality per run before aggregation.
        sample_count = min(base_latency_count, cur_latency_count)
        if sample_count == 0:
            op_metrics[op] = {
                "samples": 0,
                "gated": False,
                "p50_increase_pct": None,
                "p95_increase_pct": None,
                "p99_increase_pct": None,
                "p50_verdict": PASS,
                "p99_verdict": PASS,
            }
            continue
        if base_p50 <= 0 or cur_p50 <= 0:
            fail(f"baseline/current {op} p50 must be positive")
        if base_p99 <= 0 or cur_p99 <= 0:
            fail(f"baseline/current {op} p99 must be positive")

        p50_inc = pct_increase(base_p50, cur_p50)
        p95_inc = pct_increase(base_p95, cur_p95)
        p99_inc = pct_increase(base_p99, cur_p99)
        p50_spread = combine_spread(
            spread_pct(baseline.get(f"runs_{op}_p50_us")),
            spread_pct(current.get(f"runs_{op}_p50_us")),
        )
        p99_spread = combine_spread(
            spread_pct(baseline.get(f"runs_{op}_p99_us")),
            spread_pct(current.get(f"runs_{op}_p99_us")),
        )
        p50_verdict = judge(p50_inc, args.max_p50_increase_pct, p50_spread)
        p99_verdict = judge(p99_inc, args.max_p99_increase_pct, p99_spread)
        # The samples behind the latency figures decide whether an op is gated;
        # the op count alone would let a report with fewer latency samples than
        # issued RPCs pass the threshold.
        sample_count = min(base_latency_count, cur_latency_count)
        is_gated = sample_count >= args.min_latency_samples
        if is_gated:
            gated_ops.append(op)
            verdicts.extend((p50_verdict, p99_verdict))
            if p50_verdict != PASS:
                reasons.append(
                    f"{op} p50 moved {p50_inc:.2f}% "
                    f"(limit {args.max_p50_increase_pct:.2f}%, "
                    f"spread {describe_spread(p50_spread)})"
                )
            if p99_verdict != PASS:
                reasons.append(
                    f"{op} p99 moved {p99_inc:.2f}% "
                    f"(limit {args.max_p99_increase_pct:.2f}%, "
                    f"spread {describe_spread(p99_spread)})"
                )
        else:
            advisory_ops.append(op)

        op_metrics[op] = {
            "samples": sample_count,
            "gated": is_gated,
            "baseline_p50_us": round(base_p50, 3),
            "current_p50_us": round(cur_p50, 3),
            "p50_increase_pct": round(p50_inc, 3),
            "p50_spread_pct": format_pct(p50_spread),
            "p99_spread_pct": format_pct(p99_spread),
            "p50_verdict": p50_verdict,
            "p99_verdict": p99_verdict,
            "p95_increase_pct": round(p95_inc, 3) if p95_inc is not None else None,
            "p99_increase_pct": round(p99_inc, 3) if p99_inc is not None else None,
        }

    if not gated_ops:
        fail(
            f"no operation kind reached --min-latency-samples={args.min_latency_samples}"
        )

    base_evicted = read_evicted_pct(baseline)
    cur_evicted = read_evicted_pct(current)
    evicted_verdict = PASS
    evicted_spread = combine_spread(
        abs_spread(baseline.get("runs_read_evicted_pct")),
        abs_spread(current.get("runs_read_evicted_pct")),
    )
    evicted_delta = abs(cur_evicted - base_evicted)
    if allow_eviction:
        # A wider gap means the two runs served different key populations, so
        # the pair cannot answer the question either way. The spread explains
        # the gap in the message but never turns one into a pass.
        if evicted_delta > args.max_read_evicted_pct:
            evicted_verdict = INCONCLUSIVE
            reasons.append(
                f"evicted reads are {base_evicted:.2f}% of read batches on "
                f"baseline and {cur_evicted:.2f}% on current (limit "
                f"{args.max_read_evicted_pct:.2f} points, spread "
                f"{describe_spread(evicted_spread)}); the two sides served "
                f"different key populations"
            )

    verdict = worst_verdict(verdicts) if evicted_verdict == PASS else evicted_verdict
    for reason in reasons:
        print(f"gate: {reason}", file=sys.stderr)
    result = {
        "verdict": verdict,
        "passed": verdict == PASS,
        "baseline_ops_per_second": round(base_rps, 3),
        "current_ops_per_second": round(cur_rps, 3),
        "rps_drop_pct": round(rps_drop, 3),
        "rps_spread_pct": format_pct(rps_spread),
        "rps_verdict": rps_verdict,
        "kps_drop_pct": round(kps_drop, 3),
        "completed_ops_ratio": round(cur_ops / base_ops, 6),
        "put_p50_increase_pct": op_metrics["put"]["p50_increase_pct"],
        "get_p50_increase_pct": op_metrics["get"]["p50_increase_pct"],
        "exist_p50_increase_pct": op_metrics["exist"]["p50_increase_pct"],
        "put_p99_increase_pct": op_metrics["put"]["p99_increase_pct"],
        "get_p99_increase_pct": op_metrics["get"]["p99_increase_pct"],
        "exist_p99_increase_pct": op_metrics["exist"]["p99_increase_pct"],
        "op_metrics": op_metrics,
        "gated_ops": gated_ops,
        "advisory_ops": advisory_ops,
        "min_latency_samples": args.min_latency_samples,
        "max_rps_drop_pct": args.max_rps_drop_pct,
        "max_p50_increase_pct": args.max_p50_increase_pct,
        "max_p99_increase_pct": args.max_p99_increase_pct,
        "max_read_evicted_pct": args.max_read_evicted_pct,
        "baseline_read_evicted_pct": round(base_evicted, 3),
        "current_read_evicted_pct": round(cur_evicted, 3),
        "read_evicted_spread_pct": format_pct(evicted_spread),
        "read_evicted_verdict": evicted_verdict,
        "baseline_missed_deadlines": baseline.get("missed_deadlines", 0),
        "current_missed_deadlines": current.get("missed_deadlines", 0),
        "baseline_read_attempts": baseline.get("read_attempts", 0),
        "current_read_attempts": current.get("read_attempts", 0),
        "baseline_read_evicted": baseline.get("read_evicted", 0),
        "current_read_evicted": current.get("read_evicted", 0),
        "baseline_read_evicted_keys": baseline.get("read_evicted_keys", 0),
        "current_read_evicted_keys": current.get("read_evicted_keys", 0),
        # Only a pass counts as ok: an inconclusive metric means the delta was
        # not separated from noise, which is not evidence of health.
        "rps_ok": rps_verdict == PASS,
        "p50_ok": all(
            metric["p50_verdict"] == PASS
            for metric in op_metrics.values()
            if metric["gated"]
        ),
        "p99_ok": all(
            metric["p99_verdict"] == PASS
            for metric in op_metrics.values()
            if metric["gated"]
        ),
    }
    print(json.dumps(result, indent=2))
    return {
        PASS: EXIT_PASS,
        REGRESSION: EXIT_REGRESSION,
        INCONCLUSIVE: EXIT_INCONCLUSIVE,
    }[verdict]


if __name__ == "__main__":
    sys.exit(main())
