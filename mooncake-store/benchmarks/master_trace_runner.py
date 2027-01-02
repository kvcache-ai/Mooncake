#!/usr/bin/env python3
import argparse
import http.client
import json
import math
import os
import signal
import socket
import statistics
import subprocess
import sys
import time
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent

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
)

OP_KINDS = ("put", "get", "exist")
LATENCY_FIELDS = ("mean", "p50", "p95", "p99")


def fail(message):
    print(message, file=sys.stderr)
    raise SystemExit(2)


def log_tail(path, limit=30):
    try:
        lines = Path(path).read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return ""
    return "\n".join(lines[-limit:])


def port_free(port):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def check_executable(path, label):
    p = Path(path)
    if not p.is_file() or not os.access(p, os.X_OK):
        fail(f"{label} is not an executable file: {path}")


def metric_reporting_disabled(master_args):
    for arg in master_args:
        if arg in (
            "--enable_metric_reporting=false",
            "--enable_metric_reporting=0",
            "--noenable_metric_reporting",
        ):
            return True
    return False


def load_profile(profile_dir, model):
    path = Path(profile_dir) / f"{model}.json"
    try:
        with open(path, "r", encoding="utf-8") as stream:
            profile = json.load(stream)
    except OSError as error:
        fail(f"cannot read profile {path}: {error}")
    except json.JSONDecodeError as error:
        fail(f"invalid profile JSON {path}: {error}")
    for field in ("keys_per_clone", "object_bytes"):
        value = profile.get(field)
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            fail(f"profile {path} has invalid {field}")
    probe = profile.get("prefix_probe_ratio")
    if (
        isinstance(probe, bool)
        or not isinstance(probe, (int, float))
        or not 0.0 <= probe < 1.0
    ):
        fail(f"profile {path} has invalid prefix_probe_ratio")
    return profile


def validate_read_ratio(args, profile):
    if args.read_hit_ratio is None:
        return
    limit = 0.95 - profile["prefix_probe_ratio"]
    if not 0.0 <= args.read_hit_ratio < limit:
        fail(
            f"--read-hit-ratio must be in [0, {limit:g}); reads and writes "
            f"share 0.95 of the batches and the profile keeps "
            f"{profile['prefix_probe_ratio']:g} of them as prefix probes"
        )


def validate_capacity(args, profile):
    object_bytes = args.object_bytes or profile["object_bytes"]
    clone_bytes = profile["keys_per_clone"] * object_bytes
    headroom = args.segment_bytes * args.eviction_high_watermark_ratio
    if args.allow_eviction:
        if args.eviction_high_watermark_ratio >= 1.0:
            fail(
                "--allow-eviction needs --eviction-high-watermark-ratio below "
                "1.0; a 1.0 watermark never evicts"
            )
        # A segment larger than the clone payload is never filled, so the run
        # would cross no watermark: it measures a resident fill with the
        # eviction path enabled, which is the comparison this run exists to
        # avoid.
        if clone_bytes <= headroom:
            fail(
                f"an eviction run needs --segment-bytes whose high watermark "
                f"({headroom:g} bytes) stays below one clone's {clone_bytes} "
                f"bytes; lower --segment-bytes or lower the watermark"
            )
        return
    if clone_bytes >= headroom:
        fail(
            f"a no-eviction run needs --segment-bytes whose high watermark "
            f"({headroom:g} bytes) stays above one clone's {clone_bytes} bytes; "
            f"raise --segment-bytes or pass --allow-eviction"
        )


def health_ready(metrics_port):
    connection = http.client.HTTPConnection("127.0.0.1", metrics_port, timeout=0.5)
    try:
        connection.request("GET", "/health")
        response = connection.getresponse()
        if response.status != 200:
            return False
        payload = json.loads(response.read().decode("utf-8", errors="replace"))
        return bool(payload.get("service_ready"))
    except (OSError, http.client.HTTPException, ValueError):
        return False
    finally:
        connection.close()


def wait_for_master(rpc_port, metrics_port, use_health, process, log_path, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                f"master exited with {process.returncode}\n{log_tail(log_path)}"
            )
        if use_health:
            if health_ready(metrics_port):
                return
        else:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
                sock.settimeout(0.2)
                if sock.connect_ex(("127.0.0.1", rpc_port)) == 0:
                    return
        time.sleep(0.2)
    raise RuntimeError(
        f"master did not become ready on rpc={rpc_port}, metrics={metrics_port}\n"
        f"{log_tail(log_path)}"
    )


def signal_process_group(process, sig):
    try:
        os.killpg(process.pid, sig)
    except ProcessLookupError:
        pass
    except PermissionError:
        try:
            process.send_signal(sig)
        except ProcessLookupError:
            pass


def stop(process, ports, timeout):
    if process.poll() is None:
        signal_process_group(process, signal.SIGTERM)
        try:
            process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            print(
                f"master did not exit within {timeout}s after SIGTERM; sending SIGKILL",
                file=sys.stderr,
                flush=True,
            )
            signal_process_group(process, signal.SIGKILL)
            try:
                process.wait(timeout=60)
            except subprocess.TimeoutExpired:
                print(
                    "warning: master still exiting after SIGKILL",
                    file=sys.stderr,
                    flush=True,
                )
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline and not all(port_free(p) for p in ports):
        time.sleep(0.2)
    busy = [p for p in ports if not port_free(p)]
    if busy:
        print(
            f"warning: ports still busy after master stop: {busy}",
            file=sys.stderr,
            flush=True,
        )


def validate_single_run(result, side, run_index):
    if result.get("benchmark") != "master_trace":
        raise RuntimeError(f"{side} run {run_index} is not a master_trace result")
    allow_eviction = bool(result.get("allow_eviction", False))
    read_evicted = result.get("read_evicted", 0)
    if (
        result.get("errors") != 0
        or result.get("missing") != 0
        or result.get("failed_ops") != 0
    ):
        raise RuntimeError(
            f"{side} run {run_index} had errors={result.get('errors')}, "
            f"missing={result.get('missing')}, failed_ops={result.get('failed_ops')}"
        )
    if not allow_eviction and read_evicted != 0:
        raise RuntimeError(
            f"{side} run {run_index} had unexpected read_evicted={read_evicted}"
        )
    if result.get("attempted_ops") != result.get("planned_ops"):
        raise RuntimeError(
            f"{side} run {run_index} attempted {result.get('attempted_ops')} "
            f"of {result.get('planned_ops')} ops"
        )
    read_attempts = result.get("read_attempts", 0)
    get_ops = result.get("get_ops", 0)
    if read_attempts != get_ops + read_evicted:
        raise RuntimeError(
            f"{side} run {run_index} read_attempts={read_attempts} does not "
            f"split into get_ops={get_ops} and read_evicted={read_evicted}"
        )
    completed_ops = result.get("completed_ops", 0)
    if completed_ops + read_evicted != result.get("attempted_ops"):
        raise RuntimeError(
            f"{side} run {run_index} completed_ops={completed_ops} plus "
            f"read_evicted={read_evicted} does not reach "
            f"attempted_ops={result.get('attempted_ops')}"
        )
    for op in OP_KINDS:
        issued = result.get(f"{op}_ops", 0)
        samples = result.get(f"{op}_latency_us", {}).get("count", 0)
        if samples != issued:
            raise RuntimeError(
                f"{side} run {run_index} recorded {samples} {op} latency "
                f"samples for {issued} {op} operations"
            )
    if result.get("keys_total") != result.get("keys_planned"):
        raise RuntimeError(
            f"{side} run {run_index} wrote {result.get('keys_total')} "
            f"of {result.get('keys_planned')} keys"
        )


def run_once(args, side, master, rpc_port, metrics_port, bench, run_index):
    master_log = args.result_dir / f"{side}-master-{run_index}.log"
    bench_log = args.result_dir / f"{side}-bench-{run_index}.log"
    result_path = args.result_dir / f"{side}-{run_index}.json"
    if result_path.exists():
        result_path.unlink()

    master_args = [
        f"--rpc_port={rpc_port}",
        "--rpc_address=127.0.0.1",
        f"--metrics_port={metrics_port}",
        "--metrics_host=127.0.0.1",
        f"--rpc_thread_num={args.rpc_threads}",
        "--memory_allocator=offset",
        f"--eviction_high_watermark_ratio={args.eviction_high_watermark_ratio}",
        f"--eviction_worker_threads={args.eviction_worker_threads}",
        "--allow_evict_soft_pinned_objects=false",
    ] + args.master_arg
    use_health = not metric_reporting_disabled(master_args)

    with open(master_log, "w", encoding="utf-8") as log:
        process = subprocess.Popen(
            [master] + master_args,
            cwd=args.workdir,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    try:
        wait_for_master(
            rpc_port,
            metrics_port,
            use_health,
            process,
            master_log,
            args.startup_timeout,
        )
        command = [
            bench,
            f"--master=127.0.0.1:{rpc_port}",
            f"--model={args.model}",
            f"--profile_dir={args.profile_dir}",
            f"--seed={args.seed}",
            f"--amplify={args.amplify}",
            f"--speed={args.speed}",
            f"--clone_spread_us={args.clone_spread_us}",
            f"--object_bytes={args.object_bytes}",
            f"--segment_bytes={args.segment_bytes}",
            f"--rpc_timeout_ms={args.rpc_timeout_ms}",
            f"--allow_eviction={'true' if args.allow_eviction else 'false'}",
            f"--result_file={result_path}",
        ]
        if args.read_hit_ratio is not None:
            command.append(f"--read_hit_ratio={args.read_hit_ratio}")
        try:
            with open(bench_log, "w", encoding="utf-8") as blog:
                completed = subprocess.run(
                    command,
                    cwd=args.workdir,
                    stdout=blog,
                    stderr=subprocess.STDOUT,
                    timeout=args.bench_timeout,
                    check=False,
                )
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(
                f"{side} benchmark timed out after {args.bench_timeout}s\n"
                f"--- bench log ---\n{log_tail(bench_log)}\n"
                f"--- master log ---\n{log_tail(master_log)}"
            ) from exc
        if completed.returncode != 0:
            raise RuntimeError(
                f"{side} benchmark exited with {completed.returncode}\n"
                f"--- bench log ---\n{log_tail(bench_log)}\n"
                f"--- master log ---\n{log_tail(master_log)}"
            )
    finally:
        stop(process, (rpc_port, metrics_port), args.stop_timeout)

    if not result_path.is_file():
        raise RuntimeError(f"{side} benchmark did not write {result_path}")
    with open(result_path, "r", encoding="utf-8") as stream:
        result = json.load(stream)
    validate_single_run(result, side, run_index)
    return result


def median(values):
    return statistics.median(values)


def aggregate(results):
    first = results[0]
    # The gate sees only the first plan from each side, but every run
    # contributes to the aggregate.
    for index, result in enumerate(results):
        for field in PLAN_FIELDS:
            if field not in result:
                raise ValueError(f"run {index}: missing workload plan field: {field}")
            if result[field] != first[field]:
                raise ValueError(
                    f"run {index}: {field} differs from run 0 "
                    f"(expected {first[field]!r}, got {result[field]!r})"
                )

    out = {
        "benchmark": "master_trace",
        "runs": len(results),
    }
    out.update({field: first[field] for field in PLAN_FIELDS})
    out["planned_ops"] = first["planned_ops"]
    out["keys_planned"] = first["keys_planned"]
    # Use min for completion counts and max for failure counts so a partial or
    # failing run cannot be masked by the median.
    out["completed_ops"] = min(r["completed_ops"] for r in results)
    out["attempted_ops"] = min(r["attempted_ops"] for r in results)
    out["read_attempts"] = min(r["read_attempts"] for r in results)
    out["read_evicted"] = int(median([r["read_evicted"] for r in results]))
    out["keys_total"] = min(r["keys_total"] for r in results)
    out["failed_ops"] = max(r["failed_ops"] for r in results)
    out["errors"] = max(r["errors"] for r in results)
    out["missing"] = max(r["missing"] for r in results)
    out["read_evicted_keys"] = max(r.get("read_evicted_keys", 0) for r in results)
    out["seconds"] = median([r["seconds"] for r in results])
    out["ops_per_second"] = median([r["ops_per_second"] for r in results])
    out["keys_per_second"] = median([r.get("keys_per_second", 0.0) for r in results])
    out["missed_deadlines"] = int(median([r["missed_deadlines"] for r in results]))
    out["exist_not_found"] = max(r["exist_not_found"] for r in results)

    for op in OP_KINDS:
        out[f"{op}_ops"] = min(r[f"{op}_ops"] for r in results)
        out[f"{op}_keys"] = min(r[f"{op}_keys"] for r in results)
        lat = {
            "count": min(r[f"{op}_latency_us"]["count"] for r in results),
        }
        for key in LATENCY_FIELDS:
            lat[key] = median([r[f"{op}_latency_us"][key] for r in results])
        out[f"{op}_latency_us"] = lat

    # read_evicted is the median, so the issued counts follow from it; taking
    # independent minimums would let the two differ between runs.
    out["get_ops"] = out["read_attempts"] - out["read_evicted"]
    out["completed_ops"] = out["attempted_ops"] - out["read_evicted"]

    out["runs_seconds"] = [round(r["seconds"], 4) for r in results]
    out["runs_ops_per_second"] = [round(r["ops_per_second"], 3) for r in results]
    out["runs_read_attempts"] = [r["read_attempts"] for r in results]
    out["runs_read_evicted"] = [r["read_evicted"] for r in results]
    out["runs_read_evicted_pct"] = [
        round(r["read_evicted"] / r["read_attempts"] * 100.0, 3)
        if r["read_attempts"]
        else 0.0
        for r in results
    ]
    for op in OP_KINDS:
        # The gate needs the per-run dispersion of every gated metric: a delta
        # smaller than the run-to-run spread cannot be told apart from noise.
        out[f"runs_{op}_p50_us"] = [
            round(r[f"{op}_latency_us"]["p50"], 3) for r in results
        ]
        out[f"runs_{op}_p99_us"] = [
            round(r[f"{op}_latency_us"]["p99"], 3) for r in results
        ]
    return out


def install_signal_handlers():
    def handle_signal(signum, _frame):
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)


def build_parser():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-master", required=True)
    parser.add_argument("--current-master", required=True)
    parser.add_argument(
        "--bench",
        default=None,
        help="Single benchmark binary used for both base and current sides",
    )
    parser.add_argument("--base-bench", default=None)
    parser.add_argument("--current-bench", default=None)
    parser.add_argument(
        "--gate",
        default=str(SCRIPT_DIR / "master_trace_gate.py"),
    )
    parser.add_argument("--workdir", default=str(Path.cwd()))
    parser.add_argument("--result-dir", required=True)
    parser.add_argument("--model", default="fast25-toolagent")
    parser.add_argument(
        "--profile-dir",
        default=str(SCRIPT_DIR / "profiles"),
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--amplify", type=int, default=1)
    parser.add_argument("--speed", type=int, default=0)
    parser.add_argument("--clone-spread-us", type=int, default=1000)
    parser.add_argument(
        "--object-bytes",
        type=int,
        default=0,
        help="Allocated bytes per object; 0 uses the profile default",
    )
    parser.add_argument(
        "--read-hit-ratio",
        type=float,
        default=None,
        help="Override the profile read-hit share; default keeps the profile",
    )
    parser.add_argument("--segment-bytes", type=int, default=16 * 1024**3)
    parser.add_argument("--rpc-timeout-ms", type=int, default=60000)
    parser.add_argument("--rpc-threads", type=int, default=32)
    parser.add_argument("--eviction-worker-threads", type=int, default=4)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--base-port", type=int, default=50071)
    parser.add_argument("--current-port", type=int, default=50072)
    parser.add_argument("--base-metrics-port", type=int, default=None)
    parser.add_argument("--current-metrics-port", type=int, default=None)
    parser.add_argument("--startup-timeout", type=float, default=60)
    parser.add_argument("--stop-timeout", type=float, default=60)
    parser.add_argument("--bench-timeout", type=float, default=3600)
    parser.add_argument("--max-rps-drop-pct", type=float, default=10.0)
    parser.add_argument("--max-p50-increase-pct", type=float, default=10.0)
    parser.add_argument("--max-p99-increase-pct", type=float, default=25.0)
    parser.add_argument("--max-read-evicted-pct", type=float, default=1.0)
    parser.add_argument("--min-latency-samples", type=int, default=30)
    parser.add_argument("--eviction-high-watermark-ratio", type=float, default=0.7)
    parser.add_argument(
        "--allow-eviction",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Allow keys evicted before their causal read (steady-state run)",
    )
    parser.add_argument("--master-arg", action="append", default=[])
    return parser


def main():
    install_signal_handlers()

    args = build_parser().parse_args()

    if args.runs < 1 or args.runs % 2 == 0:
        fail("--runs must be a positive odd number")
    if args.rpc_threads < 1:
        fail("--rpc-threads must be positive")
    if args.eviction_worker_threads < 1:
        fail("--eviction-worker-threads must be positive")
    if args.amplify < 1:
        fail("--amplify must be >= 1")
    if args.seed < 0:
        fail("--seed must be >= 0")
    if args.speed < 0:
        fail("--speed must be >= 0")
    if args.clone_spread_us < 0:
        fail("--clone-spread-us must be >= 0")
    if args.segment_bytes < 1:
        fail("--segment-bytes must be positive")
    if args.rpc_timeout_ms < 0:
        fail("--rpc-timeout-ms must be >= 0")
    if args.startup_timeout <= 0 or args.stop_timeout <= 0 or args.bench_timeout <= 0:
        fail("timeouts must be positive")
    if not (0.0 < args.eviction_high_watermark_ratio <= 1.0):
        fail("--eviction-high-watermark-ratio must be in (0, 1]")
    for name in (
        "max_rps_drop_pct",
        "max_p50_increase_pct",
        "max_p99_increase_pct",
        "max_read_evicted_pct",
    ):
        value = getattr(args, name)
        if not math.isfinite(value) or value < 0:
            fail(f"--{name.replace('_', '-')} must be a non-negative number")

    args.workdir = str(Path(args.workdir).resolve())
    if not Path(args.workdir).is_dir():
        fail(f"--workdir does not exist: {args.workdir}")

    base_metrics_port = (
        args.base_metrics_port
        if args.base_metrics_port is not None
        else args.base_port + 1000
    )
    current_metrics_port = (
        args.current_metrics_port
        if args.current_metrics_port is not None
        else args.current_port + 1000
    )
    all_ports = (
        args.base_port,
        args.current_port,
        base_metrics_port,
        current_metrics_port,
    )
    if len(set(all_ports)) != len(all_ports):
        fail("base/current RPC and metrics ports must all be distinct")
    for port in all_ports:
        if not (1 <= port <= 65535):
            fail(f"port out of range: {port}")
        if not port_free(port):
            fail(f"port {port} is already in use")

    base_bench = args.base_bench or args.bench
    current_bench = args.current_bench or args.bench
    if not base_bench or not current_bench:
        fail("specify --bench or both --base-bench and --current-bench")
    if args.object_bytes < 0:
        fail("--object-bytes must be >= 0")

    # Resolve all paths against caller CWD before launching subprocesses under
    # --workdir so relative paths remain valid when --workdir differs from CWD.
    base_master = str(Path(args.base_master).resolve())
    current_master = str(Path(args.current_master).resolve())
    base_bench = str(Path(base_bench).resolve())
    current_bench = str(Path(current_bench).resolve())
    args.gate = str(Path(args.gate).resolve())
    args.profile_dir = str(Path(args.profile_dir).resolve())

    check_executable(base_master, "--base-master")
    check_executable(current_master, "--current-master")
    check_executable(base_bench, "--base-bench")
    check_executable(current_bench, "--current-bench")
    if not Path(args.gate).is_file():
        fail(f"--gate does not exist: {args.gate}")
    if not Path(args.profile_dir).is_dir():
        fail(f"--profile-dir does not exist: {args.profile_dir}")

    profile = load_profile(args.profile_dir, args.model)
    validate_read_ratio(args, profile)
    validate_capacity(args, profile)

    args.result_dir = Path(args.result_dir).resolve()
    args.result_dir.mkdir(parents=True, exist_ok=True)

    sides = {
        "base": (base_master, base_bench, args.base_port, base_metrics_port),
        "current": (
            current_master,
            current_bench,
            args.current_port,
            current_metrics_port,
        ),
    }
    runs = {"base": [], "current": []}
    for index in range(args.runs):
        order = ("base", "current") if index % 2 == 0 else ("current", "base")
        for side in order:
            master, bench, rpc_port, metrics_port = sides[side]
            print(f"run {index + 1}/{args.runs}: {side}", flush=True)
            runs[side].append(
                run_once(args, side, master, rpc_port, metrics_port, bench, index)
            )

    baseline_path = args.result_dir / "baseline.json"
    current_path = args.result_dir / "current.json"
    gate_path = args.result_dir / "gate.json"
    gate_path.unlink(missing_ok=True)
    reports = {}
    for side, values in runs.items():
        try:
            reports[side] = aggregate(values)
        except ValueError as error:
            # A standalone gate must not be able to replay stale summaries.
            baseline_path.unlink(missing_ok=True)
            current_path.unlink(missing_ok=True)
            fail(f"{side} {error}")

    baseline_path.write_text(
        json.dumps(reports["base"], indent=2) + "\n", encoding="utf-8"
    )
    current_path.write_text(
        json.dumps(reports["current"], indent=2) + "\n", encoding="utf-8"
    )

    gate = subprocess.run(
        [
            sys.executable,
            args.gate,
            "--baseline",
            str(baseline_path),
            "--current",
            str(current_path),
            "--max-rps-drop-pct",
            str(args.max_rps_drop_pct),
            "--max-p50-increase-pct",
            str(args.max_p50_increase_pct),
            "--max-p99-increase-pct",
            str(args.max_p99_increase_pct),
            "--max-read-evicted-pct",
            str(args.max_read_evicted_pct),
            "--min-latency-samples",
            str(args.min_latency_samples),
        ],
        stdout=subprocess.PIPE,
        stderr=sys.stderr,
        text=True,
        check=False,
    )
    if gate.stdout:
        print(gate.stdout, end="")
        gate_path.write_text(gate.stdout, encoding="utf-8")
    return gate.returncode


if __name__ == "__main__":
    sys.exit(main())
