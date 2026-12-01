import argparse
import json
import subprocess
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_RUNNER = SCRIPT_DIR.parent / "master_trace_runner.py"

VERDICT_EXIT = {"pass": 0, "regression": 1, "invalid": 2, "inconclusive": 3}


def fail(message):
    print(f"run_suite: {message}", file=sys.stderr)
    raise SystemExit(2)


def worst_verdict(verdicts):
    for name in ("invalid", "regression", "inconclusive"):
        if name in verdicts:
            return name
    return "pass"


def run_model(args, model, index, extra):
    result_dir = args.suite_result_dir / model
    result_dir.mkdir(parents=True, exist_ok=True)
    base_port = args.base_port + 2 * index
    command = [
        sys.executable,
        str(args.runner),
        f"--model={model}",
        f"--result-dir={result_dir}",
        f"--base-port={base_port}",
        f"--current-port={base_port + 1}",
        f"--runs={args.runs}",
    ] + extra
    # A gate.json left by an earlier attempt would be read as this run's verdict.
    gate_path = result_dir / "gate.json"
    gate_path.unlink(missing_ok=True)
    print(f"run_suite: {model} on ports {base_port}/{base_port + 1}")
    completed = subprocess.run(command, cwd=args.workdir, check=False)
    gate = {}
    if gate_path.is_file():
        gate = json.loads(gate_path.read_text(encoding="utf-8"))
    verdict = gate.get("verdict", "invalid")
    if completed.returncode not in (0, 1, 3) or not gate:
        # The runner exits 2 for usage and accounting failures, which is never
        # a measurement; anything else without a gate file is equally void.
        verdict = "invalid"
    return {
        "model": model,
        "exit": completed.returncode,
        "verdict": verdict,
        "result_dir": str(result_dir),
        "gate": gate,
    }


def main():
    parser = argparse.ArgumentParser(
        description="run the master trace A/B gate for several profiles"
    )
    parser.add_argument("--models", required=True, help="comma separated names")
    parser.add_argument("--suite-result-dir", type=Path, required=True)
    parser.add_argument("--runner", type=Path, default=DEFAULT_RUNNER)
    parser.add_argument("--base-port", type=int, default=50100)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--workdir", default=str(Path.cwd()))
    args, extra = parser.parse_known_args()
    # A leading -- is documentation, not a runner argument.
    if extra and extra[0] == "--":
        extra = extra[1:]

    models = [name.strip() for name in args.models.split(",") if name.strip()]
    if not models:
        fail("--models is empty")
    if len(set(models)) != len(models):
        fail("--models repeats a profile")
    if not args.runner.is_file():
        fail(f"runner not found: {args.runner}")

    extra = [item for item in extra if item != "--"]
    args.suite_result_dir.mkdir(parents=True, exist_ok=True)
    reports = []
    for index, model in enumerate(models):
        reports.append(run_model(args, model, index, extra))

    suite = {
        "models": [report["model"] for report in reports],
        "worst_verdict": worst_verdict([item["verdict"] for item in reports]),
        "reports": reports,
    }
    target = args.suite_result_dir / "suite.json"
    target.write_text(json.dumps(suite, indent=2) + "\n", encoding="utf-8")
    for report in reports:
        print(f"run_suite: {report['model']}: {report['verdict']}")
    print(f"run_suite: worst {suite['worst_verdict']}; wrote {target}")
    return VERDICT_EXIT.get(suite["worst_verdict"], 2)


if __name__ == "__main__":
    raise SystemExit(main())
