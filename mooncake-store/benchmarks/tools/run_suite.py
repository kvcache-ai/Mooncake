import argparse
import json
import subprocess
import sys
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_RUNNER = SCRIPT_DIR.parent / "master_trace_runner.py"

VERDICT_EXIT = {"pass": 0, "regression": 1, "invalid": 2, "inconclusive": 3}
# The suite assigns these per profile; letting them through as trailing runner
# flags would silently overwrite the port and result-dir it handed out.
MANAGED_FLAGS = ("--model", "--result-dir", "--base-port", "--current-port", "--runs")


def fail(message):
    print(f"run_suite: {message}", file=sys.stderr)
    raise SystemExit(2)


def worst_verdict(verdicts):
    for name in ("invalid", "regression", "inconclusive"):
        if name in verdicts:
            return name
    if any(name != "pass" for name in verdicts):
        return "invalid"
    return "pass"


def read_gate(path, returncode):
    # A missing, truncated or inconsistent gate file is a void measurement,
    # never a pass.
    if not path.is_file():
        return {}
    try:
        gate = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return {}
    if not isinstance(gate, dict):
        return {}
    verdict = gate.get("verdict")
    if not isinstance(verdict, str) or VERDICT_EXIT.get(verdict) != returncode:
        return {}
    return gate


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
    gate = read_gate(gate_path, completed.returncode)
    if completed.returncode not in (0, 1, 3) or not gate:
        # The runner exits 2 for usage and accounting failures, which is never
        # a measurement; anything else without a gate file is equally void.
        verdict = "invalid"
    else:
        verdict = gate["verdict"]
    return {
        "model": model,
        "exit": completed.returncode,
        "verdict": verdict,
        "result_dir": str(result_dir),
        "gate": gate,
    }


def main():
    parser = argparse.ArgumentParser(
        description="run the master trace A/B gate for several profiles",
        # Without this, --model is read as an abbreviation of --models and a
        # forwarded runner flag would silently replace the profile list.
        allow_abbrev=False,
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
    for item in extra:
        name = item.split("=", 1)[0]
        if name in MANAGED_FLAGS:
            fail(f"{name} is assigned per profile and cannot be forwarded")
    # The suite resolves both paths before it changes the child's workdir, so a
    # relative --runner or --suite-result-dir does not move under the child.
    args.runner = args.runner.resolve()
    args.suite_result_dir = args.suite_result_dir.resolve()
    args.workdir = str(Path(args.workdir).resolve())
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
