"""Exercise RealClient SSD fallback with real TCP owners and retained logs.

Run once per fault mode with built mooncake_master and ssd_fallback_node binaries.
Each run creates an isolated directory under --work-dir and retains earlier logs.
This runner owns every child it starts.
"""

import argparse
import json
import os
from pathlib import Path
import selectors
import signal
import socket
import subprocess
import tempfile
import time

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--master", required=True, type=Path, help="Master binary")
parser.add_argument("--node", required=True, type=Path, help="SSD fallback node binary")
parser.add_argument(
    "--work-dir",
    required=True,
    type=Path,
    help="Parent directory for retained run logs",
)
parser.add_argument("--fault", choices=("pause", "crash"), default="pause")
parser.add_argument("--read-mode", choices=("single", "batch"), default="single")
args = parser.parse_args()
if not __debug__:
    raise RuntimeError("Run this regression test without Python optimization")
args.master = args.master.resolve(strict=True)
args.node = args.node.resolve(strict=True)
args.work_dir = args.work_dir.resolve()
args.work_dir.mkdir(parents=True, exist_ok=True)
RUN = Path(tempfile.mkdtemp(prefix="ssd-fallback-", dir=args.work_dir))
events = []
children = []


def record(label, value):
    event = {"label": label, "monotonic": time.monotonic(), "value": value}
    events.append(event)
    print(json.dumps(event), flush=True)
    (RUN / "events.json").write_text(json.dumps(events, indent=2))


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def launch(name, argv, env):
    with (RUN / (name + ".stderr.log")).open("w") as log:
        p = subprocess.Popen(
            argv,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=log,
            env=env,
            text=True,
            bufsize=1,
        )
    children.append(p)
    record(name + "_launch", {"pid": p.pid, "argv": argv})
    return p


def receive(p, timeout=90):
    deadline = time.monotonic() + timeout
    sel = selectors.DefaultSelector()
    sel.register(p.stdout, selectors.EVENT_READ)
    try:
        while time.monotonic() < deadline:
            if not sel.select(max(0, deadline - time.monotonic())):
                raise TimeoutError("node response timeout")
            line = p.stdout.readline()
            if not line:
                raise RuntimeError("node exited: " + str(p.poll()))
            try:
                value = json.loads(line)
            except ValueError:
                record("stdout_log", line.rstrip())
                continue
            if isinstance(value, dict):
                return value
            record("stdout_log", value)
    finally:
        sel.close()
    raise TimeoutError("node response timeout")


def command(p, label, op, key="", **kwargs):
    if op == "get" and args.read_mode == "batch":
        op = "get_batch"
    p.stdin.write(json.dumps(dict(op=op, key=key, **kwargs)) + "\n")
    p.stdin.flush()
    reply = receive(p)
    assert master.poll() is None, "master exited during " + label
    record(label, reply)
    assert reply.get("ok"), reply
    return reply["result"]


def query(p, label, key):
    return command(p, label, "query", key)


def types(q):
    return sorted(r["type"] for r in q.get("replicas", []))


def mixed_routes(q, expected=None):
    assert types(q) == ["LOCAL_DISK", "MEMORY"], q
    for replica in q["replicas"]:
        assert replica["complete"] and replica["bytes"] == 4096, q
    routes = {r["type"]: (r["endpoint"], r["id"]) for r in q["replicas"]}
    if expected is not None:
        assert routes == expected, q
    return routes


def read_ok(p, label, key):
    result = command(p, label, "get", key)
    assert (
        result.get("found") and result.get("matches") and result.get("length") == 4096
    ), result
    return result


env = dict(os.environ, GLOG_logtostderr="1")
env.update(
    {
        "MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR": "file_per_key_storage_backend",
        "MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES": str(8 * 1024 * 1024),
        "MC_STORE_PINNED_RESTORE_ARENA_SIZE_BYTES": str(8 * 1024 * 1024),
        "MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES": str(64 * 1024 * 1024),
        "MOONCAKE_OFFLOAD_TOTAL_KEYS_LIMIT": "100",
        "MOONCAKE_OFFLOAD_ENABLE_DISK_WATERMARK_EVICTION": "false",
        "MOONCAKE_OFFLOAD_ENABLE_EVICTION": "true",
        "MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS": "1",
    }
)
hot = None
crash = args.fault == "crash"
try:
    mp = port()
    master_addr = "127.0.0.1:" + str(mp)
    master = launch(
        "master",
        [
            str(args.master),
            "--rpc_address=127.0.0.1",
            "--rpc_port=" + str(mp),
            "--rpc_thread_num=4",
            "--enable_offload=true",
            "--offload_on_evict=false",
            "--promotion_on_hit=false",
            "--client_active_ttl_sec=300",
            "--client_suspicion_ttl_sec=300",
            "--metrics_port=" + str(port()),
            "--http_metadata_server_port=" + str(port()),
        ],
        env,
    )
    deadline = time.monotonic() + 30
    while True:
        try:
            with socket.create_connection(("127.0.0.1", mp), timeout=0.2):
                break
        except OSError:
            assert master.poll() is None, "master exited"
            assert time.monotonic() < deadline, "master startup timed out"
            time.sleep(0.1)

    def node(name, storage=False, cold=False):
        config = dict(
            master=master_addr, endpoint="127.0.0.1:" + str(port()), storage=storage
        )
        node_env = env.copy()
        if cold:
            config["cold_root"] = str(RUN / "ssd")
            Path(config["cold_root"]).mkdir()
            node_env["MOONCAKE_OFFLOAD_FSDIR"] = config["cold_root"]
        p = launch(name, [str(args.node), json.dumps(config)], node_env)
        ready = receive(p, 60)
        record(name + "_ready", ready)
        assert ready.get("ready"), ready
        return p, ready["endpoint"]

    cold, _ = node("cold", storage=True, cold=True)
    reader, _ = node("reader")
    assert command(reader, "put_control", "put", "ssd-control")["rc"] == 0
    hot, _ = node("hot", storage=True)
    assert command(reader, "put_mixed", "put", "mixed", replicas=2)["rc"] == 0
    deadline = time.monotonic() + 90
    while True:
        qc = query(reader, "poll_control", "ssd-control")
        qm = query(reader, "poll_mixed", "mixed")
        if types(qc) == ["LOCAL_DISK", "MEMORY"] and types(qm) == [
            "LOCAL_DISK",
            "MEMORY",
            "MEMORY",
        ]:
            break
        assert time.monotonic() < deadline, "SSD offload did not complete"
        time.sleep(1)
    assert command(cold, "unmount_cold_memory", "unmount")["rc"] == 0
    control = query(reader, "control_disk_only", "ssd-control")
    assert types(control) == ["LOCAL_DISK"], control
    control_disk = control["replicas"][0]
    assert control_disk["complete"] and control_disk["bytes"] == 4096, control
    routes = mixed_routes(query(reader, "mixed_hot_and_disk", "mixed"))
    assert routes["LOCAL_DISK"][0] == control_disk["endpoint"], routes
    read_ok(reader, "healthy_control", "ssd-control")
    os.kill(cold.pid, signal.SIGSTOP)
    try:
        read_ok(reader, "healthy_mixed", "mixed")
    finally:
        os.kill(cold.pid, signal.SIGCONT)
    os.kill(hot.pid, signal.SIGKILL if crash else signal.SIGSTOP)
    if crash:
        hot.wait(timeout=10)
    record("hot_crashed" if crash else "hot_stopped", {"pid": hot.pid})
    mixed_routes(query(reader, "master_before_read", "mixed"), routes)
    result = command(reader, "get_with_hot_stopped", "get", "mixed")
    mixed_routes(query(reader, "master_after_read", "mixed"), routes)
    read_ok(reader, "control_while_hot_stopped", "ssd-control")
    if not crash:
        os.kill(hot.pid, signal.SIGCONT)
        record("hot_resumed", {"pid": hot.pid})
        os.kill(cold.pid, signal.SIGSTOP)
        try:
            read_ok(reader, "recovered_hot_read", "mixed")
        finally:
            os.kill(cold.pid, signal.SIGCONT)
        mixed_routes(query(reader, "master_after_recovery", "mixed"), routes)
        assert command(hot, "unmount_hot_memory", "unmount")["rc"] == 0
        assert types(query(reader, "same_key_disk_only", "mixed")) == ["LOCAL_DISK"]
        read_ok(reader, "same_key_ssd_read", "mixed")
    record(
        "verdict",
        {
            "fallback_success": bool(result.get("found") and result.get("matches")),
            "same_key_ssd_verified": not crash,
            "fault": "SIGKILL" if crash else "SIGSTOP",
            "read_mode": args.read_mode,
        },
    )
    assert (
        result.get("found") and result.get("matches") and result.get("length") == 4096
    ), "hot transfer failure did not fall back to SSD"
finally:
    for p in reversed(children):
        if p.poll() is None:
            try:
                p.send_signal(signal.SIGCONT)
                p.terminate()
            except ProcessLookupError:
                pass
    for p in reversed(children):
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=10)
    record("cleanup", [{"pid": p.pid, "exit": p.returncode} for p in children])
