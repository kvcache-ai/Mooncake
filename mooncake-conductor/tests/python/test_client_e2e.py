"""Python client e2e against a real conductor process.

Spins up a real ``mooncake_conductor`` subprocess with a temporary JSON config
and asserts through the pybind client over the RPC channel.
Run from the repo root:

    CONDUCTOR_BINARY=mooncake-conductor/build/mooncake_conductor \
      python3.12 -m pytest mooncake-conductor/tests/python/test_client_e2e.py -v

Requires an installed wheel with Conductor support, pytest, msgpack and pyzmq.
The client always uses the installed public API, including its native extension.
"""

from __future__ import annotations

import array
import json
import os
import socket
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.request import Request, urlopen

import msgpack
import pytest
import zmq

from mooncake.conductor import ConductorClient

REPO_ROOT = Path(__file__).resolve().parents[3]


def _candidate_ports() -> tuple[int, int]:
    # Keep both sockets bound until the kernel has chosen two distinct ports.
    with socket.socket() as http, socket.socket() as rpc:
        http.bind(("127.0.0.1", 0))
        rpc.bind(("127.0.0.1", 0))
        return http.getsockname()[1], rpc.getsockname()[1]


def _log_tail(log_path: Path, max_bytes: int = 4000) -> str:
    with open(log_path, "rb") as f:
        f.seek(0, os.SEEK_END)
        size = f.tell()
        f.seek(max(0, size - max_bytes))
        return f.read().decode(errors="replace")


def _wait_for_listeners(proc: subprocess.Popen, log_path: Path, rpc_port: int) -> bool:
    """Return False for a port collision. Fail the test for other startup errors."""
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        # Poll before reading the log: if the child wrote a bind error and
        # exited between the two calls, the collision check below must still
        # see the error and let the fixture retry.
        returncode = proc.poll()
        log = log_path.read_text(errors="replace")
        if (
            "RPC server failed err=address in used" in log
            or "HTTP server failed err=Address already in use" in log
        ):
            return False
        if returncode is not None:
            pytest.fail(f"conductor exited early rc={returncode}:\n{log}")
        if "Failed to start HTTP server" in log or "Failed to start RPC server" in log:
            pytest.fail(f"conductor listener failed:\n{log}")
        # RPC starts after HTTP. A TCP connect alone can reach a competing
        # listener before our child has even tried to bind.
        if f"RPC server listening port={rpc_port}\n" in log:
            return True
        time.sleep(0.05)
    pytest.fail(f"conductor did not start:\n{_log_tail(log_path)}")


@pytest.fixture
def conductor_endpoints(tmp_path):
    path = tmp_path / "conductor.json"
    env = dict(os.environ, CONDUCTOR_CONFIG_PATH=str(path), CONDUCTOR_LOG_LEVEL="info")
    server_library_path = env.pop("CONDUCTOR_SERVER_LD_LIBRARY_PATH", None)
    if server_library_path is not None:
        env["LD_LIBRARY_PATH"] = server_library_path
    binary = os.environ["CONDUCTOR_BINARY"]  # points at the built binary
    for attempt in range(1, 4):
        http_port, rpc_port = _candidate_ports()
        path.write_text(
            json.dumps(
                {
                    "http_server_port": http_port,
                    "rpc_server_port": rpc_port,
                    "services": [],
                }
            )
        )
        log_path = tmp_path / f"conductor-{attempt}.log"
        with log_path.open("w") as log:
            proc = subprocess.Popen([binary], env=env, stdout=log, stderr=log)
            try:
                if _wait_for_listeners(proc, log_path, rpc_port):
                    yield rpc_port, http_port
                    return
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
                print(f"Conductor attempt {attempt}:\n{_log_tail(log_path)}")
    pytest.fail(
        f"conductor ports still in use after {attempt} attempts:\n{_log_tail(log_path)}"
    )


@pytest.fixture
def conductor_server(conductor_endpoints):
    return conductor_endpoints[0]


@pytest.mark.parametrize(
    "occupied_endpoint, listening", [("http", True), ("rpc", True), ("rpc", False)]
)
def test_startup_with_occupied_port(occupied_endpoint, listening, monkeypatch, request):
    with socket.socket() as competitor:
        popen = subprocess.Popen

        def race_first_launch(*args, env, **kwargs):
            if competitor.getsockname()[1] == 0:
                config = json.loads(Path(env["CONDUCTOR_CONFIG_PATH"]).read_text())
                competitor.bind(
                    ("127.0.0.1", config[f"{occupied_endpoint}_server_port"])
                )
                if listening:
                    competitor.listen()
            return popen(*args, env=env, **kwargs)

        monkeypatch.setattr(subprocess, "Popen", race_first_launch)
        rpc_port, http_port = request.getfixturevalue("conductor_endpoints")
        assert competitor.getsockname()[1] not in (http_port, rpc_port)
        with ConductorClient() as client:
            assert client.setup(f"127.0.0.1:{rpc_port}") == 0
            assert client.health_check() == 0


@pytest.mark.parametrize("endpoint", ["http", "rpc"])
def test_bind_conflict_exits_nonzero(tmp_path, endpoint):
    config_path = tmp_path / "conductor.json"
    log_path = tmp_path / "conductor.log"
    with socket.socket() as competitor:
        competitor.bind(("127.0.0.1", 0))
        competitor.listen()
        occupied_port = competitor.getsockname()[1]
        if endpoint == "http":
            http_port, rpc_port = occupied_port, 0
        else:
            http_port, _ = _candidate_ports()
            rpc_port = occupied_port
        config_path.write_text(
            json.dumps(
                {
                    "http_server_port": http_port,
                    "rpc_server_port": rpc_port,
                    "services": [],
                }
            )
        )
        env = dict(
            os.environ,
            CONDUCTOR_CONFIG_PATH=str(config_path),
            CONDUCTOR_LOG_LEVEL="info",
        )
        server_library_path = env.pop("CONDUCTOR_SERVER_LD_LIBRARY_PATH", None)
        if server_library_path is not None:
            env["LD_LIBRARY_PATH"] = server_library_path
        with log_path.open("w") as log:
            proc = subprocess.Popen(
                [os.environ["CONDUCTOR_BINARY"]],
                env=env,
                stdout=log,
                stderr=log,
            )
            try:
                returncode = proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
                pytest.fail(
                    f"conductor did not exit after {endpoint} bind failure:\n"
                    f"{_log_tail(log_path)}"
                )
    assert returncode == 1
    log = log_path.read_text(errors="replace")
    if endpoint == "http":
        assert "Failed to start HTTP server" in log
        assert "HTTP server listening port=" not in log
        assert "Shutting down HTTP server" not in log
    else:
        assert "RPC server failed err=address in used" in log
        assert "Failed to start RPC server" in log
        assert "Manager is running" not in log


def test_query_roundtrip(conductor_server):
    with ConductorClient() as client:
        assert client.setup(f"127.0.0.1:{conductor_server}") == 0
        assert client.health_check() == 0
        result = client.query(model_name="m", block_size=16, token_ids=[1, 2, 3])
        assert result["ret"] == 0
        assert result["hits"] == {}
        assert client.list_services() == {"ret": 0, "count": 0, "services": []}
    assert client.health_check() == 1
    assert client.close() == 0


def test_unavailable_codes(conductor_server):
    client = ConductorClient()
    # Before setup(): ret is CONDUCTOR_UNAVAILABLE (-2000)
    assert client.query(model_name="m", block_size=16, token_ids=[])["ret"] == -2000
    assert client.health_check() == 1


@pytest.mark.parametrize(
    "bad_addr, expected", [("invalid", -600), ("127.0.0.1:1", -900)]
)
def test_failed_setup_replaces_connection(conductor_server, bad_addr, expected):
    client = ConductorClient()
    addr = f"127.0.0.1:{conductor_server}"
    try:
        assert client.setup(addr) == 0
        assert client.health_check() == 0
        assert client.setup(bad_addr, 200, 200) == expected
        assert client.health_check() == 1
        assert client.list_services()["ret"] == -2000
        assert client.query(model_name="m", block_size=4, token_ids=[])["ret"] == -2000
        assert client.setup(addr) == 0
        assert client.health_check() == 0
        # Replacing an active connection with another successful setup works.
        assert client.setup(addr) == 0
        assert client.health_check() == 0
        assert client.close() == client.close() == 0
        assert client.health_check() == 1
        assert client.setup(bad_addr, 200, 200) == expected
        assert client.health_check() == 1
        assert client.setup(addr) == 0
        assert client.health_check() == 0
    finally:
        client.close()


@pytest.mark.parametrize("rank", [0, 12])
def test_query_rank_keys_match_http(conductor_endpoints, rank):
    rpc_port, http_port = conductor_endpoints
    vectors = json.loads(
        (
            REPO_ROOT
            / "mooncake-conductor/tests/fixtures/hash_golden_vectors_sha256.json"
        ).read_text()
    )
    case = vectors["cases"][0]
    profile = {k: v for k, v in vectors["profile"].items() if k != "root_digest"}
    tokens = case["token_ids"]
    expected = len(case["expected"]) * case["block_size"]
    client = ConductorClient()
    with zmq.Context() as context, context.socket(zmq.XPUB) as publisher:
        publisher.setsockopt(zmq.LINGER, 0)
        port = publisher.bind_to_random_port("tcp://127.0.0.1")
        try:
            assert client.setup(f"127.0.0.1:{rpc_port}") == 0
            assert (
                client.register(
                    {
                        "instance_id": "rank-test",
                        "endpoint": f"tcp://127.0.0.1:{port}",
                        "model_name": "rank-model",
                        "block_size": case["block_size"],
                        "dp_rank": rank,
                        "hash_profile": profile,
                    }
                )
                == 0
            )
            assert publisher.poll(3000), "No ZMQ subscription"
            assert publisher.recv().startswith(b"\x01")
            event = {
                "type": "BlockStored",
                "block_hashes": [int(h["projected_decimal"]) for h in case["expected"]],
                "parent_block_hash": None,
                "token_ids": tokens,
                "block_size": case["block_size"],
                "lora_id": None,
                "lora_name": None,
                "medium": "GPU",
                "cache_salt": None,
            }
            publisher.send_multipart(
                [
                    b"",
                    (0).to_bytes(8, "big"),
                    msgpack.packb([time.time(), [event], rank]),
                ]
            )
            deadline = time.monotonic() + 5
            while True:
                result = client.query(
                    model_name="rank-model",
                    block_size=case["block_size"],
                    token_ids=tokens,
                )
                assert result["ret"] == 0
                hit = result["hits"].get("rank-test", {})
                if hit.get("longest_matched") == expected:
                    break
                assert time.monotonic() < deadline, result
                time.sleep(0.02)
            assert hit["dp"] == {str(rank): expected}
            assert hit["device"] == expected
            assert "gpu" not in hit
            assert "npu" not in hit
            assert set(hit["rank_matches"]) == {str(rank)}
            assert hit["rank_matches"][str(rank)]["device"] == expected
            assert "gpu" not in hit["rank_matches"][str(rank)]
            assert "npu" not in hit["rank_matches"][str(rank)]
            request = Request(
                f"http://127.0.0.1:{http_port}/query",
                data=msgpack.packb(
                    {
                        "model": "rank-model",
                        "block_size": case["block_size"],
                        "token_ids": tokens,
                    }
                ),
                headers={"Content-Type": "application/msgpack"},
            )
            with urlopen(request, timeout=3) as response:
                http_result = msgpack.unpackb(response.read(), raw=False)
            # Both channels expose the same tier names, rank keys and token counts.
            assert result["hits"] == http_result["instances"]
            if rank == 0:

                class SubArray(array.array):
                    def __iter__(self):
                        return iter(tokens)

                    def __getitem__(self, idx):
                        return tokens[idx]

                unaligned_i64 = memoryview(
                    bytearray(b"\xff" + array.array("q", tokens).tobytes())
                )[1:].cast("q")
                containers = [
                    tuple(tokens),
                    array.array("i", tokens),
                    array.array("q", tokens),
                    unaligned_i64,
                    SubArray("i", [0] * len(tokens)),
                ]
                try:
                    import numpy as np

                    containers.extend(
                        [
                            np.array(tokens, dtype=np.int32),
                            np.array(tokens, dtype=np.int64),
                            np.ma.masked_array(tokens, mask=False, dtype=np.int32),
                        ]
                    )
                except ImportError:
                    pass
                for payload in containers:
                    res = client.query(
                        model_name="rank-model",
                        block_size=case["block_size"],
                        token_ids=payload,
                    )
                    assert res["ret"] == 0
                    assert res["hits"]["rank-test"]["longest_matched"] == expected
            services = client.list_services()
            assert services["ret"] == 0
            assert services["count"] == 1
            assert services["services"][0]["InstanceID"] == "rank-test"
            assert services["services"][0]["DPRank"] == rank
            view = client.get_global_view()
            assert view["ret"] == 0
            assert view["context_count"] == 1
            assert view["contexts"][0]["instances"] == {"rank-test": {rank}}
            assert view["contexts"][0]["prefix_count"] == len(case["expected"])
            assert client.unregister("rank-test", dp_rank=rank) == 0
            assert client.list_services() == {"ret": 0, "count": 0, "services": []}
            assert client.unregister("rank-test", dp_rank=rank) == -2001
        finally:
            client.close()


@pytest.mark.skipif(sys.platform != "linux", reason="Linux listen(0) backlog semantics")
@pytest.mark.parametrize("timeouts", [(-1, -1), (100, 300)])
@pytest.mark.parametrize("replace", [False, True])
def test_cancel_connecting_pool_clients(timeouts, replace):
    # The seed fills the accept queue. New connections cannot complete until
    # we release the listener, including any started after cancellation.
    with ThreadPoolExecutor(max_workers=17) as workers, socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(0)
        client = ConductorClient()
        assert client.setup(f"127.0.0.1:{listener.getsockname()[1]}", *timeouts) == 0
        start = threading.Barrier(17, timeout=5)

        def query():
            start.wait()
            return client.query("m", block_size=16, token_ids=[1])["ret"]

        calls = [workers.submit(query) for _ in range(16)]
        start.wait()
        stop = (
            workers.submit(client.setup, "bad", -1, -1)
            if replace
            else workers.submit(client.close)
        )
        assert stop.result(timeout=2) == (-600 if replace else 0)
        assert all(call.result(timeout=2) < 0 for call in calls)


def test_lifecycle_and_health_check_release_gil(conductor_server):
    # 1. health_check() releases the GIL while waiting on a stalled peer, and
    # close() cancels an in-flight -1 timeout RPC without blocking indefinitely.
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)
        port = listener.getsockname()[1]
        accepted = []
        stop_accept = threading.Event()

        def accept_loop():
            listener.settimeout(0.05)
            while not stop_accept.is_set():
                try:
                    conn, _ = listener.accept()
                    accepted.append(conn)
                except socket.timeout:
                    pass
                except OSError:
                    break

        t_acc = threading.Thread(target=accept_loop, daemon=True)
        t_acc.start()
        try:
            client = ConductorClient()
            assert client.setup(f"127.0.0.1:{port}", 1000, 200) == 0

            stop_spin = threading.Event()
            spin_started = threading.Event()
            ticks = [0]

            def spinner():
                spin_started.set()
                while not stop_spin.is_set():
                    ticks[0] += 1
                    time.sleep(0.002)

            t_spin = threading.Thread(target=spinner)
            t_spin.start()
            assert spin_started.wait(timeout=1.0)
            try:
                ticks_before = ticks[0]
                assert client.health_check() == 2
                ticks_after = ticks[0]
            finally:
                stop_spin.set()
                t_spin.join(timeout=2.0)
            assert ticks_after - ticks_before >= 10

            assert client.setup(f"127.0.0.1:{port}", -1, -1) == 0
            q_res = {}

            def run_query():
                q_res["v"] = client.query(
                    model_name="m", block_size=16, token_ids=[1, 2, 3]
                )

            t_q = threading.Thread(target=run_query, daemon=True)
            t_q.start()
            saw_request_bytes = False
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                if len(accepted) >= 2:
                    accepted[-1].settimeout(0.05)
                    try:
                        if accepted[-1].recv(16, socket.MSG_PEEK):
                            saw_request_bytes = True
                            break
                    except (socket.timeout, OSError):
                        pass
                time.sleep(0.01)
            assert saw_request_bytes, "timed out waiting for in-flight RPC bytes"
            close_res = {}

            def run_close():
                close_res["v"] = client.close()

            t0 = time.monotonic()
            t_close = threading.Thread(target=run_close, daemon=True)
            t_close.start()
            t_close.join(timeout=2.0)
            assert not t_close.is_alive(), "client.close() hung on stalled RPC"
            assert close_res.get("v") == 0
            assert time.monotonic() - t0 < 2.0
            t_q.join(timeout=2.0)
            assert not t_q.is_alive()
            assert q_res["v"]["ret"] != 0
            assert client.health_check() == 1
        finally:
            stop_accept.set()
            for conn in accepted:
                try:
                    conn.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                conn.close()
            t_acc.join(timeout=2.0)

    # 2. Concurrent setup/close/health_check/query against a live server.
    addr = f"127.0.0.1:{conductor_server}"
    client = ConductorClient()
    assert client.setup(addr) == 0
    stop = threading.Event()
    succeeded = threading.Event()
    unavailable = threading.Event()
    errors = []

    def reader():
        while not stop.is_set():
            try:
                hc = client.health_check()
                assert hc in (0, 1, 2)
                res = client.query(model_name="m", block_size=16, token_ids=[1, 2])
                assert res["ret"] in (0, -2000, -900, -901)
                if res["ret"] == 0:
                    succeeded.set()
                elif res["ret"] == -2000:
                    unavailable.set()
            except Exception as exc:  # pragma: no cover
                errors.append(exc)
                return

    threads = [threading.Thread(target=reader, daemon=True) for _ in range(4)]
    for t in threads:
        t.start()
    try:
        for _ in range(6):
            succeeded.clear()
            assert succeeded.wait(timeout=5)
            assert client.close() == 0
            unavailable.clear()
            assert unavailable.wait(timeout=5)
            assert client.setup(addr) == 0
    finally:
        stop.set()
        client.close()
        for t in threads:
            t.join(timeout=2.0)
    assert all(not t.is_alive() for t in threads)
    assert not errors
