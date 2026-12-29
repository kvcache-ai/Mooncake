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

import json
import os
import socket
import subprocess
import time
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


def test_register_defaults_partial_overrides_and_mooncake_strategy(conductor_server):
    with ConductorClient() as client:
        assert client.setup(f"127.0.0.1:{conductor_server}") == 0

        # Minimal vLLM registration omits dp_rank and hash_profile.
        assert (
            client.register(
                {
                    "instance_id": "py-vllm-default",
                    "endpoint": "tcp://127.0.0.1:29601",
                    "model_name": "m-default",
                    "block_size": 16,
                }
            )
            == 0
        )
        # Empty-string subfields and explicit defaults are idempotent.
        assert (
            client.register(
                {
                    "instance_id": "py-vllm-default",
                    "endpoint": "tcp://127.0.0.1:29601",
                    "model_name": "m-default",
                    "block_size": 16,
                    "hash_profile": {"algorithm": "", "python_hash_seed": ""},
                }
            )
            == 0
        )

        # Partial vLLM override.
        assert (
            client.register(
                {
                    "instance_id": "py-vllm-partial",
                    "endpoint": "tcp://127.0.0.1:29602",
                    "model_name": "m-partial",
                    "block_size": 16,
                    "hash_profile": {
                        "algorithm": "sha256_cbor",
                        "python_hash_seed": "0",
                    },
                }
            )
            == 0
        )

        # Minimal SGLang registration.
        assert (
            client.register(
                {
                    "instance_id": "py-sglang-default",
                    "endpoint": "tcp://127.0.0.1:29603",
                    "publisher_type": "SGLang",
                    "model_name": "m-sglang",
                    "block_size": 16,
                }
            )
            == 0
        )

        # Mooncake requires explicit strategy, then fills remaining subfields.
        assert (
            client.register(
                {
                    "instance_id": "py-mooncake",
                    "endpoint": "tcp://127.0.0.1:29604",
                    "publisher_type": "Mooncake",
                    "model_name": "m-default",
                    "block_size": 16,
                }
            )
            == -600
        )
        assert (
            client.register(
                {
                    "instance_id": "py-mooncake",
                    "endpoint": "tcp://127.0.0.1:29604",
                    "publisher_type": "Mooncake",
                    "model_name": "m-default",
                    "block_size": 16,
                    "hash_profile": {"strategy": "vllm_v1"},
                }
            )
            == 0
        )

        # Incompatible publisher_type / strategy fails with INVALID_PARAMS.
        assert (
            client.register(
                {
                    "instance_id": "py-bad-mix",
                    "endpoint": "tcp://127.0.0.1:29605",
                    "publisher_type": "vLLM",
                    "model_name": "m-bad",
                    "block_size": 16,
                    "hash_profile": {"strategy": "sglang"},
                }
            )
            == -600
        )

        services = client.list_services()
        assert services["ret"] == 0
        assert services["count"] == 4
        by_id = {svc["InstanceID"]: svc for svc in services["services"]}
        assert by_id["py-vllm-default"]["HashProfile"]["strategy"] == "vllm_v1"
        assert by_id["py-vllm-default"]["HashProfile"]["algorithm"] == "sha256"
        assert by_id["py-vllm-default"]["HashProfile"]["index_projection"] == "low64_be"
        assert (
            by_id["py-vllm-default"]["HashProfile"]["python_hash_seed"]
            == "vllm-none-hash"
        )
        assert (
            by_id["py-mooncake"]["HashProfile"]
            == by_id["py-vllm-default"]["HashProfile"]
        )
        assert by_id["py-vllm-partial"]["HashProfile"]["algorithm"] == "sha256_cbor"
        assert by_id["py-vllm-partial"]["HashProfile"]["python_hash_seed"] == "0"
        assert by_id["py-sglang-default"]["HashProfile"]["strategy"] == "sglang"
        assert by_id["py-sglang-default"]["HashProfile"]["algorithm"] == "sha256_raw"
        assert (
            by_id["py-sglang-default"]["HashProfile"]["index_projection"]
            == "first64_be"
        )
