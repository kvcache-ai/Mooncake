"""Exercise the installed Mooncake wheel against an isolated Kubernetes API."""

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import sysconfig
import tempfile
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path
from urllib.request import urlopen

NAMESPACE = "wheel-test"
LEASE = "master"


def free_ports(count):
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(count)]
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]


@contextmanager
def service(command, **kwargs):
    proc = subprocess.Popen(command, start_new_session=True, **kwargs)
    try:
        yield proc
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()


def wait_for(description, processes, check, timeout=50):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for proc in processes:
            if proc.poll() is not None:
                raise RuntimeError(
                    f"{description}: {proc.args[0]} exited {proc.returncode}"
                )
        result = check()
        if result:
            return result
        time.sleep(0.25)
    raise TimeoutError(description)


def health(port):
    try:
        with urlopen(f"http://127.0.0.1:{port}/health", timeout=1) as response:
            return json.load(response)
    except OSError:
        return {}


def store_probe(metadata_port, writer_port, reader_port, key):
    from mooncake.store import MooncakeDistributedStore

    with ExitStack() as stack:
        clients = []
        for port in (writer_port, reader_port):
            client = MooncakeDistributedStore()
            stack.callback(client.close)
            rc = client.setup(
                f"127.0.0.1:{port}",
                f"http://127.0.0.1:{metadata_port}/metadata",
                64 << 20,
                16 << 20,
                "tcp",
                "",
                f"k8s://{NAMESPACE}/{LEASE}",
            )
            if rc != 0:
                raise RuntimeError(f"Lease-based client setup returned {rc}")
            clients.append(client)
        value = bytes(range(256)) * 16
        if clients[0].put(key, value) != 0 or clients[1].get(key) != value:
            raise RuntimeError(f"Store round trip failed for {key}")


def run(envtest_server, assets):
    master = Path(sysconfig.get_path("scripts")) / "mooncake_master"
    kubectl = assets / "kubectl"
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as stack:
        work = Path(tmp)
        env = {
            k: v
            for k, v in os.environ.items()
            if k != "KUBECONFIG" and not k.startswith("KUBERNETES_")
        }
        env.update(
            KUBEBUILDER_ASSETS=str(assets),
            USE_EXISTING_CLUSTER="false",
            TMPDIR=tmp,
            HOME=tmp,
            MC_FORCE_TCP="1",
            MOONCAKE_STORE_BACKEND="centralized",
        )
        output = work / "envtest.out"
        log = stack.enter_context(output.open("w"))
        api = stack.enter_context(
            service([envtest_server], cwd=work, env=env, stdout=log)
        )

        def kubeconfig():
            path = Path(output.read_text().strip())
            return path if path.parent == work and path.is_file() else None

        admin = wait_for("starting envtest", [api], kubeconfig, timeout=90)

        def kube(*args):
            return subprocess.check_output(
                [kubectl, "--kubeconfig", admin, "--request-timeout=5s", *args],
                text=True,
                timeout=10,
            ).strip()

        kube("create", "namespace", NAMESPACE)
        kube("-n", NAMESPACE, "create", "serviceaccount", "wheel")
        kube(
            "-n",
            NAMESPACE,
            "create",
            "role",
            "elector",
            "--resource=leases.coordination.k8s.io",
            "--verb=get,list,watch,create,update,patch",
        )
        kube(
            "-n",
            NAMESPACE,
            "create",
            "rolebinding",
            "elector",
            "--role=elector",
            f"--serviceaccount={NAMESPACE}:wheel",
        )
        config = json.loads(
            kube("config", "view", "--minify", "--flatten", "--raw", "-o", "json")
        )
        config["users"][0]["user"] = {
            "token": kube("-n", NAMESPACE, "create", "token", "wheel")
        }
        restricted = work / "wheel.kubeconfig"
        restricted.write_text(json.dumps(config))
        restricted.chmod(0o600)
        env["KUBECONFIG"] = str(restricted)

        def lease():
            raw = kube(
                "-n",
                NAMESPACE,
                "get",
                "lease",
                LEASE,
                "--ignore-not-found",
                "-o",
                "json",
            )
            return json.loads(raw)["spec"] if raw else {}

        ports = free_ports(10)
        first, second = ports[:3], ports[3:6]

        def launch(profile):
            rpc, metrics, metadata = profile
            return stack.enter_context(
                service(
                    [
                        master,
                        "--enable_ha=true",
                        "--ha_backend_type=k8s",
                        f"--ha_backend_connstring={NAMESPACE}/{LEASE}",
                        "--enable_oplog=false",
                        "--rpc_address=127.0.0.1",
                        f"--rpc_port={rpc}",
                        "--metrics_host=127.0.0.1",
                        f"--metrics_port={metrics}",
                        "--enable_http_metadata_server=true",
                        "--http_metadata_server_host=127.0.0.1",
                        f"--http_metadata_server_port={metadata}",
                        "--rpc_thread_num=2",
                        "--handler_worker_thread_num=2",
                    ],
                    cwd=work,
                    env=env,
                )
            )

        def serving(profile):
            state = health(profile[1])
            if state.get("role") == "leader" and state.get("service_ready") is True:
                spec = lease()
                if spec.get("holderIdentity") == f"127.0.0.1:{profile[0]}":
                    return spec
            return None

        def probe(profile, client_ports, key):
            subprocess.run(
                [
                    sys.executable,
                    "-I",
                    str(Path(__file__).resolve()),
                    "probe",
                    str(profile[2]),
                    *map(str, client_ports),
                    key,
                ],
                check=True,
                timeout=100,
                env=env,
                cwd=work,
            )

        leader = launch(first)
        original = wait_for(
            "first serving leader", [api, leader], lambda: serving(first)
        )
        standby = launch(second)
        live = [api, leader, standby]
        wait_for(
            "standby readiness",
            live,
            lambda: health(second[1]).get("service_ready") is False,
        )
        probe(first, ports[6:8], "before-failover")

        def renewed():
            spec = lease()
            return (
                spec.get("holderIdentity") == original["holderIdentity"]
                and spec.get("renewTime")
                and spec["renewTime"] != original["renewTime"]
            )

        wait_for("lease renewal", live, renewed)
        leader.kill()
        leader.wait(timeout=10)
        promoted = wait_for(
            "standby promotion", [api, standby], lambda: serving(second)
        )
        if promoted.get("leaseTransitions", 0) <= original.get("leaseTransitions", 0):
            raise RuntimeError(
                "Lease transition count did not increase after killing the leader"
            )
        probe(second, ports[8:], "after-failover")
        print(
            "Lease renewed and changed holder; fresh clients wrote and read 4096 bytes before and after failover."
        )


if __name__ == "__main__":
    if sys.argv[1:2] == ["probe"]:
        store_probe(*map(int, sys.argv[2:5]), sys.argv[5])
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--envtest-server", required=True, type=Path)
        parser.add_argument(
            "--assets",
            required=True,
            type=Path,
            help="Directory containing kube-apiserver, etcd and kubectl",
        )
        args = parser.parse_args()
        run(args.envtest_server.resolve(), args.assets.resolve())
