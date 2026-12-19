"""Exercise the KVCS disk backend with separate Mooncake writer and reader processes."""

import os
import socket
import subprocess
import sys
from pathlib import Path

KEY = "mooncake-kvcs"
VALUE = bytes(range(256)) * 16


def client(action):
    from mooncake.store import MooncakeDistributedStore, ReplicaStatus, ReplicateConfig

    store = MooncakeDistributedStore()
    rc = store.setup(
        socket.gethostbyname(socket.gethostname()),
        "P2PHANDSHAKE",
        0,  # No memory segment to serve the read.
        16 << 20,
        "tcp",
        "",
        "master:50051",
    )
    assert rc == 0, f"setup failed: {rc}"
    try:
        if action == "put":
            config = ReplicateConfig()
            config.replica_num = 0
            config.dfs_replica_num = 1
            rc = store.put(KEY, VALUE, config)
            assert rc == 0, f"put failed: {rc}"
            return

        assert action == "read-remove", action
        (replica,) = store.get_replica_desc(KEY)
        assert replica.status == ReplicaStatus.COMPLETE, replica.status
        assert not replica.is_memory_replica(), "expected a cold read"
        assert store.get(KEY) == VALUE, "KVCS read returned different bytes"
        # The read holds a lease on this key.
        rc = store.remove(KEY, force=True)
        assert rc == 0, f"remove failed: {rc}"
        assert store.is_exist(KEY) == 0, "master still reports the removed key"
    finally:
        store.close()


def main():
    project = f"mooncake-kvcs-{os.getpid()}"

    def compose(*args, check=True, **kwargs):
        return subprocess.run(
            ["docker", "compose", "-p", project, "--profile", "test", *args],
            cwd=Path(__file__).parent,
            check=check,
            **kwargs,
        )

    def run_client(action):
        name = f"{project}-{action}"
        run = ("run", "--rm", "--name", name, "-T", "--no-deps", "client")
        try:
            compose(*run, action, timeout=60)
        except (subprocess.TimeoutExpired, KeyboardInterrupt):
            # Killing the Compose CLI can leave its one-off container running.
            subprocess.run(["docker", "rm", "--force", name], check=False)
            raise

    cli = ("exec", "-T", "efc", "kvcs_cli")
    # Match EncodeKvcsKey to check the provider independently of the master.
    get = (*cli, "get", "--low-level", "--key", f"mc1:{KEY.encode().hex()}")
    try:
        compose("up", "--no-build", "-d", "--wait", "--wait-timeout", "90", "master")
        stats = compose(*cli, "stat", stdout=subprocess.PIPE, text=True).stdout
        print(stats, flush=True)
        assert any(line.split() == ["backends:", "disk"] for line in stats.splitlines())

        run_client("put")
        stored = compose(*get, stdout=subprocess.PIPE).stdout
        assert stored == VALUE, f"EFC returned {len(stored)} bytes"
        run_client("read-remove")
        result = compose(*get, capture_output=True, check=False)
        assert result.returncode == 2 and b"ENOENT" in result.stderr, result
        print("KVCS disk put, cold read and remove passed", flush=True)
    except (Exception, KeyboardInterrupt):
        compose("logs", "--tail", "100", check=False)
        raise
    finally:
        compose("down", "--volumes", "--remove-orphans")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        main()
    else:
        client(sys.argv[1])
