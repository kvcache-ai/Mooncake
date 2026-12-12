"""Hardware tests for an isolated master with enable_offload=true and offload_on_evict=false."""

import ctypes
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from unittest.mock import patch
from urllib.request import urlopen

from mooncake.store import MooncakeDistributedStore


def payload():
    return bytes(range(256)) * 16384


def connect(store, offload_dir=None):
    return store.setup(
        "127.0.0.1",
        os.environ["MC_METADATA_SERVER"],
        (64 << 20) if offload_dir else 0,
        32 << 20,
        "tcp",
        "",
        os.environ["MASTER_SERVER"],
        enable_ssd_offload=bool(offload_dir),
        ssd_offload_path=offload_dir or "",
    )


def replica_types(store, key):
    return sorted(
        "memory"
        if d.is_memory_replica()
        else "offload"
        if d.is_local_disk_replica()
        else "other"
        for d in store.batch_get_replica_desc([key]).get(key, [])
    )


def read_in_peer(key):
    peer = MooncakeDistributedStore()
    check = unittest.TestCase()
    check.assertEqual(connect(peer), 0)
    try:
        check.assertEqual(replica_types(peer, key), ["offload"])
        before = peer.get_offload_rpc_read_count()
        check.assertEqual(peer.get(key), payload())
        check.assertEqual(peer.get_offload_rpc_read_count(), before + 1)
    finally:
        peer.close()


def wait_for(predicate, description):
    deadline = time.monotonic() + 30
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError(f"Timed out waiting for {description}")
        time.sleep(0.1)


def restore_in_peer(owner, key):
    # Do not refresh the read lease while waiting for it to expire.
    wait_for(
        lambda: key
        in owner.batch_replica_clear([key], segment_name=owner.get_hostname()),
        "the memory replica to clear",
    )
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(
            (
                "AWS_",
                "MOONCAKE_S3_",
                "MOONCAKE_DISTRIBUTED_",
                "MOONCAKE_DFS_",
                "MOONCAKE_OFFLOAD_",
                "MOONCAKE_TEST_CUOBJECT_",
            )
        )
    }
    subprocess.run(
        [sys.executable, __file__, "--reader", key], env=env, check=True, timeout=60
    )


@contextmanager
def offload_owner():
    import boto3
    from botocore.config import Config

    bucket = os.environ["MOONCAKE_S3_BUCKET"]
    s3 = boto3.client(
        "s3",
        endpoint_url=os.environ["MOONCAKE_S3_ENDPOINT"],
        region_name=os.environ["MOONCAKE_S3_REGION"],
        config=Config(
            s3={
                "addressing_style": "path"
                if os.getenv("MOONCAKE_S3_PATH_STYLE", "").lower() in ("true", "1")
                else "virtual"
            }
        ),
        aws_access_key_id=os.getenv("MOONCAKE_S3_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("MOONCAKE_S3_SECRET_ACCESS_KEY"),
        aws_session_token=os.getenv("MOONCAKE_S3_SESSION_TOKEN"),
    )
    root = os.environ["MOONCAKE_DISTRIBUTED_ROOT_DIR"].strip("/")
    prefix = (root + "/" if root else "") + "trial-" + uuid.uuid4().hex + "/"
    settings = {
        "MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR": "distributed_storage_backend",
        "MOONCAKE_DISTRIBUTED_FS_TYPE": "s3",
        "MOONCAKE_S3_TRANSPORT": "cuobject",
        "MOONCAKE_DISTRIBUTED_ROOT_DIR": "/" + prefix,
        "MOONCAKE_DFS_ROOT_DIR": "/" + prefix,
        "MOONCAKE_DFS_FS_ADAPTER": "s3",
        "MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS": "1",
    }
    with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, settings):
        owner = MooncakeDistributedStore()
        try:
            unittest.TestCase().assertEqual(connect(owner, directory), 0)
            yield owner, s3, bucket, prefix
        finally:
            try:
                owner.close()
            finally:
                # This includes a failed startup probe within our private prefix.
                for obj in s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get(
                    "Contents", []
                ):
                    s3.delete_object(Bucket=bucket, Key=obj["Key"])


@contextmanager
def reject_put():
    token_puts = []

    class Unavailable(BaseHTTPRequestHandler):
        def do_PUT(self):
            token_puts.append(bool(self.headers.get("x-amz-rdma-token")))
            body = b"<Error><Code>ServiceUnavailable</Code></Error>"
            self.send_response(503)
            self.send_header("Content-Type", "application/xml")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Unavailable) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            yield server.server_port, token_puts
        finally:
            server.shutdown()
            thread.join()


def offload_counts():
    # This master has a single active owner. A NACK is counted after the master
    # processes the asynchronous failure, so sampling metadata now is meaningful.
    url = os.getenv("MOONCAKE_TEST_MASTER_METRICS_URL", "http://127.0.0.1:9003/metrics")
    totals = [0, 0]
    with urlopen(url, timeout=3) as response:
        for line in response:
            for i, name in enumerate(
                (b"master_offload_failed_total{", b"master_offload_completed_total{")
            ):
                if line.startswith(name):
                    totals[i] += int(float(line.split()[1]))
    return tuple(totals)


@unittest.skipUnless(
    os.getenv("MOONCAKE_TEST_CUOBJECT") == "1", "requires an RDMA-enabled S3 endpoint"
)
class CuObjectOffloadTest(unittest.TestCase):
    def test_restore_from_peer_after_memory_clear(self):
        key = "cuobject/restore-" + uuid.uuid4().hex
        with offload_owner() as (owner, s3, bucket, prefix):
            self.assertEqual(owner.put(key, payload()), 0)
            wait_for(
                lambda: replica_types(owner, key) == ["memory", "offload"],
                "the offload replica",
            )
            contents = s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get(
                "Contents", []
            )
            self.assertEqual(len(contents), 1)
            with s3.get_object(Bucket=bucket, Key=contents[0]["Key"])["Body"] as body:
                self.assertEqual(body.read(), payload())
            restore_in_peer(owner, key)

    def run_fault_case(self, mode):
        library = os.getenv("MOONCAKE_TEST_CUOBJECT_FAULT_LIBRARY")
        if not library:
            self.skipTest("requires the cuobject_offload_faults library")
        previous = os.getenv("LD_PRELOAD", "")
        env = dict(
            os.environ,
            LD_PRELOAD=library + (":" + previous if previous else ""),
            MOONCAKE_TEST_CUOBJECT_PEER_PRELOAD=previous,
        )
        subprocess.run(
            [sys.executable, __file__, "--failed-put", mode],
            env=env,
            check=True,
            timeout=120,
        )

    def test_failed_put_with_confirmed_fence(self):
        self.run_fault_case("confirmed")

    def test_failed_put_with_unconfirmed_fence(self):
        self.run_fault_case("unconfirmed")

    def check_failed_put(self, mode):
        hooks = ctypes.CDLL(None)
        failed = "cuobject-failed-" + uuid.uuid4().hex
        other = "cuobject-next-" + uuid.uuid4().hex
        with reject_put() as (port, token_puts):
            arm = hooks.cuobject_test_arm
            arm.argtypes = [
                ctypes.c_char_p,
                ctypes.c_char_p,
                ctypes.c_int,
                ctypes.c_int,
            ]
            arm.restype = None
            arm(failed.encode(), other.encode(), port, mode == "unconfirmed")
            with offload_owner() as (owner, _, _, _):
                failures, completed = offload_counts()
                self.assertEqual(hooks.cuobject_test_confirmed_resets(), 0)
                self.assertEqual(owner.put(failed, b"F" * (4 << 20)), 0)
                wait_for(
                    lambda: offload_counts()[0] > failures,
                    "the master's failed PUT acknowledgement",
                )
                self.assertEqual(offload_counts(), (failures + 1, completed))
                self.assertEqual(token_puts, [True])
                self.assertEqual(hooks.cuobject_test_confirmed_resets(), 1)
                self.assertEqual(replica_types(owner, failed), ["memory"])

                self.assertEqual(owner.put(other, payload()), 0)
                if mode == "confirmed":
                    wait_for(
                        lambda: replica_types(owner, other) == ["memory", "offload"],
                        "the next key to offload",
                    )
                    self.assertEqual(hooks.cuobject_test_next_key_puts(), 1)
                    restore_in_peer(owner, other)
                    self.assertEqual(offload_counts(), (failures + 1, completed + 1))
                else:
                    wait_for(
                        lambda: offload_counts()[0] > failures + 1,
                        "the master to acknowledge the quarantined owner rejected the next offload",
                    )
                    self.assertEqual(offload_counts(), (failures + 2, completed))
                    self.assertEqual(replica_types(owner, other), ["memory"])
                    self.assertEqual(hooks.cuobject_test_next_key_puts(), 0)
                self.assertEqual(replica_types(owner, failed), ["memory"])
                self.assertEqual(token_puts, [True])


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--reader":
        read_in_peer(sys.argv[2])
    elif len(sys.argv) == 3 and sys.argv[1] == "--failed-put":
        # The injector is already loaded in this owner. Its peer starts normally.
        os.environ["LD_PRELOAD"] = os.environ.pop("MOONCAKE_TEST_CUOBJECT_PEER_PRELOAD")
        CuObjectOffloadTest().check_failed_put(sys.argv[2])
    else:
        unittest.main()
