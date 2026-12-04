"""Hardware test for an isolated master with enable_offload=true and offload_on_evict=false."""

import os
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from unittest.mock import patch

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


@unittest.skipUnless(
    os.getenv("MOONCAKE_TEST_CUOBJECT") == "1", "requires an RDMA-enabled S3 endpoint"
)
class CuObjectOffloadTest(unittest.TestCase):
    def test_restore_from_peer_after_memory_clear(self):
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
        key = "cuobject/restore-" + uuid.uuid4().hex
        owner = MooncakeDistributedStore()
        settings = {
            "MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR": "distributed_storage_backend",
            "MOONCAKE_DISTRIBUTED_FS_TYPE": "s3",
            "MOONCAKE_S3_TRANSPORT": "cuobject",
            "MOONCAKE_DISTRIBUTED_ROOT_DIR": "/" + prefix,
            "MOONCAKE_DFS_ROOT_DIR": "/" + prefix,
            "MOONCAKE_DFS_FS_ADAPTER": "s3",
            "MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS": "1",
        }
        with tempfile.TemporaryDirectory() as directory, patch.dict(
            os.environ, settings
        ):
            try:
                self.assertEqual(connect(owner, directory), 0)
                self.assertEqual(owner.put(key, payload()), 0)
                deadline = time.monotonic() + 30
                while (
                    "offload" not in replica_types(owner, key)
                    and time.monotonic() < deadline
                ):
                    time.sleep(0.2)
                self.assertEqual(replica_types(owner, key), ["memory", "offload"])
                contents = s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get(
                    "Contents", []
                )
                self.assertEqual(len(contents), 1)
                with s3.get_object(Bucket=bucket, Key=contents[0]["Key"])[
                    "Body"
                ] as body:
                    self.assertEqual(body.read(), payload())

                # Do not refresh the read lease while waiting for it to expire.
                deadline = time.monotonic() + 30
                while key not in owner.batch_replica_clear(
                    [key], segment_name=owner.get_hostname()
                ):
                    if time.monotonic() >= deadline:
                        self.fail("memory replica remained after the lease expired")
                    time.sleep(0.25)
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
                        )
                    )
                }
                subprocess.run(
                    [sys.executable, __file__, "--reader", key],
                    env=env,
                    check=True,
                    timeout=60,
                )
            finally:
                try:
                    owner.close()
                finally:
                    # Scope cleanup to this test's private prefix, including a failed startup probe.
                    for obj in s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get(
                        "Contents", []
                    ):
                        s3.delete_object(Bucket=bucket, Key=obj["Key"])


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--reader":
        read_in_peer(sys.argv[2])
    else:
        unittest.main()
