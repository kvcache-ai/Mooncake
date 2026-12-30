"""Unit and live-etcd integration tests for scripts/management/etcd_oplog_maintenance.py."""

from __future__ import annotations

import base64
import json
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import etcd_oplog_maintenance as maint


def _cp(stdout: str = "", stderr: str = "", returncode: int = 0):
    return subprocess.CompletedProcess(
        args=["etcdctl"], returncode=returncode, stdout=stdout, stderr=stderr
    )


class FakeEtcdCluster:
    """In-memory multi-member etcdctl fake for deterministic maintenance tests."""

    def __init__(
        self,
        members: dict[str, dict],
        *,
        alarms: list[dict] | None = None,
        quota_bytes: int | None = 2 * 1024 * 1024 * 1024,
        defrag_db_size: int = 1024 * 1024,
        degrade_after_defrag: str | None = None,
        already_compacted: bool = False,
        oplog_data: dict[str, Any] | None = None,
    ) -> None:
        self.members = {ep: dict(info) for ep, info in members.items()}
        self.alarms = list(alarms or [])
        self.quota_bytes = quota_bytes
        self.defrag_db_size = defrag_db_size
        self.degrade_after_defrag = degrade_after_defrag
        self.already_compacted = already_compacted
        self.oplog_data = oplog_data or {}
        self.commands: list[list[str]] = []
        self.kv: dict[str, str] = {}

    def quota_fetcher(self, endpoint: str, tls: maint.EtcdTlsConfig) -> int | None:
        return self.quota_bytes

    def runner(self, cmd: list[str], **kwargs):
        self.commands.append(list(cmd))
        ep_arg = next(arg for arg in cmd if arg.startswith("--endpoints="))
        eps = ep_arg.split("=", 1)[1].split(",")
        # Strip global flags to locate subcommand
        sub = [a for a in cmd[1:] if not a.startswith("--")]

        if sub[:2] == ["endpoint", "status"]:
            ep = eps[0]
            m = self.members[ep]
            if m.get("unreachable"):
                return _cp(stderr=f"context deadline exceeded on {ep}", returncode=1)
            payload = [
                {
                    "Endpoint": ep,
                    "Status": {
                        "header": {
                            "member_id": m["member_id"],
                            "revision": m["revision"],
                        },
                        "version": "3.5.12",
                        "dbSize": m["db_size"],
                        "dbSizeInUse": m["db_size_in_use"],
                        "leader": m["leader_id"],
                    },
                }
            ]
            return _cp(stdout=json.dumps(payload))

        if sub[:2] == ["endpoint", "health"]:
            ep = eps[0]
            m = self.members[ep]
            healthy = m.get("healthy", True)
            payload = [{"endpoint": ep, "health": healthy}]
            if not healthy:
                payload[0]["error"] = "unhealthy"
            return _cp(stdout=json.dumps(payload), returncode=0 if healthy else 1)

        if sub[:2] == ["alarm", "list"]:
            return _cp(stdout=json.dumps({"alarms": self.alarms}))

        if sub[:2] == ["alarm", "disarm"]:
            self.alarms = []
            for m in self.members.values():
                m["healthy"] = True
            return _cp(stdout="disarmed\n")

        if sub[:1] == ["compact"]:
            if self.already_compacted:
                return _cp(
                    stderr="Error: etcdserver: mvcc: required revision has been compacted",
                    returncode=1,
                )
            return _cp(stdout="compacted\n")

        if sub[:1] == ["defrag"]:
            ep = eps[0]
            self.members[ep]["db_size"] = self.defrag_db_size
            self.members[ep]["db_size_in_use"] = min(
                self.members[ep]["db_size_in_use"], self.defrag_db_size
            )
            if self.degrade_after_defrag == ep:
                # Degrade two members so a 3-node cluster loses quorum
                degraded = 0
                for other_ep, info in self.members.items():
                    if other_ep != ep and degraded < 2:
                        info["healthy"] = False
                        degraded += 1
            return _cp(stdout="Finished defragmenting\n")

        if sub[:1] == ["get"]:
            key = sub[1]
            if key in self.kv:
                enc_k = base64.b64encode(key.encode()).decode()
                enc_v = base64.b64encode(self.kv[key].encode()).decode()
                return _cp(
                    stdout=json.dumps(
                        {
                            "header": {"revision": 5000},
                            "kvs": [{"key": enc_k, "value": enc_v}],
                        }
                    )
                )
            if key.endswith("/batches/"):
                kvs = [
                    {"key": base64.b64encode(f"{key}{i:020d}".encode()).decode()}
                    for i in range(self.oplog_data.get("live_batches", 0))
                ]
                return _cp(
                    stdout=json.dumps({"header": {"revision": 5000}, "kvs": kvs})
                )
            if (
                key.endswith("/snapshot/compaction_floor")
                and "floor" in self.oplog_data
            ):
                val = base64.b64encode(str(self.oplog_data["floor"]).encode()).decode()
                return _cp(
                    stdout=json.dumps(
                        {
                            "header": {"revision": 5000},
                            "kvs": [{"key": "a", "value": val}],
                        }
                    )
                )
            if key.endswith("/durable_prefix") and "durable" in self.oplog_data:
                raw = json.dumps(self.oplog_data["durable"]).encode()
                val = base64.b64encode(raw).decode()
                return _cp(
                    stdout=json.dumps(
                        {
                            "header": {"revision": 5000},
                            "kvs": [{"key": "a", "value": val}],
                        }
                    )
                )
            return _cp(stdout=json.dumps({"header": {"revision": 5000}, "kvs": []}))

        if sub[:1] == ["put"]:
            self.kv[sub[1]] = sub[2]
            return _cp(stdout="OK\n")

        if sub[:1] == ["del"]:
            self.kv.pop(sub[1], None)
            return _cp(stdout="1\n")

        raise AssertionError(f"unexpected etcdctl command: {cmd}")


def _three_node_members() -> dict[str, dict]:
    # ep1 is leader (member_id=101), ep2 and ep3 are followers
    return {
        "http://etcd-1:2379": {
            "member_id": 101,
            "leader_id": 101,
            "revision": 5000,
            "db_size": 100 * 1024 * 1024,
            "db_size_in_use": 12 * 1024 * 1024,
            "healthy": True,
        },
        "http://etcd-2:2379": {
            "member_id": 102,
            "leader_id": 101,
            "revision": 5000,
            "db_size": 105 * 1024 * 1024,
            "db_size_in_use": 12 * 1024 * 1024,
            "healthy": True,
        },
        "http://etcd-3:2379": {
            "member_id": 103,
            "leader_id": 101,
            "revision": 4999,
            "db_size": 110 * 1024 * 1024,
            "db_size_in_use": 12 * 1024 * 1024,
            "healthy": True,
        },
    }


class TestEtcdOpLogMaintenanceUnit(unittest.TestCase):
    def test_rolling_defrag_followers_first_leader_last(self) -> None:
        fake = FakeEtcdCluster(_three_node_members(), defrag_db_size=14 * 1024 * 1024)
        client = maint.EtcdClient(
            maint.EtcdTlsConfig(),
            runner=fake.runner,
            quota_fetcher=fake.quota_fetcher,
        )
        eps = ["http://etcd-1:2379", "http://etcd-2:2379", "http://etcd-3:2379"]
        report = maint.run_maintenance(client, eps, revision_margin=500)

        self.assertEqual(report.leader_endpoint, "http://etcd-1:2379")
        self.assertEqual(report.target_compaction_revision, 4500)
        self.assertTrue(report.compacted)
        self.assertEqual(
            report.defrag_order,
            ["http://etcd-2:2379", "http://etcd-3:2379", "http://etcd-1:2379"],
        )
        defrag_cmds = [cmd for cmd in fake.commands if "defrag" in cmd]
        self.assertEqual(
            [cmd[1] for cmd in defrag_cmds],
            [
                "--endpoints=http://etcd-2:2379",
                "--endpoints=http://etcd-3:2379",
                "--endpoints=http://etcd-1:2379",
            ],
        )
        self.assertEqual(len(report.defragged_members), 3)
        self.assertGreater(report.defragged_members[0].reclaimed_bytes, 0)
        self.assertTrue(report.defragged_members[-1].is_leader)

    def test_aborts_immediately_if_quorum_degrades_mid_defrag(self) -> None:
        fake = FakeEtcdCluster(
            _three_node_members(),
            degrade_after_defrag="http://etcd-2:2379",
        )
        client = maint.EtcdClient(
            maint.EtcdTlsConfig(),
            runner=fake.runner,
            quota_fetcher=fake.quota_fetcher,
        )
        eps = ["http://etcd-1:2379", "http://etcd-2:2379", "http://etcd-3:2379"]
        with self.assertRaisesRegex(
            maint.MaintenanceError, "post-defrag check.*unhealthy"
        ):
            maint.run_maintenance(client, eps, revision_margin=100)

        defrag_cmds = [cmd for cmd in fake.commands if "defrag" in cmd]
        self.assertEqual(len(defrag_cmds), 1)
        self.assertIn("--endpoints=http://etcd-2:2379", defrag_cmds[0])

    def test_dry_run_does_not_mutate_etcd(self) -> None:
        fake = FakeEtcdCluster(_three_node_members())
        client = maint.EtcdClient(
            maint.EtcdTlsConfig(),
            runner=fake.runner,
            quota_fetcher=fake.quota_fetcher,
        )
        eps = ["http://etcd-1:2379", "http://etcd-2:2379", "http://etcd-3:2379"]
        report = maint.run_maintenance(client, eps, revision_margin=1000, dry_run=True)

        self.assertTrue(report.dry_run)
        self.assertEqual(report.target_compaction_revision, 4000)
        self.assertEqual(
            report.defrag_order,
            ["http://etcd-2:2379", "http://etcd-3:2379", "http://etcd-1:2379"],
        )
        mutating = [
            cmd
            for cmd in fake.commands
            if any(op in cmd for op in ("compact", "defrag", "disarm"))
        ]
        self.assertEqual(mutating, [])

    def test_refuses_corrupt_alarm_even_with_allow_nospace(self) -> None:
        fake = FakeEtcdCluster(
            _three_node_members(),
            alarms=[{"memberID": 101, "alarm": maint.ALARM_CORRUPT}],
        )
        client = maint.EtcdClient(
            maint.EtcdTlsConfig(),
            runner=fake.runner,
            quota_fetcher=fake.quota_fetcher,
        )
        with self.assertRaisesRegex(maint.MaintenanceError, "CORRUPT"):
            maint.run_maintenance(
                client,
                list(_three_node_members().keys()),
                allow_nospace=True,
                use_current_revision=True,
            )

    def test_refuses_nospace_without_allow_flag(self) -> None:
        fake = FakeEtcdCluster(
            _three_node_members(),
            alarms=[{"memberID": 101, "alarm": maint.ALARM_NOSPACE}],
        )
        client = maint.EtcdClient(
            maint.EtcdTlsConfig(),
            runner=fake.runner,
            quota_fetcher=fake.quota_fetcher,
        )
        with self.assertRaisesRegex(maint.MaintenanceError, "NOSPACE.*--allow-nospace"):
            maint.run_maintenance(
                client, list(_three_node_members().keys()), use_current_revision=True
            )

    def test_refuses_disarm_when_still_above_quota(self) -> None:
        members = _three_node_members()
        for info in members.values():
            info["healthy"] = False  # Linearizable health can fail under NOSPACE
        fake = FakeEtcdCluster(
            members,
            alarms=[{"memberID": 101, "alarm": maint.ALARM_NOSPACE}],
            quota_bytes=16 * 1024 * 1024,
            defrag_db_size=16 * 1024 * 1024,  # Still at quota!
        )
        client = maint.EtcdClient(
            maint.EtcdTlsConfig(),
            runner=fake.runner,
            quota_fetcher=fake.quota_fetcher,
        )
        with self.assertRaisesRegex(
            maint.MaintenanceError, "refusing to disarm NOSPACE"
        ):
            maint.run_maintenance(
                client,
                list(members.keys()),
                use_current_revision=True,
                allow_nospace=True,
                disarm_nospace=True,
            )
        self.assertEqual(len(fake.alarms), 1)

    def test_refuses_disarm_when_quota_unknown(self) -> None:
        fake = FakeEtcdCluster(
            _three_node_members(),
            alarms=[{"memberID": 101, "alarm": maint.ALARM_NOSPACE}],
            quota_bytes=None,
            defrag_db_size=4 * 1024 * 1024,
        )
        client = maint.EtcdClient(
            maint.EtcdTlsConfig(),
            runner=fake.runner,
            quota_fetcher=fake.quota_fetcher,
        )
        with self.assertRaisesRegex(maint.MaintenanceError, "--quota-bytes"):
            maint.run_maintenance(
                client,
                list(_three_node_members().keys()),
                use_current_revision=True,
                allow_nospace=True,
                disarm_nospace=True,
            )

    def test_nospace_recovery_disarms_and_verifies_probe(self) -> None:
        members = _three_node_members()
        for info in members.values():
            info["healthy"] = False
        fake = FakeEtcdCluster(
            members,
            alarms=[{"memberID": 101, "alarm": maint.ALARM_NOSPACE}],
            quota_bytes=64 * 1024 * 1024,
            defrag_db_size=8 * 1024 * 1024,
        )
        client = maint.EtcdClient(
            maint.EtcdTlsConfig(),
            runner=fake.runner,
            quota_fetcher=fake.quota_fetcher,
        )
        report = maint.run_maintenance(
            client,
            list(members.keys()),
            use_current_revision=True,
            allow_nospace=True,
            disarm_nospace=True,
            verify_probe_key="/mooncake-probe",
        )
        self.assertTrue(report.nospace_active_before)
        self.assertTrue(report.nospace_disarmed)
        self.assertTrue(report.probe_verified)
        self.assertEqual(fake.alarms, [])
        self.assertNotIn("/mooncake-probe", fake.kv)

    def test_idempotent_already_compacted_is_handled(self) -> None:
        fake = FakeEtcdCluster(_three_node_members(), already_compacted=True)
        client = maint.EtcdClient(
            maint.EtcdTlsConfig(),
            runner=fake.runner,
            quota_fetcher=fake.quota_fetcher,
        )
        report = maint.run_maintenance(
            client,
            list(_three_node_members().keys()),
            explicit_revision=2000,
            skip_defrag=True,
        )
        self.assertFalse(report.compacted)
        self.assertTrue(report.already_compacted)

    def test_tls_flags_and_oplog_inspection(self) -> None:
        fake = FakeEtcdCluster(
            _three_node_members(),
            oplog_data={
                "live_batches": 12,
                "floor": 40,
                "durable": {"batch_id": 52, "last_seq": 9001},
            },
        )
        tls = maint.EtcdTlsConfig(
            cacert="/etc/etcd/ca.crt",
            cert="/etc/etcd/client.crt",
            key="/etc/etcd/client.key",
            user="ops:secret",
            insecure_skip_tls_verify=True,
        )
        client = maint.EtcdClient(
            tls, runner=fake.runner, quota_fetcher=fake.quota_fetcher
        )
        snap = maint.inspect_cluster(
            client,
            ["http://etcd-1:2379;http://etcd-2:2379,http://etcd-3:2379"],
            cluster_id="cluster_a",
        )
        self.assertIsNotNone(snap.oplog)
        assert snap.oplog is not None
        self.assertEqual(snap.oplog.compaction_floor, 40)
        self.assertEqual(snap.oplog.durable_batch_id, 52)
        self.assertEqual(snap.oplog.live_batch_count, 12)
        first_cmd = fake.commands[0]
        self.assertIn("--cacert=/etc/etcd/ca.crt", first_cmd)
        self.assertIn("--cert=/etc/etcd/client.crt", first_cmd)
        self.assertIn("--key=/etc/etcd/client.key", first_cmd)
        self.assertIn("--user=ops:secret", first_cmd)
        self.assertIn("--insecure-skip-tls-verify", first_cmd)

    def test_revision_validation_and_margin_skip(self) -> None:
        with self.assertRaises(maint.MaintenanceError):
            maint.select_compaction_revision(
                100,
                explicit_revision=101,
                use_current_revision=False,
                revision_margin=10,
            )
        with self.assertRaises(maint.MaintenanceError):
            maint.select_compaction_revision(
                100, explicit_revision=0, use_current_revision=False, revision_margin=10
            )
        self.assertIsNone(
            maint.select_compaction_revision(
                500,
                explicit_revision=None,
                use_current_revision=False,
                revision_margin=1000,
            )
        )
        self.assertEqual(
            maint.select_compaction_revision(
                500,
                explicit_revision=None,
                use_current_revision=True,
                revision_margin=1000,
            ),
            500,
        )


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@unittest.skipUnless(
    shutil.which("etcd") and shutil.which("etcdctl"),
    "requires local etcd and etcdctl binaries",
)
class TestEtcdOpLogMaintenanceLiveEtcd(unittest.TestCase):
    """End-to-end test against a disposable local etcd instance."""

    def test_live_etcd_nospace_compact_defrag_and_disarm(self) -> None:
        client_port = _find_free_port()
        peer_port = _find_free_port()
        endpoint = f"http://127.0.0.1:{client_port}"
        quota_bytes = 8 * 1024 * 1024  # 8 MiB small quota for fast NOSPACE test

        with tempfile.TemporaryDirectory(prefix="mooncake-etcd-maint-") as tmpdir:
            proc = subprocess.Popen(
                [
                    "etcd",
                    "--name=maint-test",
                    f"--data-dir={tmpdir}/data",
                    f"--listen-client-urls={endpoint}",
                    f"--advertise-client-urls={endpoint}",
                    f"--listen-peer-urls=http://127.0.0.1:{peer_port}",
                    f"--initial-advertise-peer-urls=http://127.0.0.1:{peer_port}",
                    f"--initial-cluster=maint-test=http://127.0.0.1:{peer_port}",
                    f"--quota-backend-bytes={quota_bytes}",
                    "--log-level=error",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            try:
                client = maint.EtcdClient(maint.EtcdTlsConfig())
                # Poll with timeout until etcd is ready (no fixed sleep).
                deadline = time.monotonic() + 15.0
                while time.monotonic() < deadline:
                    if proc.poll() is not None:
                        raise RuntimeError(
                            f"etcd exited early: {proc.stderr.read() if proc.stderr else ''}"
                        )
                    res = client.run([endpoint], "endpoint", "health")
                    if res.returncode == 0:
                        break
                    time.sleep(0.1)
                else:
                    raise TimeoutError(
                        "timed out waiting for local etcd to become healthy"
                    )

                # Fill MVCC history until NOSPACE triggers.
                payload = "x" * (256 * 1024)
                hit_nospace = False
                for _ in range(128):
                    res = subprocess.run(
                        [
                            "etcdctl",
                            f"--endpoints={endpoint}",
                            "put",
                            "/mooncake-maint-padding",
                        ],
                        input=payload,
                        text=True,
                        capture_output=True,
                        timeout=15,
                        check=False,
                    )
                    if res.returncode != 0 and "database space exceeded" in res.stderr:
                        hit_nospace = True
                        break
                self.assertTrue(hit_nospace, "expected etcd to reach NOSPACE alarm")

                # Delete the padding key (deletes are still allowed under NOSPACE).
                del_res = client.run([endpoint], "del", "/mooncake-maint-padding")
                self.assertEqual(del_res.returncode, 0, del_res.stderr)

                # Verify status reports NOSPACE and quota fetched from /metrics.
                snap = maint.inspect_cluster(client, [endpoint])
                self.assertTrue(snap.nospace_active)
                self.assertEqual(snap.members[0].quota_bytes, quota_bytes)

                # Run full maintenance recovery.
                report = maint.run_maintenance(
                    client,
                    [endpoint],
                    use_current_revision=True,
                    allow_nospace=True,
                    disarm_nospace=True,
                    verify_probe_key="/mooncake-maint-probe",
                )
                self.assertTrue(report.compacted)
                self.assertTrue(report.nospace_active_before)
                self.assertTrue(report.nospace_disarmed)
                self.assertTrue(report.probe_verified)
                self.assertEqual(len(report.defragged_members), 1)
                self.assertGreater(report.defragged_members[0].reclaimed_bytes, 0)
                self.assertLess(
                    report.defragged_members[0].db_size_after,
                    quota_bytes,
                )
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)
                if proc.stdout:
                    proc.stdout.close()
                if proc.stderr:
                    proc.stderr.close()


if __name__ == "__main__":
    unittest.main()
