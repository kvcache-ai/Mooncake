#!/usr/bin/env python3
"""Safe etcd MVCC compaction, rolling defragmentation, and NOSPACE recovery CLI.

Implements the Batch OpLog capacity operations runbook documented in
docs/source/deployment/mooncake-store-deployment-guide.md for Mooncake Store
HA clusters backed by etcd.

Examples:
  # Inspect cluster status, quota utilization, alarms, and OpLog floor:
  python3 scripts/management/etcd_oplog_maintenance.py status \\
      --endpoints http://etcd-1:2379,http://etcd-2:2379,http://etcd-3:2379 \\
      --cluster-id mooncake_cluster

  # Dry-run compaction and rolling defrag (followers first, leader last):
  python3 scripts/management/etcd_oplog_maintenance.py maintain \\
      --endpoints http://etcd-1:2379,http://etcd-2:2379,http://etcd-3:2379 \\
      --revision-margin 1000 --dry-run

  # Recover from an etcd NOSPACE alarm after quiescing writes:
  python3 scripts/management/etcd_oplog_maintenance.py maintain \\
      --endpoints http://etcd-1:2379,http://etcd-2:2379,http://etcd-3:2379 \\
      --use-current-revision --allow-nospace --disarm-nospace
"""

from __future__ import annotations

import argparse
import base64
import json
import ssl
import subprocess
import sys
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

# etcdserverpb.AlarmType enum values
ALARM_NONE = 0
ALARM_NOSPACE = 1
ALARM_CORRUPT = 2

ALARM_NAMES = {
    ALARM_NONE: "NONE",
    ALARM_NOSPACE: "NOSPACE",
    ALARM_CORRUPT: "CORRUPT",
}

DEFAULT_COMMAND_TIMEOUT = "30s"
DEFAULT_DEFRAG_TIMEOUT = "120s"
DEFAULT_REVISION_MARGIN = 1000
DEFAULT_DISARM_MAX_QUOTA_RATIO = 0.95


class MaintenanceError(RuntimeError):
    """Raised when a safety invariant or etcdctl operation fails."""


@dataclass(frozen=True)
class EtcdTlsConfig:
    cacert: str | None = None
    cert: str | None = None
    key: str | None = None
    user: str | None = None
    insecure_skip_tls_verify: bool = False
    command_timeout: str = DEFAULT_COMMAND_TIMEOUT
    defrag_timeout: str = DEFAULT_DEFRAG_TIMEOUT
    etcdctl_bin: str = "etcdctl"


@dataclass
class MemberStatus:
    endpoint: str
    member_id: int
    leader_id: int
    is_leader: bool
    revision: int
    db_size: int
    db_size_in_use: int
    version: str = ""
    healthy: bool = True
    health_error: str | None = None
    quota_bytes: int | None = None

    @property
    def fragmentation_bytes(self) -> int:
        return max(self.db_size - self.db_size_in_use, 0)

    @property
    def quota_utilization(self) -> float | None:
        if self.quota_bytes is None or self.quota_bytes <= 0:
            return None
        return self.db_size / float(self.quota_bytes)


@dataclass
class AlarmInfo:
    member_id: int
    alarm_code: int
    alarm_name: str


@dataclass
class OpLogInfo:
    cluster_id: str
    revision: int
    compaction_floor: int | None = None
    durable_batch_id: int | None = None
    durable_last_seq: int | None = None
    live_batch_count: int | None = None


@dataclass
class ClusterSnapshot:
    endpoints: list[str]
    members: list[MemberStatus]
    alarms: list[AlarmInfo]
    leader_endpoint: str | None
    quorum_size: int
    healthy_count: int
    quorum_healthy: bool
    observed_revision: int
    nospace_active: bool
    corrupt_active: bool
    oplog: OpLogInfo | None = None

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        for member_dict, member in zip(data["members"], self.members):
            member_dict["fragmentation_bytes"] = member.fragmentation_bytes
            member_dict["quota_utilization"] = member.quota_utilization
        return data


@dataclass
class MemberDefragResult:
    endpoint: str
    is_leader: bool
    db_size_before: int
    db_size_after: int
    db_size_in_use_before: int
    db_size_in_use_after: int
    reclaimed_bytes: int
    quota_bytes: int | None = None


@dataclass
class MaintenanceReport:
    dry_run: bool
    endpoints: list[str]
    leader_endpoint: str | None
    defrag_order: list[str]
    observed_revision: int
    target_compaction_revision: int | None
    compacted: bool = False
    already_compacted: bool = False
    defragged_members: list[MemberDefragResult] = field(default_factory=list)
    nospace_active_before: bool = False
    nospace_disarmed: bool = False
    probe_verified: bool = False
    before: dict[str, Any] = field(default_factory=dict)
    after: dict[str, Any] | None = None
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def normalize_endpoints(raw_endpoints: str | Sequence[str]) -> list[str]:
    """Split comma/semicolon-separated endpoints and deduplicate in order."""
    items: list[str] = []
    if isinstance(raw_endpoints, str):
        parts = raw_endpoints.replace(";", ",").split(",")
    else:
        parts = []
        for entry in raw_endpoints:
            parts.extend(entry.replace(";", ",").split(","))
    seen: set[str] = set()
    for part in parts:
        ep = part.strip().rstrip("/")
        if not ep:
            continue
        if ep not in seen:
            seen.add(ep)
            items.append(ep)
    if not items:
        raise MaintenanceError("at least one etcd endpoint is required")
    return items


def metrics_url_for_endpoint(endpoint: str, tls: EtcdTlsConfig) -> str:
    if endpoint.startswith(("http://", "https://")):
        base = endpoint.rstrip("/")
    else:
        scheme = "https" if (tls.cacert or tls.cert) else "http"
        base = f"{scheme}://{endpoint.rstrip('/')}"
    return f"{base}/metrics"


def parse_quota_from_metrics(metrics_text: str) -> int | None:
    """Extract etcd_server_quota_backend_bytes from Prometheus text."""
    for line in metrics_text.splitlines():
        if line.startswith("etcd_server_quota_backend_bytes "):
            parts = line.split()
            if len(parts) >= 2:
                try:
                    value = int(float(parts[1]))
                    if value > 0:
                        return value
                except ValueError:
                    return None
    return None


def parse_alarm_code(raw_alarm: Any) -> tuple[int, str]:
    if isinstance(raw_alarm, int):
        return raw_alarm, ALARM_NAMES.get(raw_alarm, f"UNKNOWN({raw_alarm})")
    if isinstance(raw_alarm, str):
        upper = raw_alarm.upper()
        for code, name in ALARM_NAMES.items():
            if upper == name:
                return code, name
        try:
            code = int(raw_alarm)
            return code, ALARM_NAMES.get(code, f"UNKNOWN({code})")
        except ValueError:
            return -1, upper
    return -1, "UNKNOWN"


def _build_ssl_context(tls: EtcdTlsConfig) -> ssl.SSLContext | None:
    if not (tls.cacert or tls.cert or tls.insecure_skip_tls_verify):
        return None
    if tls.insecure_skip_tls_verify:
        ctx = ssl._create_unverified_context()
    else:
        ctx = ssl.create_default_context(cafile=tls.cacert)
    if tls.cert:
        ctx.load_cert_chain(certfile=tls.cert, keyfile=tls.key)
    return ctx


def fetch_quota_bytes_http(
    endpoint: str, tls: EtcdTlsConfig, timeout_sec: float = 5.0
) -> int | None:
    url = metrics_url_for_endpoint(endpoint, tls)
    ctx = _build_ssl_context(tls) if url.startswith("https://") else None
    try:
        with urllib.request.urlopen(url, timeout=timeout_sec, context=ctx) as resp:
            text = resp.read().decode("utf-8", errors="replace")
        return parse_quota_from_metrics(text)
    except (urllib.error.URLError, TimeoutError, OSError, ssl.SSLError):
        return None


def _parse_timeout_seconds(duration: str, fallback: float) -> float:
    text = duration.strip().lower()
    try:
        if text.endswith("ms"):
            return max(float(text[:-2]) / 1000.0, 1.0)
        if text.endswith("s"):
            return max(float(text[:-1]), 1.0)
        if text.endswith("m"):
            return max(float(text[:-1]) * 60.0, 1.0)
        return max(float(text), 1.0)
    except ValueError:
        return fallback


class EtcdClient:
    """Thin wrapper around etcdctl with injectable command runner for testing."""

    def __init__(
        self,
        tls: EtcdTlsConfig,
        runner: Callable[..., subprocess.CompletedProcess[str]] | None = None,
        quota_fetcher: Callable[[str, EtcdTlsConfig], int | None] | None = None,
    ) -> None:
        self.tls = tls
        self._runner = runner or subprocess.run
        self._quota_fetcher = quota_fetcher or fetch_quota_bytes_http

    def _base_cmd(
        self, endpoints: Sequence[str], command_timeout: str | None = None
    ) -> list[str]:
        timeout = command_timeout or self.tls.command_timeout
        cmd = [
            self.tls.etcdctl_bin,
            f"--endpoints={','.join(endpoints)}",
            f"--command-timeout={timeout}",
        ]
        if self.tls.cacert:
            cmd.append(f"--cacert={self.tls.cacert}")
        if self.tls.cert:
            cmd.append(f"--cert={self.tls.cert}")
        if self.tls.key:
            cmd.append(f"--key={self.tls.key}")
        if self.tls.user:
            cmd.append(f"--user={self.tls.user}")
        if self.tls.insecure_skip_tls_verify:
            cmd.append("--insecure-skip-tls-verify")
        return cmd

    def run(
        self,
        endpoints: Sequence[str],
        *args: str,
        command_timeout: str | None = None,
    ) -> subprocess.CompletedProcess[str]:
        cmd = self._base_cmd(endpoints, command_timeout=command_timeout) + list(args)
        proc_timeout = (
            _parse_timeout_seconds(command_timeout or self.tls.command_timeout, 30.0)
            + 10.0
        )
        return self._runner(
            cmd,
            text=True,
            capture_output=True,
            timeout=proc_timeout,
            check=False,
        )

    def run_json(
        self,
        endpoints: Sequence[str],
        *args: str,
        command_timeout: str | None = None,
    ) -> Any:
        result = self.run(
            endpoints, *args, "--write-out=json", command_timeout=command_timeout
        )
        if result.returncode != 0:
            raise MaintenanceError(
                f"etcdctl {' '.join(args)} failed on {','.join(endpoints)}: "
                f"{(result.stderr or result.stdout).strip()}"
            )
        try:
            return json.loads(result.stdout)
        except json.JSONDecodeError as exc:
            raise MaintenanceError(
                f"failed to parse JSON from etcdctl {' '.join(args)}: {exc}"
            ) from exc

    def fetch_member_status(
        self, endpoint: str, quota_override: int | None = None
    ) -> MemberStatus:
        raw = self.run_json([endpoint], "endpoint", "status")
        if not isinstance(raw, list) or not raw:
            raise MaintenanceError(f"empty endpoint status response from {endpoint}")
        entry = raw[0]
        status_obj = entry.get("Status") or {}
        header = status_obj.get("header") or {}
        member_id = int(header.get("member_id", 0))
        leader_id = int(status_obj.get("leader", 0))
        revision = int(header.get("revision", 0))
        db_size = int(status_obj.get("dbSize", 0))
        db_size_in_use = int(status_obj.get("dbSizeInUse", db_size))
        version = str(status_obj.get("version", ""))

        health = self.run([endpoint], "endpoint", "health", "--write-out=json")
        healthy = health.returncode == 0
        health_error: str | None = None
        if health.stdout.strip():
            try:
                health_data = json.loads(health.stdout)
                if isinstance(health_data, list) and health_data:
                    healthy = bool(health_data[0].get("health", healthy))
                    health_error = health_data[0].get("error") or None
            except json.JSONDecodeError:
                pass
        if not healthy and not health_error:
            health_error = (health.stderr or health.stdout).strip() or "unhealthy"

        quota_bytes = (
            quota_override
            if quota_override is not None
            else self._quota_fetcher(endpoint, self.tls)
        )
        return MemberStatus(
            endpoint=endpoint,
            member_id=member_id,
            leader_id=leader_id,
            is_leader=(member_id != 0 and member_id == leader_id),
            revision=revision,
            db_size=db_size,
            db_size_in_use=db_size_in_use,
            version=version,
            healthy=healthy,
            health_error=health_error,
            quota_bytes=quota_bytes,
        )

    def fetch_alarms(self, endpoints: Sequence[str]) -> list[AlarmInfo]:
        raw = self.run_json(endpoints, "alarm", "list")
        alarms: list[AlarmInfo] = []
        for entry in raw.get("alarms") or []:
            code, name = parse_alarm_code(entry.get("alarm", ALARM_NONE))
            alarms.append(
                AlarmInfo(
                    member_id=int(entry.get("memberID", 0)),
                    alarm_code=code,
                    alarm_name=name,
                )
            )
        return alarms

    def fetch_oplog_info(self, endpoints: Sequence[str], cluster_id: str) -> OpLogInfo:
        prefix = f"/oplog/{cluster_id}/"
        keys_resp = self.run_json(
            endpoints, "get", prefix + "batches/", "--prefix", "--keys-only"
        )
        revision = int((keys_resp.get("header") or {}).get("revision", 0))
        live_batches = len(keys_resp.get("kvs") or [])

        floor_resp = self.run_json(
            endpoints,
            "get",
            prefix + "snapshot/compaction_floor",
            f"--rev={revision}",
        )
        compaction_floor: int | None = None
        floor_kvs = floor_resp.get("kvs") or []
        if floor_kvs:
            raw_floor = base64.b64decode(floor_kvs[0]["value"]).decode("utf-8").strip()
            compaction_floor = int(raw_floor)

        durable_resp = self.run_json(
            endpoints,
            "get",
            prefix + "durable_prefix",
            f"--rev={revision}",
        )
        durable_batch_id: int | None = None
        durable_last_seq: int | None = None
        durable_kvs = durable_resp.get("kvs") or []
        if durable_kvs:
            durable_obj = json.loads(
                base64.b64decode(durable_kvs[0]["value"]).decode("utf-8")
            )
            durable_batch_id = int(durable_obj.get("batch_id", 0))
            durable_last_seq = int(durable_obj.get("last_seq", 0))

        return OpLogInfo(
            cluster_id=cluster_id,
            revision=revision,
            compaction_floor=compaction_floor,
            durable_batch_id=durable_batch_id,
            durable_last_seq=durable_last_seq,
            live_batch_count=live_batches,
        )

    def compact(self, endpoint: str, revision: int) -> tuple[bool, bool]:
        """Compact etcd physically at revision.

        Returns (compacted, already_compacted).
        """
        result = self.run([endpoint], "compact", str(revision), "--physical")
        if result.returncode == 0:
            return True, False
        combined = f"{result.stderr}\n{result.stdout}".lower()
        if "required revision has been compacted" in combined:
            return False, True
        raise MaintenanceError(
            f"etcdctl compact {revision} failed on {endpoint}: "
            f"{(result.stderr or result.stdout).strip()}"
        )

    def defrag(self, endpoint: str) -> None:
        result = self.run([endpoint], "defrag", command_timeout=self.tls.defrag_timeout)
        if result.returncode != 0:
            raise MaintenanceError(
                f"etcdctl defrag failed on {endpoint}: "
                f"{(result.stderr or result.stdout).strip()}"
            )

    def disarm_alarms(self, endpoints: Sequence[str]) -> None:
        result = self.run(endpoints, "alarm", "disarm")
        if result.returncode != 0:
            raise MaintenanceError(
                f"etcdctl alarm disarm failed: "
                f"{(result.stderr or result.stdout).strip()}"
            )

    def verify_probe(self, endpoints: Sequence[str], probe_key: str) -> None:
        probe_val = "mooncake-etcd-maintenance-probe"
        put_res = self.run(endpoints, "put", probe_key, probe_val)
        if put_res.returncode != 0:
            raise MaintenanceError(
                f"post-recovery probe put failed on {probe_key}: "
                f"{(put_res.stderr or put_res.stdout).strip()}"
            )
        try:
            get_res = self.run_json(endpoints, "get", probe_key)
            kvs = get_res.get("kvs") or []
            if len(kvs) != 1:
                raise MaintenanceError(
                    f"post-recovery probe get returned {len(kvs)} keys for {probe_key}"
                )
        finally:
            del_res = self.run(endpoints, "del", probe_key)
            if del_res.returncode != 0:
                raise MaintenanceError(
                    f"post-recovery probe cleanup del failed on {probe_key}: "
                    f"{(del_res.stderr or del_res.stdout).strip()}"
                )


def inspect_cluster(
    client: EtcdClient,
    endpoints: Sequence[str],
    *,
    quota_override: int | None = None,
    cluster_id: str | None = None,
) -> ClusterSnapshot:
    eps = normalize_endpoints(endpoints)
    members: list[MemberStatus] = []
    errors: list[str] = []
    for ep in eps:
        try:
            members.append(
                client.fetch_member_status(ep, quota_override=quota_override)
            )
        except MaintenanceError as exc:
            errors.append(str(exc))

    quorum_size = (len(eps) // 2) + 1
    if len(members) < quorum_size:
        raise MaintenanceError(
            f"only {len(members)}/{len(eps)} endpoints responded to status "
            f"(quorum={quorum_size}): {'; '.join(errors)}"
        )

    reachable_eps = [m.endpoint for m in members]
    alarms = client.fetch_alarms(reachable_eps)
    leader_members = [m for m in members if m.is_leader]
    leader_endpoint = leader_members[0].endpoint if leader_members else None
    healthy_count = sum(1 for m in members if m.healthy)
    observed_revision = max((m.revision for m in members), default=0)
    nospace_active = any(a.alarm_code == ALARM_NOSPACE for a in alarms)
    corrupt_active = any(a.alarm_code == ALARM_CORRUPT for a in alarms)

    oplog_info: OpLogInfo | None = None
    if cluster_id:
        query_eps = [leader_endpoint] if leader_endpoint else reachable_eps
        oplog_info = client.fetch_oplog_info(query_eps, cluster_id)

    return ClusterSnapshot(
        endpoints=eps,
        members=members,
        alarms=alarms,
        leader_endpoint=leader_endpoint,
        quorum_size=quorum_size,
        healthy_count=healthy_count,
        quorum_healthy=(healthy_count >= quorum_size and leader_endpoint is not None),
        observed_revision=observed_revision,
        nospace_active=nospace_active,
        corrupt_active=corrupt_active,
        oplog=oplog_info,
    )


def plan_defrag_order(snapshot: ClusterSnapshot) -> list[str]:
    """Order reachable members for rolling defrag: followers first, leader last."""
    followers = [m.endpoint for m in snapshot.members if not m.is_leader]
    leaders = [m.endpoint for m in snapshot.members if m.is_leader]
    return followers + leaders


def select_compaction_revision(
    observed_revision: int,
    *,
    explicit_revision: int | None,
    use_current_revision: bool,
    revision_margin: int,
) -> int | None:
    if observed_revision <= 0:
        raise MaintenanceError(
            f"invalid observed cluster revision {observed_revision}; cannot compact"
        )
    if explicit_revision is not None:
        if explicit_revision <= 0:
            raise MaintenanceError("--revision must be a positive integer")
        if explicit_revision > observed_revision:
            raise MaintenanceError(
                f"requested --revision {explicit_revision} exceeds observed "
                f"cluster revision {observed_revision}"
            )
        return explicit_revision
    if use_current_revision:
        return observed_revision
    if revision_margin < 0:
        raise MaintenanceError("--revision-margin must be >= 0")
    target = observed_revision - revision_margin
    if target <= 1:
        return None
    return target


def _assert_safe_to_proceed(
    snapshot: ClusterSnapshot, *, allow_nospace: bool, context: str
) -> None:
    if snapshot.corrupt_active:
        raise MaintenanceError(
            f"{context}: etcd CORRUPT alarm is active; aborting automated maintenance"
        )
    non_nospace = [
        a for a in snapshot.alarms if a.alarm_code not in (ALARM_NONE, ALARM_NOSPACE)
    ]
    if non_nospace:
        names = ", ".join(sorted({a.alarm_name for a in non_nospace}))
        raise MaintenanceError(
            f"{context}: unexpected etcd alarm(s) active ({names}); aborting"
        )
    if snapshot.nospace_active and not allow_nospace:
        raise MaintenanceError(
            f"{context}: etcd NOSPACE alarm is active; quiesce mutations and "
            "re-run with --allow-nospace (and --disarm-nospace after verifying "
            "space reclamation)"
        )
    if snapshot.leader_endpoint is None:
        raise MaintenanceError(f"{context}: no elected etcd leader found; aborting")
    if len(snapshot.members) < snapshot.quorum_size:
        raise MaintenanceError(
            f"{context}: reachable members ({len(snapshot.members)}) below "
            f"quorum ({snapshot.quorum_size}); aborting"
        )
    # Under NOSPACE, linearizable health probes can fail even when members are up.
    if not snapshot.nospace_active and not snapshot.quorum_healthy:
        raise MaintenanceError(
            f"{context}: cluster quorum is unhealthy "
            f"({snapshot.healthy_count}/{len(snapshot.endpoints)} healthy, "
            f"quorum={snapshot.quorum_size}); aborting"
        )


def run_maintenance(
    client: EtcdClient,
    endpoints: Sequence[str],
    *,
    explicit_revision: int | None = None,
    use_current_revision: bool = False,
    revision_margin: int = DEFAULT_REVISION_MARGIN,
    allow_nospace: bool = False,
    disarm_nospace: bool = False,
    disarm_max_quota_ratio: float = DEFAULT_DISARM_MAX_QUOTA_RATIO,
    quota_override: int | None = None,
    cluster_id: str | None = None,
    skip_defrag: bool = False,
    verify_probe_key: str | None = None,
    dry_run: bool = False,
) -> MaintenanceReport:
    if disarm_nospace and not allow_nospace:
        raise MaintenanceError("--disarm-nospace requires --allow-nospace")
    if not (0.0 < disarm_max_quota_ratio <= 1.0):
        raise MaintenanceError("--disarm-max-quota-ratio must be in (0, 1]")

    before = inspect_cluster(
        client, endpoints, quota_override=quota_override, cluster_id=cluster_id
    )
    _assert_safe_to_proceed(before, allow_nospace=allow_nospace, context="pre-check")

    if len(before.members) < len(before.endpoints):
        raise MaintenanceError(
            f"pre-check: refusing rolling maintenance while "
            f"{len(before.endpoints) - len(before.members)} member(s) are unreachable"
        )

    target_rev = select_compaction_revision(
        before.observed_revision,
        explicit_revision=explicit_revision,
        use_current_revision=use_current_revision,
        revision_margin=revision_margin,
    )
    defrag_order = [] if skip_defrag else plan_defrag_order(before)
    warnings: list[str] = []
    if target_rev is None:
        warnings.append(
            f"observed revision {before.observed_revision} is within "
            f"--revision-margin={revision_margin}; skipping compaction"
        )
    if before.nospace_active and not disarm_nospace:
        warnings.append(
            "NOSPACE alarm is active and --disarm-nospace was not specified; "
            "alarm will remain armed after defrag"
        )

    report = MaintenanceReport(
        dry_run=dry_run,
        endpoints=before.endpoints,
        leader_endpoint=before.leader_endpoint,
        defrag_order=defrag_order,
        observed_revision=before.observed_revision,
        target_compaction_revision=target_rev,
        nospace_active_before=before.nospace_active,
        before=before.to_dict(),
        warnings=warnings,
    )
    if dry_run:
        return report

    assert before.leader_endpoint is not None
    if target_rev is not None:
        compacted, already_compacted = client.compact(
            before.leader_endpoint, target_rev
        )
        report.compacted = compacted
        report.already_compacted = already_compacted

    before_by_ep = {m.endpoint: m for m in before.members}
    for ep in defrag_order:
        client.defrag(ep)
        post_step = inspect_cluster(
            client, before.endpoints, quota_override=quota_override
        )
        _assert_safe_to_proceed(
            post_step,
            allow_nospace=allow_nospace,
            context=f"post-defrag check ({ep})",
        )
        prev_member = before_by_ep[ep]
        curr_member = next(m for m in post_step.members if m.endpoint == ep)
        report.defragged_members.append(
            MemberDefragResult(
                endpoint=ep,
                is_leader=prev_member.is_leader,
                db_size_before=prev_member.db_size,
                db_size_after=curr_member.db_size,
                db_size_in_use_before=prev_member.db_size_in_use,
                db_size_in_use_after=curr_member.db_size_in_use,
                reclaimed_bytes=prev_member.db_size - curr_member.db_size,
                quota_bytes=curr_member.quota_bytes,
            )
        )

    after = inspect_cluster(
        client, before.endpoints, quota_override=quota_override, cluster_id=cluster_id
    )

    if disarm_nospace and after.nospace_active:
        for member in after.members:
            if member.quota_bytes is None or member.quota_bytes <= 0:
                raise MaintenanceError(
                    f"cannot verify quota headroom on {member.endpoint} before "
                    "disarming NOSPACE; pass --quota-bytes explicitly"
                )
            max_allowed = int(member.quota_bytes * disarm_max_quota_ratio)
            if member.db_size >= member.quota_bytes or member.db_size > max_allowed:
                raise MaintenanceError(
                    f"refusing to disarm NOSPACE: {member.endpoint} dbSize="
                    f"{member.db_size} exceeds safe threshold {max_allowed} "
                    f"(quota={member.quota_bytes})"
                )
        client.disarm_alarms(before.endpoints)
        after = inspect_cluster(
            client,
            before.endpoints,
            quota_override=quota_override,
            cluster_id=cluster_id,
        )
        if after.nospace_active:
            raise MaintenanceError("NOSPACE alarm remained active after alarm disarm")
        if not after.quorum_healthy:
            raise MaintenanceError(
                "cluster did not return to healthy quorum after disarming NOSPACE"
            )
        report.nospace_disarmed = True

    if verify_probe_key:
        client.verify_probe(before.endpoints, verify_probe_key)
        report.probe_verified = True

    report.after = after.to_dict()
    return report


def _add_common_etcd_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--endpoints",
        required=True,
        help="Comma- or semicolon-separated list of all etcd member endpoints.",
    )
    parser.add_argument(
        "--cluster-id", help="Optional Mooncake HA cluster_id to inspect."
    )
    parser.add_argument(
        "--quota-bytes", type=int, help="Override etcd quota-backend-bytes."
    )
    parser.add_argument("--cacert", help="Path to etcd CA certificate.")
    parser.add_argument("--cert", help="Path to etcd client TLS certificate.")
    parser.add_argument("--key", help="Path to etcd client TLS private key.")
    parser.add_argument(
        "--user", help="etcdctl --user credentials (username[:password])."
    )
    parser.add_argument(
        "--insecure-skip-tls-verify",
        action="store_true",
        help="Skip TLS certificate verification when contacting etcd.",
    )
    parser.add_argument(
        "--command-timeout",
        default=DEFAULT_COMMAND_TIMEOUT,
        help=f"etcdctl command timeout (default: {DEFAULT_COMMAND_TIMEOUT}).",
    )
    parser.add_argument(
        "--defrag-timeout",
        default=DEFAULT_DEFRAG_TIMEOUT,
        help=f"etcdctl defrag timeout per member (default: {DEFAULT_DEFRAG_TIMEOUT}).",
    )
    parser.add_argument(
        "--etcdctl",
        default="etcdctl",
        help="Path to the etcdctl binary (default: etcdctl).",
    )
    parser.add_argument(
        "--json-output",
        type=Path,
        help="Optional path to write the full JSON report.",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Safe etcd MVCC compaction, rolling member-by-member defragmentation, "
            "and NOSPACE guardrail helper for Mooncake Store Batch OpLog HA."
        )
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    status_p = subparsers.add_parser(
        "status",
        help="Inspect etcd cluster health, DB size, quota utilization, and alarms.",
    )
    _add_common_etcd_args(status_p)
    status_p.add_argument(
        "--fail-on-nospace",
        action="store_true",
        help="Exit with code 2 if an etcd NOSPACE alarm is active.",
    )
    status_p.add_argument(
        "--fail-on-unhealthy",
        action="store_true",
        help="Exit with code 2 if cluster quorum is unhealthy.",
    )
    status_p.add_argument(
        "--max-quota-ratio",
        type=float,
        help="Exit with code 2 if any member's dbSize/quota exceeds this ratio (0-1].",
    )

    maint_p = subparsers.add_parser(
        "maintain",
        help="Run safe compaction and rolling defrag (followers first, leader last).",
    )
    _add_common_etcd_args(maint_p)
    rev_group = maint_p.add_mutually_exclusive_group()
    rev_group.add_argument(
        "--revision",
        type=int,
        help="Explicit etcd revision to compact through (with --physical).",
    )
    rev_group.add_argument(
        "--use-current-revision",
        action="store_true",
        help=(
            "Compact through the latest observed cluster revision "
            "(recommended only when mutations are quiesced or for NOSPACE recovery)."
        ),
    )
    maint_p.add_argument(
        "--revision-margin",
        type=int,
        default=DEFAULT_REVISION_MARGIN,
        help=(
            "Revisions to retain below the observed cluster revision when neither "
            "--revision nor --use-current-revision is set "
            f"(default: {DEFAULT_REVISION_MARGIN})."
        ),
    )
    maint_p.add_argument(
        "--allow-nospace",
        action="store_true",
        help="Allow running compaction/defrag while an etcd NOSPACE alarm is active.",
    )
    maint_p.add_argument(
        "--disarm-nospace",
        action="store_true",
        help=(
            "Disarm NOSPACE alarm after confirming every member is below quota "
            "(requires --allow-nospace)."
        ),
    )
    maint_p.add_argument(
        "--disarm-max-quota-ratio",
        type=float,
        default=DEFAULT_DISARM_MAX_QUOTA_RATIO,
        help=(
            "Maximum allowed dbSize/quota ratio per member to permit disarming "
            f"NOSPACE (default: {DEFAULT_DISARM_MAX_QUOTA_RATIO})."
        ),
    )
    maint_p.add_argument(
        "--skip-defrag",
        action="store_true",
        help="Only run compaction without defragmenting members.",
    )
    maint_p.add_argument(
        "--verify-probe-key",
        help=(
            "Optional scratch key to put/get/delete after maintenance to verify "
            "write/read recovery."
        ),
    )
    maint_p.add_argument(
        "--dry-run",
        action="store_true",
        help="Inspect cluster and print the maintenance plan without mutating etcd.",
    )
    return parser


def _emit_json(payload: dict[str, Any], json_output: Path | None) -> None:
    rendered = json.dumps(payload, indent=2, sort_keys=True) + "\n"
    if json_output is not None:
        json_output.parent.mkdir(parents=True, exist_ok=True)
        json_output.write_text(rendered, encoding="utf-8")
    sys.stdout.write(rendered)


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    tls = EtcdTlsConfig(
        cacert=args.cacert,
        cert=args.cert,
        key=args.key,
        user=args.user,
        insecure_skip_tls_verify=args.insecure_skip_tls_verify,
        command_timeout=args.command_timeout,
        defrag_timeout=args.defrag_timeout,
        etcdctl_bin=args.etcdctl,
    )
    client = EtcdClient(tls)

    try:
        if args.command == "status":
            snap = inspect_cluster(
                client,
                args.endpoints,
                quota_override=args.quota_bytes,
                cluster_id=args.cluster_id,
            )
            _emit_json(snap.to_dict(), args.json_output)
            if args.fail_on_nospace and snap.nospace_active:
                sys.stderr.write("ERROR: etcd NOSPACE alarm is active\n")
                return 2
            if args.fail_on_unhealthy and not snap.quorum_healthy:
                sys.stderr.write("ERROR: etcd cluster quorum is unhealthy\n")
                return 2
            if args.max_quota_ratio is not None:
                if not (0.0 < args.max_quota_ratio <= 1.0):
                    raise MaintenanceError("--max-quota-ratio must be in (0, 1]")
                for member in snap.members:
                    util = member.quota_utilization
                    if util is not None and util > args.max_quota_ratio:
                        sys.stderr.write(
                            f"ERROR: {member.endpoint} quota utilization "
                            f"{util:.3f} exceeds {args.max_quota_ratio:.3f}\n"
                        )
                        return 2
            return 0

        report = run_maintenance(
            client,
            args.endpoints,
            explicit_revision=args.revision,
            use_current_revision=args.use_current_revision,
            revision_margin=args.revision_margin,
            allow_nospace=args.allow_nospace,
            disarm_nospace=args.disarm_nospace,
            disarm_max_quota_ratio=args.disarm_max_quota_ratio,
            quota_override=args.quota_bytes,
            cluster_id=args.cluster_id,
            skip_defrag=args.skip_defrag,
            verify_probe_key=args.verify_probe_key,
            dry_run=args.dry_run,
        )
        _emit_json(report.to_dict(), args.json_output)
        return 0
    except MaintenanceError as exc:
        sys.stderr.write(f"ERROR: {exc}\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
