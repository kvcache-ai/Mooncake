"""TCPStore helpers shared by Mooncake EP buffer implementations."""

import pickle
import socket
import time
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import timedelta
from typing import Any, Callable, Iterator, List, Optional, Sequence, Tuple


def clone_tcp_store(store: Any) -> Any:
    """Give a buffer its own TCPStore client while preserving lightweight test stores."""
    clone = getattr(type(store), "clone", None)
    return clone(store) if callable(clone) else store


def resolve_membership_transition(
    old_members: List[int], new_members: List[int], capacity_ranks: int
) -> Tuple[List[int], List[int], List[int], List[int], List[int]]:
    """Return ordered old/new members and their survivor/leave/join partitions."""
    old = [int(rank) for rank in old_members]
    new = [int(rank) for rank in new_members]
    for label, members in (("old_members", old), ("active_members", new)):
        if len(set(members)) != len(members):
            raise ValueError(f"{label} must not contain duplicate stable slots.")
        if any(rank < 0 or rank >= capacity_ranks for rank in members):
            raise ValueError(f"{label} contains a slot outside buffer capacity.")
    if not new:
        raise ValueError("active_members must not be empty.")

    old_set = set(old)
    new_set = set(new)
    return (
        old,
        new,
        [rank for rank in new if rank in old_set],
        [rank for rank in old if rank not in new_set],
        [rank for rank in new if rank not in old_set],
    )


def membership_peers_to_disconnect(
    old_members: List[int], new_members: List[int], local_rank: int
) -> List[int]:
    """Select only departing peers, or every old peer when the local rank leaves."""
    if local_rank not in old_members:
        raise ValueError("local stable slot is outside old membership.")
    if local_rank not in new_members:
        return [rank for rank in old_members if rank != local_rank]
    new_set = set(new_members)
    return [rank for rank in old_members if rank not in new_set]


def slice_peer_qp_row(
    qpns: List[int], capacity_ranks: int, local_rank: int, max_qp_count: int
) -> List[int]:
    """Select the remote peer's QPN row addressed to one stable capacity slot."""
    if capacity_ranks <= 0 or not 0 <= local_rank < capacity_ranks:
        raise ValueError("local stable slot must be within positive capacity.")
    qps_per_slot = max_qp_count // capacity_ranks
    expected_qps = qps_per_slot * capacity_ranks
    if expected_qps <= 0 or len(qpns) != expected_qps:
        raise ValueError("peer QPN metadata does not match the capacity layout.")
    start = local_rank * qps_per_slot
    return [int(qpn) for qpn in qpns[start : start + qps_per_slot]]


@contextmanager
def fetch_peer_metadata(
    store: Any,
    rank: int,
    remote_ranks: List[int],
    peer_metadata: Tuple[Any, ...],
    timeout_ms: int,
) -> Iterator[List[Tuple[str, Any]]]:
    """Exchange legacy ``MOONCAKE_EP/{src}/{dst}`` envelopes unchanged."""
    if store is None:
        raise RuntimeError("Mooncake peer metadata exchange requires a TCPStore.")

    outgoing_keys = [f"MOONCAKE_EP/{rank}/{remote}" for remote in remote_ranks]
    incoming_keys = [f"MOONCAKE_EP/{remote}/{rank}" for remote in remote_ranks]
    envelope = pickle.dumps((socket.gethostname(), peer_metadata))
    consumed_incoming_keys = []
    try:
        for key in outgoing_keys:
            store.set(key, envelope)
        if incoming_keys:
            store.wait(incoming_keys, timedelta(milliseconds=timeout_ms))
            remote_metadata = store.multi_get(incoming_keys)
            consumed_incoming_keys.extend(incoming_keys)
        else:
            remote_metadata = []
        yield [pickle.loads(metadata) for metadata in remote_metadata]
    finally:
        for key in consumed_incoming_keys:
            store.delete_key(key)


class TCPStoreCollectives:
    """Small fixed-world Store collectives with per-instance, per-round keys."""

    def __init__(
        self,
        store: Any,
        rank: int,
        world_size: int,
        namespace: str,
        timeout_secs: int,
        cancel_check: Optional[Callable[[], bool]] = None,
    ) -> None:
        if not namespace:
            raise ValueError("store_namespace must be a non-empty string.")
        if timeout_secs <= 0:
            raise ValueError("store_timeout_secs must be positive.")
        if world_size <= 0 or not 0 <= rank < world_size:
            raise ValueError("rank must be within the positive Store world size.")
        if store is None:
            raise RuntimeError("ElasticBuffer.create_elastic requires a TCPStore.")

        self.store = store
        self.rank = rank
        self.world_size = world_size
        self.namespace = namespace
        self.timeout = timedelta(seconds=timeout_secs)
        self._cancel_check = cancel_check
        self._round = 0

    def _wait_keys(self, keys: List[str]) -> None:
        if self._cancel_check is None:
            self.store.wait(keys, self.timeout)
            return
        deadline = time.monotonic() + self.timeout.total_seconds()
        check_fn = getattr(self.store, "check", None)
        while True:
            if self._cancel_check():
                raise RuntimeError("ElasticBuffer Store collective cancelled")
            if callable(check_fn) and check_fn(keys):
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self.store.wait(keys, timedelta(milliseconds=1))
                return
            if callable(check_fn):
                time.sleep(min(0.05, remaining))
                continue
            chunk = min(0.1, remaining)
            try:
                self.store.wait(keys, timedelta(seconds=chunk))
                return
            except Exception:
                if self._cancel_check():
                    raise RuntimeError("ElasticBuffer Store collective cancelled")
                if time.monotonic() >= deadline:
                    raise

    def all_gather(self, operation: str, value: Any) -> List[Any]:
        round_idx = self._round
        self._round += 1
        round_key = f"MOONCAKE_EP_ELASTIC/{self.namespace}/{round_idx}"
        payload_keys = [f"{round_key}/rank/{rank}" for rank in range(self.world_size)]
        ack_key = f"{round_key}/readers"

        self.store.set(
            payload_keys[self.rank], pickle.dumps((operation, self.world_size, value))
        )
        self._wait_keys(payload_keys)
        records = [pickle.loads(item) for item in self.store.multi_get(payload_keys)]
        operations = {record[0] for record in records}
        world_sizes = {record[1] for record in records}
        if operations != {operation}:
            raise RuntimeError(
                "ElasticBuffer Store collective order differs across ranks: "
                f"expected {operation!r}, got {sorted(operations)!r}"
            )
        if world_sizes != {self.world_size}:
            raise RuntimeError(
                "ElasticBuffer Store world sizes differ across ranks: "
                f"expected {self.world_size}, got {sorted(world_sizes)!r}"
            )

        values = [record[2] for record in records]
        if self.store.add(ack_key, 1) == self.world_size:
            for key in payload_keys:
                self.store.delete_key(key)
            self.store.delete_key(ack_key)
        return values

    def broadcast(self, operation: str, value: Any, root: int = 0) -> Any:
        if not 0 <= root < self.world_size:
            raise ValueError("broadcast root is outside the Store world.")
        values = self.all_gather(
            operation,
            value if self.rank == root else None,
        )
        return values[root]

    def barrier(self, operation: str = "barrier") -> None:
        self.all_gather(operation, None)


@dataclass(frozen=True)
class MaskFaultReport:
    rank: int
    local_active_mask: Optional[Tuple[int, ...]] = None
    failed_scaleout_mask: int = 0
    failed_scaleup_mask: int = 0
    reporter_scaleout: int = 0
    reporter_scaleup: int = 0
    generation: Optional[Tuple[int, ...]] = None


@dataclass(frozen=True)
class MaskConsensusDecision:
    epoch: int
    alive_members: Tuple[int, ...]
    active_mask: Tuple[int, ...]
    active_scaleout_mask: Optional[int] = None
    active_scaleup_mask: Optional[int] = None
    proposer_rank: int = -1
    won_cas: bool = False
    fenced_out: bool = False


def _mask_positions(members: Sequence[int], mask: Sequence[int]) -> Tuple[int, ...]:
    """Use member order for a compact mask, otherwise use stable capacity slots."""
    if len(mask) == len(members):
        return tuple(range(len(members)))
    if any(rank < 0 or rank >= len(mask) for rank in members):
        raise ValueError("active mask does not cover all member slots")
    return tuple(members)


def _validate_active_mask(mask: Sequence[int]) -> None:
    if any(bit not in (0, 1) for bit in mask):
        raise ValueError("active mask must contain only 0 or 1")


def project_1d_active_mask(
    members: Sequence[int],
    current_active_mask: Sequence[int],
    reports: Sequence[MaskFaultReport],
) -> Tuple[Tuple[int, ...], Tuple[int, ...]]:
    """Intersect the current mask with every arrived observation and membership."""
    members = tuple(members)
    if len(set(members)) != len(members):
        raise ValueError("members must be unique")
    positions = _mask_positions(members, current_active_mask)
    _validate_active_mask(current_active_mask)
    member_set = set(members)
    reports = [report for report in reports if report.rank in member_set]
    alive = tuple(sorted({report.rank for report in reports}))
    active = [0] * len(current_active_mask)
    for member, position in zip(members, positions):
        active[position] = int(member in alive and current_active_mask[position] == 1)
    for report in reports:
        if report.local_active_mask is not None:
            if len(report.local_active_mask) != len(active):
                raise ValueError("reported active mask has a different length")
            _validate_active_mask(report.local_active_mask)
            active = [a & b for a, b in zip(active, report.local_active_mask)]
    if not any(active):
        raise ValueError("no active member remains")
    return alive, tuple(active)


def project_2d_hybrid_masks(
    members: Sequence[int],
    num_scaleout_ranks: int,
    num_scaleup_ranks: int,
    current_scaleout_mask: int,
    current_scaleup_mask: int,
    reports: Sequence[MaskFaultReport],
    policy: str = "rail",
) -> Tuple[Tuple[int, ...], int, int, Tuple[int, ...]]:
    """Project missing ranks and conflicts deterministically onto a 2D view."""
    members = tuple(members)
    num_scaleout, num_scaleup = num_scaleout_ranks, num_scaleup_ranks
    if (
        num_scaleout <= 0
        or num_scaleup <= 0
        or len(members) != num_scaleout * num_scaleup
        or len(set(members)) != len(members)
    ):
        raise ValueError("members must form a unique, complete 2D topology")
    if policy not in ("rail", "node"):
        raise ValueError("policy must be 'rail' or 'node'")
    if (
        current_scaleout_mask <= 0
        or current_scaleup_mask <= 0
        or current_scaleout_mask >> num_scaleout
        or current_scaleup_mask >> num_scaleup
    ):
        raise ValueError("current masks must be nonempty and within the topology")

    logical = {rank: index for index, rank in enumerate(members)}
    reports = [report for report in reports if report.rank in logical]
    alive = tuple(sorted({report.rank for report in reports}))
    alive_set = set(alive)
    removed = {index for index, member in enumerate(members) if member not in alive_set}
    report_by_logical = {}
    for report in reports:
        index = logical[report.rank]
        previous = report_by_logical.get(index)
        report_by_logical[index] = (
            report
            if previous is None
            else replace(
                previous,
                failed_scaleout_mask=previous.failed_scaleout_mask
                | report.failed_scaleout_mask,
                failed_scaleup_mask=previous.failed_scaleup_mask
                | report.failed_scaleup_mask,
            )
        )
        if report.local_active_mask is not None:
            _validate_active_mask(report.local_active_mask)
            positions = _mask_positions(members, report.local_active_mask)
            removed.update(
                index
                for index, pos in enumerate(positions)
                if not report.local_active_mask[pos]
            )

    scaleout_mask, scaleup_mask = current_scaleout_mask, current_scaleup_mask
    for index in removed:
        if policy == "rail":
            scaleup_mask &= ~(1 << (index % num_scaleup))
        else:
            scaleout_mask &= ~(1 << (index // num_scaleup))
    if policy == "rail":
        for scaleout in range(num_scaleout):
            if not any(
                member in alive_set
                for member in members[
                    scaleout * num_scaleup : (scaleout + 1) * num_scaleup
                ]
            ):
                scaleout_mask &= ~(1 << scaleout)

    # Isolate scale-up conflicts before deciding whether scale-out timeouts
    # are independent faults or a consequence of an already isolated peer.
    for index, report in sorted(report_by_logical.items()):
        reporter_scaleout, reporter_scaleup = divmod(index, num_scaleup)
        for peer_scaleup in range(num_scaleup):
            if not (
                report.failed_scaleup_mask & (1 << peer_scaleup)
                and scaleout_mask & (1 << reporter_scaleout)
                and scaleup_mask & (1 << reporter_scaleup)
                and scaleup_mask & (1 << peer_scaleup)
            ):
                continue
            if policy == "rail":
                scaleup_mask &= ~(1 << max(reporter_scaleup, peer_scaleup))
            else:
                scaleout_mask &= ~(1 << reporter_scaleout)

    for index, report in sorted(report_by_logical.items()):
        reporter_scaleout, reporter_scaleup = divmod(index, num_scaleup)
        for peer_scaleout in range(num_scaleout):
            if not (
                report.failed_scaleout_mask & (1 << peer_scaleout)
                and scaleout_mask & (1 << reporter_scaleout)
                and scaleout_mask & (1 << peer_scaleout)
                and scaleup_mask & (1 << reporter_scaleup)
            ):
                continue
            peer_report = report_by_logical.get(
                peer_scaleout * num_scaleup + reporter_scaleup
            )
            if (
                peer_report is not None
                and peer_report.failed_scaleup_mask
                and not peer_report.failed_scaleup_mask & scaleup_mask
                and not peer_report.failed_scaleout_mask
            ):
                continue
            if policy == "rail":
                scaleup_mask &= ~(1 << reporter_scaleup)
            else:
                scaleout_mask &= ~(1 << max(reporter_scaleout, peer_scaleout))

    if not scaleout_mask or not scaleup_mask:
        raise ValueError("no active 2D view remains")
    active = tuple(
        int(
            bool(scaleout_mask & (1 << (index // num_scaleup)))
            and bool(scaleup_mask & (1 << (index % num_scaleup)))
        )
        for index in range(len(members))
    )
    if any(bit and member not in alive_set for member, bit in zip(members, active)):
        raise ValueError("active 2D view selects a missing member")
    return alive, scaleout_mask, scaleup_mask, active


class TCPStoreMaskConsensus:
    """Commit one authoritative mask view per epoch using Store compare_set."""

    def __init__(
        self,
        store: Any,
        namespace: str,
        rank: int,
        members: Sequence[int],
        timeout_secs: float = 30.0,
        gather_window_secs: float = 0.05,
        cancel_check: Optional[Callable[[], bool]] = None,
    ) -> None:
        if store is None or not callable(getattr(store, "compare_set", None)):
            raise RuntimeError("mask consensus requires Store.compare_set")
        if not callable(getattr(store, "check", None)):
            raise RuntimeError("mask consensus requires Store.check")
        if not namespace or timeout_secs <= 0 or gather_window_secs < 0:
            raise ValueError("namespace and consensus timeouts are invalid")
        self.members = tuple(members)
        if (
            not self.members
            or len(set(self.members)) != len(self.members)
            or rank not in self.members
        ):
            raise ValueError("rank must belong to unique, nonempty members")
        self.store = store
        self.rank = rank
        self.timeout_secs = timeout_secs
        self.gather_window_secs = gather_window_secs
        self.cancel_check = cancel_check
        self._prefix = f"MOONCAKE_EP_MASK/{namespace}"
        self._version_key = f"{self._prefix}/version"

    @staticmethod
    def _as_bytes(value: Any) -> bytes:
        return value.encode("ascii") if isinstance(value, str) else bytes(value)

    @staticmethod
    def _encode(value: Any) -> bytes:
        # Protocol 0 uses ASCII for these integer-only dataclasses, allowing
        # string-only lightweight stores to carry the same pickle unchanged.
        return pickle.dumps(value, protocol=0)

    def _set(self, key: str, value: bytes) -> None:
        try:
            self.store.set(key, value)
        except TypeError:
            self.store.set(key, value.decode("ascii"))

    def _compare_set(self, key: str, expected: bytes, desired: bytes) -> bytes:
        try:
            result = self.store.compare_set(key, expected, desired)
        except TypeError:
            result = self.store.compare_set(
                key, expected.decode("ascii"), desired.decode("ascii")
            )
        return self._as_bytes(result)

    def _decision_key(self, epoch: int) -> str:
        return f"{self._prefix}/epoch/{epoch}/decision"

    def _report_key(self, epoch: int, rank: int) -> str:
        return f"{self._prefix}/epoch/{epoch}/report/{rank}"

    def read_version(self) -> int:
        if not self.store.check([self._version_key]):
            return 0
        return int(self._as_bytes(self.store.get(self._version_key)))

    def read_decision(self, epoch: int) -> Optional[MaskConsensusDecision]:
        key = self._decision_key(epoch)
        if not self.store.check([key]):
            return None
        decision = pickle.loads(self._as_bytes(self.store.get(key)))
        if not isinstance(decision, MaskConsensusDecision) or decision.epoch != epoch:
            raise RuntimeError("invalid mask consensus decision")
        return decision

    def _advance_version(self, current_epoch: int) -> None:
        next_version = str(current_epoch + 1).encode()
        if current_epoch == 0:
            self._compare_set(self._version_key, b"", next_version)
        self._compare_set(self._version_key, str(current_epoch).encode(), next_version)

    def _result(
        self, decision: MaskConsensusDecision, won_cas: bool = False
    ) -> MaskConsensusDecision:
        return replace(
            decision,
            won_cas=won_cas,
            fenced_out=self.rank not in decision.alive_members,
        )

    def propose_and_commit(
        self,
        report: MaskFaultReport,
        *,
        current_epoch: int,
        compute_proposal: Callable[[int, List[MaskFaultReport]], MaskConsensusDecision],
        gather_window_secs: Optional[float] = None,
    ) -> MaskConsensusDecision:
        if current_epoch < 0:
            raise ValueError("current_epoch must be nonnegative")
        next_epoch = current_epoch + 1
        decision = self.read_decision(next_epoch)
        if decision is not None:
            self._advance_version(current_epoch)
            return self._result(decision)
        if report.rank != self.rank:
            raise ValueError("report rank must match consensus rank")

        version = self.read_version()
        previous = self.read_decision(current_epoch) if current_epoch else None
        if version < current_epoch and previous is not None:
            self._advance_version(current_epoch - 1)
            version = self.read_version()
        if version != current_epoch:
            # A competing committer can finish between the initial read and
            # version check; its decision is still the only valid result.
            decision = self.read_decision(next_epoch)
            if decision is not None:
                return self._result(decision)
            raise RuntimeError("current_epoch does not match the committed version")
        if current_epoch and previous is None:
            raise RuntimeError("previous mask consensus decision is missing")

        window = (
            self.gather_window_secs
            if gather_window_secs is None
            else gather_window_secs
        )
        if window < 0:
            raise ValueError("gather_window_secs must be nonnegative")
        self._set(self._report_key(next_epoch, self.rank), self._encode(report))
        deadline = time.monotonic() + min(window, self.timeout_secs)
        decision_key = self._decision_key(next_epoch)
        report_keys = [self._report_key(next_epoch, rank) for rank in self.members]
        while True:
            if self.cancel_check is not None and self.cancel_check():
                raise RuntimeError("mask consensus cancelled")
            decision = self.read_decision(next_epoch)
            if decision is not None:
                self._advance_version(current_epoch)
                return self._result(decision)
            if self.store.check(report_keys):
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(0.01, remaining))

        arrived_keys = [key for key in report_keys if self.store.check([key])]
        reports = [
            pickle.loads(self._as_bytes(value))
            for value in self.store.multi_get(arrived_keys)
        ]
        proposal = compute_proposal(next_epoch, reports)
        if (
            not isinstance(proposal, MaskConsensusDecision)
            or proposal.epoch != next_epoch
        ):
            raise ValueError("proposal must be a decision for the next epoch")
        _validate_active_mask(proposal.active_mask)
        if previous is not None:
            if len(proposal.active_mask) != len(previous.active_mask) or any(
                new and not old
                for new, old in zip(proposal.active_mask, previous.active_mask)
            ):
                raise ValueError("proposal cannot reactivate an active mask bit")
            for new, old in (
                (proposal.active_scaleout_mask, previous.active_scaleout_mask),
                (proposal.active_scaleup_mask, previous.active_scaleup_mask),
            ):
                if old is not None and new is None:
                    raise ValueError("proposal must retain its 2D mask dimensions")
                if new is not None and old is not None and new & ~old:
                    raise ValueError("proposal cannot reactivate a 2D mask bit")
        proposal = replace(
            proposal, proposer_rank=self.rank, won_cas=False, fenced_out=False
        )
        encoded = self._encode(proposal)
        winner = self._compare_set(decision_key, b"", encoded)
        decision = pickle.loads(winner)
        if (
            not isinstance(decision, MaskConsensusDecision)
            or decision.epoch != next_epoch
        ):
            raise RuntimeError("invalid mask consensus decision")
        self._advance_version(current_epoch)
        return self._result(decision, winner == encoded)

    def verify_consensus_view(
        self,
        expected_epoch: int,
        expected_alive: Sequence[int],
        expected_active_mask: Sequence[int],
        *,
        expected_scaleout_mask: Optional[int] = None,
        expected_scaleup_mask: Optional[int] = None,
    ) -> MaskConsensusDecision:
        decision = self.read_decision(expected_epoch)
        if decision is None:
            raise RuntimeError("mask consensus decision is missing")
        if (
            decision.alive_members != tuple(sorted(expected_alive))
            or decision.active_mask != tuple(expected_active_mask)
            or decision.active_scaleout_mask != expected_scaleout_mask
            or decision.active_scaleup_mask != expected_scaleup_mask
        ):
            raise RuntimeError(
                "mask consensus view does not match the committed decision"
            )
        return decision
