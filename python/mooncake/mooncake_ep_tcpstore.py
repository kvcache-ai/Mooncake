"""TCPStore helpers shared by Mooncake EP buffer implementations."""

import pickle
import socket
import time
from contextlib import contextmanager
from datetime import timedelta
from typing import Any, Callable, Iterator, List, Optional, Tuple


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
