"""Lightweight P/D compression handshake, profile negotiation, and bounds checks."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from .contracts import (
    BufferSpan,
    ExecutionRole,
    PagedKVCodecProvider,
    validate_execution_role,
)
from .errors import (
    CapacityExceededError,
    FormatMismatchError,
    UnsupportedCapabilityError,
)
from .slots import BoundedSlotPool, ReceiveCredits

PD_PROTOCOL_VERSION = 3


@dataclass(frozen=True)
class PDNegotiatedPeer:
    selected_profile: str
    page_size: int
    slot_ptrs: tuple[tuple[int, ...], ...]
    slot_capacities: tuple[tuple[int, ...], ...]
    credits: ReceiveCredits


def build_pd_registration(
    provider: PagedKVCodecProvider,
    *,
    page_size: int,
    execution: ExecutionRole = "both",
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build P/D handshake metadata describing local profile and receive slots."""
    validate_execution_role(execution)
    if not provider.capabilities.supports_path("pd"):
        raise UnsupportedCapabilityError(
            f"Provider {provider.capabilities.format_id!r} lacks P/D"
        )
    if page_size <= 0:
        raise ValueError("page_size must be positive")
    slots = [
        {"ptrs": [a for a, _ in bufs], "capacities": [c for _, c in bufs]}
        for bufs in (provider.slot_buffers(i) for i in range(provider.slot_count()))
    ]
    reg: dict[str, Any] = {
        "version": PD_PROTOCOL_VERSION,
        "profile": provider.wire_profile,
        "execution": execution,
        "page_size": page_size,
        "static_offset_prefetch_supported": False,
        "slots": slots,
        **(extra or {}),
    }
    if execution in ("decode", "both"):
        alts = [
            {**reg, "profile": alt}
            for alt in getattr(provider, "alternatives", ())
            if alt != provider.wire_profile
        ]
        if alts:
            reg["alternatives"] = alts
    return reg


def negotiate_pd_peer(
    local_supported_profiles: Sequence[str],
    peer_registration: dict[str, Any],
    *,
    local_role: ExecutionRole = "encode",
    expected_page_size: int | None = None,
) -> PDNegotiatedPeer:
    """Validate peer handshake metadata and select a compatible wire profile."""
    validate_execution_role(local_role)
    if not isinstance(peer_registration, dict):
        raise FormatMismatchError("Peer registration must be a dict")
    supported = tuple(local_supported_profiles)
    selected = next(
        (
            cand
            for cand in (peer_registration, *peer_registration.get("alternatives", ()))
            if isinstance(cand, dict)
            and cand.get("version") == PD_PROTOCOL_VERSION
            and isinstance(cand.get("profile"), str)
            and cand["profile"] in supported
        ),
        None,
    )
    if selected is None:
        raise FormatMismatchError(f"No compatible P/D profile in {supported}")
    peer_role = selected.get("execution", "decode")
    if peer_role not in (
        ("decode", "both") if local_role == "encode" else ("encode", "both")
    ):
        raise UnsupportedCapabilityError(
            f"Incompatible P/D roles: {local_role} vs {peer_role}"
        )
    peer_page_size = int(selected.get("page_size", 0))
    if expected_page_size is not None and peer_page_size != expected_page_size:
        raise FormatMismatchError(
            f"Peer page_size {peer_page_size} != {expected_page_size}"
        )
    slots = selected.get("slots")
    if not isinstance(slots, list) or not slots:
        raise FormatMismatchError("Peer registration exposes no receive slots")
    slot_ptrs, slot_caps = [], []
    for item in slots:
        if not isinstance(item, dict):
            raise FormatMismatchError("Invalid peer slot entry")
        ptrs = tuple(int(p) for p in item.get("ptrs", ()))
        caps = tuple(int(c) for c in item.get("capacities", ()))
        if (
            not ptrs
            or len(ptrs) != len(caps)
            or any(p < 0 or c < 0 or (c > 0 and p == 0) for p, c in zip(ptrs, caps))
        ):
            raise FormatMismatchError("Malformed peer slot pointers or capacities")
        slot_ptrs.append(ptrs)
        slot_caps.append(caps)
    return PDNegotiatedPeer(
        str(selected["profile"]),
        peer_page_size,
        tuple(slot_ptrs),
        tuple(slot_caps),
        ReceiveCredits(len(slots)),
    )


def plan_pd_transfer_blocks(
    source_spans: Sequence[BufferSpan], peer: PDNegotiatedPeer, receive_slot_id: int
) -> list[tuple[int, int, int]]:
    """Build bounds-checked ``(src_addr, dst_addr, size)`` Transfer Engine tuples."""
    peer.credits.require_active(receive_slot_id)
    ptrs, caps = peer.slot_ptrs[receive_slot_id], peer.slot_capacities[receive_slot_id]
    if len(source_spans) != len(caps):
        raise FormatMismatchError("Span count mismatch against peer slot segments")
    blocks: list[tuple[int, int, int]] = []
    for (src, length), dst, cap in zip(source_spans, ptrs, caps, strict=True):
        if length < 0 or length > cap:
            raise CapacityExceededError(f"Span {length} exceeds peer capacity {cap}")
        if length > 0:
            if src <= 0:
                raise ValueError("Non-zero span requires valid src_addr")
            blocks.append((src, dst, length))
    return blocks


def validate_pd_frame_header(
    meta: dict[str, Any],
    *,
    expected_epoch: str,
    expected_profiles: Sequence[str],
    slot_pool: BoundedSlotPool,
    slot_capacities: Sequence[int],
) -> tuple[int, tuple[int, ...]]:
    """Validate incoming P/D control metadata before restoring into a slot."""
    if (
        meta.get("version") != PD_PROTOCOL_VERSION
        or meta.get("epoch") != expected_epoch
    ):
        raise FormatMismatchError("Unsupported P/D version or stale session epoch")
    if meta.get("profile") not in expected_profiles:
        raise FormatMismatchError(f"Incompatible P/D profile: {meta.get('profile')!r}")
    slot_id = int(meta["slot_id"])
    if (
        not 0 <= slot_id < slot_pool.slot_count
        or slot_id in slot_pool.quarantined_slots()
    ):
        raise FormatMismatchError(f"Receive slot {slot_id} invalid or quarantined")
    lengths = tuple(int(x) for x in meta.get("lengths", ()))
    if len(lengths) != len(slot_capacities):
        raise FormatMismatchError("P/D frame segment count mismatch")
    for length, cap in zip(lengths, slot_capacities, strict=True):
        if not 0 <= length <= cap:
            raise CapacityExceededError(f"Segment {length} exceeds slot capacity {cap}")
    return slot_id, lengths
