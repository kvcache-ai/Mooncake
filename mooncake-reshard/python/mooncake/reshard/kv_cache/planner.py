"""Pure KV topology planning followed by late physical preparation."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field, replace

from ..contracts import ParticipantId, PlacementId
from .binding import validate_runtime_binding
from .part import KVCachePlacementPart
from .placement import KVCachePlacementManifest
from .runtime import KVCacheRuntimeBindingManifest
from .snapshot import KVCacheSnapshotDescriptor, SnapshotId
from .types import (
    KVCacheComponent,
    require_integer,
    require_manifest_items,
    require_nonempty_string,
)


@dataclass(frozen=True)
class KVCacheTransferEdge:
    source_participant_id: ParticipantId
    target_participant_id: ParticipantId
    global_layer_id: int
    component: KVCacheComponent
    global_head_start: int
    head_count: int
    source_head_offset: int
    target_head_offset: int
    head_dim: int
    itemsize: int

    def __post_init__(self) -> None:
        for name in ("source_participant_id", "target_participant_id"):
            require_nonempty_string(getattr(self, name), name)
        for name in (
            "global_layer_id",
            "global_head_start",
            "source_head_offset",
            "target_head_offset",
        ):
            require_integer(getattr(self, name), name)
        for name in ("head_count", "head_dim", "itemsize"):
            require_integer(getattr(self, name), name, minimum=1)
        if not isinstance(self.component, KVCacheComponent):
            raise ValueError("component must be a KVCacheComponent")  # noqa: TRY004
        require_integer(self.inner_bytes, "inner_bytes", minimum=1)

    @property
    def inner_bytes(self) -> int:
        return self.head_count * self.head_dim * self.itemsize


@dataclass(frozen=True)
class KVCacheLogicalTransferPlan:
    source_placement: KVCachePlacementManifest = field(repr=False)
    target_placement: KVCachePlacementManifest = field(repr=False)
    target_participant_id: ParticipantId
    edges: tuple[KVCacheTransferEdge, ...]
    expected_writer_ids: tuple[ParticipantId, ...] = ()
    snapshot: KVCacheSnapshotDescriptor | None = field(default=None, repr=False)
    _plan_id_cache: str | None = field(init=False, repr=False, compare=False)
    _digest_cache: str | None = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        if not isinstance(self.source_placement, KVCachePlacementManifest):
            raise ValueError("source_placement is invalid")  # noqa: TRY004
        if not isinstance(self.target_placement, KVCachePlacementManifest):
            raise ValueError("target_placement is invalid")  # noqa: TRY004
        self.target_placement.part(self.target_participant_id)
        if self.snapshot is not None and not isinstance(
            self.snapshot, KVCacheSnapshotDescriptor
        ):
            raise ValueError("snapshot is invalid")
        _validate_placement_compatibility(
            self.source_placement, self.target_placement, self.snapshot
        )
        object.__setattr__(
            self,
            "edges",
            require_manifest_items(
                self.edges, "logical plan edges", KVCacheTransferEdge
            ),
        )
        if not self.edges:
            raise ValueError("logical transfer plan must contain transfer edges")
        if any(
            edge.target_participant_id != self.target_participant_id
            for edge in self.edges
        ):
            raise ValueError("logical plan contains a different target participant")
        edge_writer_ids = tuple(
            sorted({edge.source_participant_id for edge in self.edges})
        )
        expected = tuple(sorted(self.expected_writer_ids or edge_writer_ids))
        if not set(edge_writer_ids).issubset(expected):
            raise ValueError("expected_writer_ids omit an edge writer")
        object.__setattr__(self, "expected_writer_ids", expected)

        source_dp_ranks = {
            self.source_placement.part(edge.source_participant_id).rank.dp
            for edge in self.edges
        }
        if len(source_dp_ranks) != 1:
            raise ValueError(
                "logical transfer plan must select exactly one source DP replica"
            )
        _validate_logical_plan_semantics(self)
        object.__setattr__(self, "_plan_id_cache", None)
        object.__setattr__(self, "_digest_cache", None)

    @property
    def plan_id(self) -> str:
        plan_id = self._plan_id_cache
        if plan_id is None:
            plan_id = f"sha256:{_canonical_json_digest(_logical_plan_content(self))}"
            object.__setattr__(self, "_plan_id_cache", plan_id)
        return plan_id

    @property
    def digest(self) -> str:
        digest = self._digest_cache
        if digest is None:
            content = _logical_plan_content(self)
            content["plan_id"] = self.plan_id
            content["snapshot_id"] = (
                self.snapshot.snapshot_id if self.snapshot is not None else None
            )
            content["snapshot_digest"] = (
                self.snapshot.digest if self.snapshot is not None else None
            )
            digest = _canonical_json_digest(content)
            object.__setattr__(self, "_digest_cache", digest)
        return digest

    @property
    def source_dp_rank(self) -> int:
        source_dp_ranks = {
            self.source_placement.part(edge.source_participant_id).rank.dp
            for edge in self.edges
        }
        if len(source_dp_ranks) != 1:
            raise ValueError("logical transfer plan source DP replica is ambiguous")
        return next(iter(source_dp_ranks))

    @property
    def target_part(self) -> KVCachePlacementPart:
        return self.target_placement.part(self.target_participant_id)

    @property
    def source_participant_ids(self) -> tuple[ParticipantId, ...]:
        return tuple(sorted({edge.source_participant_id for edge in self.edges}))

    def for_source(self, participant_id: ParticipantId) -> KVCacheLogicalTransferPlan:
        edges = tuple(
            edge for edge in self.edges if edge.source_participant_id == participant_id
        )
        if not edges:
            raise ValueError(
                f"source participant has no transfer edges: {participant_id}"
            )
        return KVCacheLogicalTransferPlan(
            source_placement=self.source_placement,
            target_placement=self.target_placement,
            target_participant_id=self.target_participant_id,
            edges=edges,
            expected_writer_ids=self.expected_writer_ids,
            snapshot=self.snapshot,
        )


@dataclass(frozen=True)
class KVCachePreparedTransferEdge:
    endpoint: str
    global_layer_id: int
    component: KVCacheComponent
    source_base_address: int
    source_capacity: int
    target_base_address: int
    target_capacity: int
    source_row_stride: int
    target_row_stride: int
    source_head_offset_bytes: int
    target_head_offset_bytes: int
    nbytes: int

    @property
    def is_full_row(self) -> bool:
        return (
            self.source_head_offset_bytes == 0
            and self.target_head_offset_bytes == 0
            and self.nbytes == self.source_row_stride
            and self.nbytes == self.target_row_stride
        )


@dataclass(frozen=True)
class KVCachePreparedTransferPlan:
    source_placement_id: PlacementId
    source_placement_digest: str
    target_placement_id: PlacementId
    target_placement_digest: str
    snapshot_id: SnapshotId | None
    snapshot_digest: str | None
    page_size: int
    edges: tuple[KVCachePreparedTransferEdge, ...]


def _validate_placement_compatibility(
    source: KVCachePlacementManifest,
    target: KVCachePlacementManifest,
    snapshot: KVCacheSnapshotDescriptor | None,
) -> None:
    # Physical ranges address tokens, so page_size is a grouping label and may differ.
    source_desc = replace(source.descriptor, page_size=1)
    target_desc = replace(target.descriptor, page_size=1)
    if source_desc != target_desc:
        raise ValueError("source and target KV-cache descriptors differ")
    if snapshot is not None:
        if source.resource_id != snapshot.resource_id:
            raise ValueError("source placement resource_id differs from snapshot")
        if target.resource_id != snapshot.resource_id:
            raise ValueError("target placement resource_id differs from snapshot")


def _build_transfer_edges(
    source_placement: KVCachePlacementManifest,
    target: KVCachePlacementPart,
    source_dp_rank: int,
) -> tuple[KVCacheTransferEdge, ...]:
    if len(source_placement.parts) ** 2 * len(target.layer_ids) > 10_000_000:
        raise ValueError("KV-cache logical planning work limit exceeded")
    descriptor = source_placement.descriptor
    edges: list[KVCacheTransferEdge] = []
    for layer_id in target.layer_ids:
        head = target.head_start
        target_end = target.head_start + target.head_count
        while head < target_end:
            candidates = sorted(
                (
                    part
                    for part in source_placement.parts
                    if part.rank.dp == source_dp_rank
                    and layer_id in part.layer_ids
                    and part.head_start <= head < part.head_start + part.head_count
                ),
                key=lambda part: (part.replica_ordinal, part.participant_id),
            )
            if not candidates:
                raise ValueError(
                    f"source placement misses target layer {layer_id} head {head}"
                )
            selected = candidates[target.replica_ordinal % len(candidates)]
            # Ownership is constant between explicit interval boundaries. Never
            # iterate across a potentially untrusted total_kv_heads value.
            run_end = min(
                [target_end]
                + [
                    boundary
                    for part in source_placement.parts
                    if part.rank.dp == source_dp_rank and layer_id in part.layer_ids
                    for boundary in (part.head_start, part.head_start + part.head_count)
                    if boundary > head
                ]
            )
            if len(edges) + len(descriptor.components) > 100_000:
                raise ValueError("KV-cache logical plan edge limit exceeded")
            for component in descriptor.components:
                head_dim = descriptor.head_dim(component)
                edges.append(
                    KVCacheTransferEdge(
                        source_participant_id=selected.participant_id,
                        target_participant_id=target.participant_id,
                        global_layer_id=layer_id,
                        component=component,
                        global_head_start=head,
                        head_count=run_end - head,
                        source_head_offset=head - selected.head_start,
                        target_head_offset=head - target.head_start,
                        head_dim=head_dim,
                        itemsize=descriptor.itemsize,
                    )
                )
            head = run_end
    return tuple(edges)


def _validate_logical_plan_semantics(plan: KVCacheLogicalTransferPlan) -> None:
    canonical_edges = _build_transfer_edges(
        plan.source_placement,
        plan.target_part,
        plan.source_dp_rank,
    )
    canonical_writers = tuple(
        sorted({edge.source_participant_id for edge in canonical_edges})
    )
    if plan.expected_writer_ids != canonical_writers:
        raise ValueError("logical plan expected writers differ from canonical plan")
    if plan.edges == canonical_edges:
        return
    source_ids = plan.source_participant_ids
    if len(source_ids) != 1:
        raise ValueError("logical plan edges differ from canonical plan")
    writer_edges = tuple(
        edge for edge in canonical_edges if edge.source_participant_id == source_ids[0]
    )
    if plan.edges != writer_edges:
        raise ValueError("writer logical plan edges differ from canonical plan")


def _logical_plan_content(plan: KVCacheLogicalTransferPlan) -> dict[str, object]:
    return {
        "schema": "kv-cache-logical-plan",
        "source_placement_id": plan.source_placement.placement_id,
        "source_placement_digest": plan.source_placement.digest,
        "target_placement_id": plan.target_placement.placement_id,
        "target_placement_digest": plan.target_placement.digest,
        "target_participant_id": plan.target_participant_id,
        "source_dp_rank": plan.source_dp_rank,
        "edges": [
            {
                "source_participant_id": edge.source_participant_id,
                "target_participant_id": edge.target_participant_id,
                "global_layer_id": edge.global_layer_id,
                "component": edge.component.value,
                "global_head_start": edge.global_head_start,
                "head_count": edge.head_count,
                "source_head_offset": edge.source_head_offset,
                "target_head_offset": edge.target_head_offset,
                "head_dim": edge.head_dim,
                "itemsize": edge.itemsize,
            }
            for edge in plan.edges
        ],
        "expected_writer_ids": list(plan.expected_writer_ids),
    }


def _canonical_json_digest(value: object) -> str:
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def _resolve_source_dp_rank(
    source_placement: KVCachePlacementManifest,
    target: KVCachePlacementPart,
    requested_source_dp_rank: int | None,
) -> int:
    available = source_placement.dp_ranks
    if not available:
        raise ValueError("source placement contains no DP replica")
    if requested_source_dp_rank is not None:
        require_integer(requested_source_dp_rank, "source_dp_rank")
        if requested_source_dp_rank not in available:
            raise ValueError(
                f"source DP rank {requested_source_dp_rank} is absent from placement"
            )
        return requested_source_dp_rank
    # Deterministic balanced default for arbitrary source/target DP sizes.
    return available[target.rank.dp % len(available)]


def plan_kv_cache_transfer_to_local_target(
    source_placement: KVCachePlacementManifest,
    target_placement: KVCachePlacementManifest,
    target_participant_id: ParticipantId,
    *,
    source_dp_rank: int | None = None,
    snapshot: KVCacheSnapshotDescriptor | None = None,
) -> KVCacheLogicalTransferPlan:
    """Plan one target participant with optional framework semantic identity.

    Source and target ``page_size`` may differ: exported ranges address tokens,
    so the plan re-packs page boundaries on the target.
    """

    if not isinstance(source_placement, KVCachePlacementManifest):
        raise TypeError("source_placement must be a KVCachePlacementManifest")
    if not isinstance(target_placement, KVCachePlacementManifest):
        raise TypeError("target_placement must be a KVCachePlacementManifest")
    if snapshot is not None and not isinstance(snapshot, KVCacheSnapshotDescriptor):
        raise TypeError("snapshot must be a KVCacheSnapshotDescriptor")
    target = target_placement.part(target_participant_id)
    _validate_placement_compatibility(source_placement, target_placement, snapshot)
    selected_source_dp_rank = _resolve_source_dp_rank(
        source_placement, target, source_dp_rank
    )
    return KVCacheLogicalTransferPlan(
        source_placement=source_placement,
        target_placement=target_placement,
        target_participant_id=target.participant_id,
        edges=_build_transfer_edges(
            source_placement,
            target,
            selected_source_dp_rank,
        ),
        snapshot=snapshot,
    )


def prepare_kv_cache_transfer(
    logical_plan: KVCacheLogicalTransferPlan,
    source_binding: KVCacheRuntimeBindingManifest,
    target_binding: KVCacheRuntimeBindingManifest,
) -> KVCachePreparedTransferPlan:
    """Validate global placement attestations and compile static edge metadata.

    Requires equal ``page_size`` because ``KVCachePreparedTransferPlan`` carries one
    ``page_size`` field; page-size repacking uses ``KVCacheRuntimeTransferPlan``.
    """

    if not isinstance(logical_plan, KVCacheLogicalTransferPlan):
        raise TypeError("logical_plan must be a KVCacheLogicalTransferPlan")
    if (
        logical_plan.source_placement.descriptor.page_size
        != logical_plan.target_placement.descriptor.page_size
    ):
        raise ValueError(
            "page-size repacking is unsupported for prepared KV-cache transfers"
        )
    source_ids = logical_plan.source_participant_ids
    if source_ids != (source_binding.participant_id,):
        raise ValueError("prepare requires a plan restricted to one source participant")
    if target_binding.participant_id != logical_plan.target_participant_id:
        raise ValueError("target binding participant differs from logical plan")
    validate_runtime_binding(
        logical_plan.source_placement,
        source_binding,
        snapshot=logical_plan.snapshot,
    )
    validate_runtime_binding(
        logical_plan.target_placement,
        target_binding,
        snapshot=logical_plan.snapshot,
    )

    source_snapshot = (source_binding.snapshot_id, source_binding.snapshot_digest)
    target_snapshot = (target_binding.snapshot_id, target_binding.snapshot_digest)
    if source_snapshot != target_snapshot:
        raise ValueError("source and target runtime binding snapshot identities differ")

    source_buffers = {
        (item.global_layer_id, item.component): item.fragment
        for item in source_binding.buffers
    }
    target_buffers = {
        (item.global_layer_id, item.component): item.fragment
        for item in target_binding.buffers
    }
    endpoint = target_binding.buffers[0].fragment.endpoint
    prepared_edges: list[KVCachePreparedTransferEdge] = []
    for edge in logical_plan.edges:
        key = (edge.global_layer_id, edge.component)
        source_buffer = source_buffers[key]
        target_buffer = target_buffers[key]
        if target_buffer.endpoint != endpoint:
            raise ValueError("one KV binding must use a single transfer endpoint")
        prepared_edges.append(
            KVCachePreparedTransferEdge(
                endpoint=target_buffer.endpoint,
                global_layer_id=edge.global_layer_id,
                component=edge.component,
                source_base_address=source_buffer.storage_address,
                source_capacity=source_buffer.storage_nbytes,
                target_base_address=target_buffer.storage_address,
                target_capacity=target_buffer.storage_nbytes,
                source_row_stride=source_buffer.strides_bytes[0],
                target_row_stride=target_buffer.strides_bytes[0],
                source_head_offset_bytes=(
                    source_buffer.storage_offset_bytes
                    + edge.source_head_offset * source_buffer.strides_bytes[1]
                ),
                target_head_offset_bytes=(
                    target_buffer.storage_offset_bytes
                    + edge.target_head_offset * target_buffer.strides_bytes[1]
                ),
                nbytes=edge.inner_bytes,
            )
        )
    return KVCachePreparedTransferPlan(
        source_placement_id=logical_plan.source_placement.placement_id,
        source_placement_digest=logical_plan.source_placement.digest,
        target_placement_id=logical_plan.target_placement.placement_id,
        target_placement_digest=logical_plan.target_placement.digest,
        snapshot_id=source_binding.snapshot_id,
        snapshot_digest=source_binding.snapshot_digest,
        page_size=logical_plan.source_placement.descriptor.page_size,
        edges=tuple(prepared_edges),
    )


__all__ = [
    "KVCacheLogicalTransferPlan",
    "KVCachePreparedTransferEdge",
    "KVCachePreparedTransferPlan",
    "KVCacheTransferEdge",
    "plan_kv_cache_transfer_to_local_target",
    "prepare_kv_cache_transfer",
]
