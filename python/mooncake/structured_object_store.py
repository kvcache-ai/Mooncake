from __future__ import annotations

import copy
import ctypes
import io
import json
import math
import sys
import threading
import uuid
from bisect import bisect_right
from collections.abc import MutableMapping
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import (
    Any,
    Callable,
    Iterable,
    Iterator,
    Literal,
    Mapping,
    Optional,
    Protocol,
    Sequence,
)

import numpy as np

from mooncake._partial_read import MatrixReadPlan, plan_matrix_read
from mooncake._structured_backend import (
    StructuredStoreBackend,
    cpp_tensor_codec_module as _cpp_tensor_codec_module,
    deserialize_tensor_payload as _deserialize_tensor_payload,
    slice_tensor_metadata as _slice_tensor_metadata,
    structured_store_backend,
    tensor_codec_helper as _tensor_codec_helper,
    tensor_metadata_size as _tensor_metadata_size,
)
from mooncake._tensor_destination import (
    TensorDestination,
    _validate_direct_alignment,
    tensor_destination as tensor_destination,
    validate_schema_destination,
    validate_tensor_destinations,
)
from mooncake._structured_ranges import (
    PreparedRangeLayoutChanged as PreparedRangeLayoutChanged,
    PreparedStructuredMemberRanges,
    StructuredMemberRange,
    bind_prepared as _bind_prepared_ranges,
    execute_ranges as _execute_member_ranges,
    prepare_ranges as _prepare_member_ranges,
    _nonoverlap as _reject_overlapping_destinations,
)
import msgpack as _msgpack

# -- C fast-path: concat_arrays_into(list[ndarray], dest_ptr) ----------------
try:
    from mooncake._fast_copy import concat_arrays_into as _concat_arrays_into
except Exception:  # pragma: no cover
    _concat_arrays_into = None

DEFAULT_BUNDLE_CHUNK_BYTES = 64 * 1024**2
AUTO_PARALLEL_MIN_BYTES = DEFAULT_BUNDLE_CHUNK_BYTES
AUTO_PARALLEL_MIN_CHUNKS = 8
MAX_MATRIX_RANGES = 4096
MISSING_OBJECT_ERROR = (
    -704
)  # Mooncake remove returns -704 for an already-missing object.
STRUCTURED_FIELD_SPECS_KEY = "__mooncake_structured_fields__"
_TYPED_RAGGED_DEFAULT_DTYPE = "int64"
_RAGGED_TENSOR_DEFAULT_DTYPE = "torch.float32"
_ENCODING_FALLBACK_ERRORS = (
    TypeError,
    ValueError,
    OverflowError,
    RuntimeError,
    RecursionError,
)


class BundleStore(Protocol):
    def put(self, key: str, value: Any, config: Any = None) -> int: ...

    def get(self, key: str) -> bytes: ...

    def remove(self, key: str, force: bool = False) -> int: ...

    def is_exist(self, key: str) -> int: ...


@dataclass(frozen=True)
class BundleTransferPolicy:
    """Controls generic bundle transfer parallelism."""

    max_inflight_put: int = 1
    put_mode: Literal["auto", "batch", "parallel"] = "auto"
    copy_mode: Literal["auto", "zero_copy", "copy"] = "auto"


@dataclass(frozen=True)
class FieldSchema:
    """Codec and optional materialization requirements for structured fields.

    ``metadata["section"]`` may pin a field to ``batch``,
    ``non_tensor_batch``, or ``meta_info``.
    ``direct_alignment`` opts a dense tensor member into strict direct reads;
    omitting it preserves ordinary materialization. With ``copy_mode="auto"``,
    a contiguous CUDA source uses strict registered-source RDMA PUT. The caller
    must register its complete source range and keep it unmodified and alive
    through PUT. Unsupported native backends fail rather than staging it.
    Non-contiguous device sources and ``copy`` may use a host snapshot.
    """

    codec: str
    nullable: bool = True
    metadata: dict[str, Any] = field(default_factory=dict)
    direct_alignment: int | None = None

    def __post_init__(self) -> None:
        if self.direct_alignment is None:
            return
        _validate_direct_alignment(self.direct_alignment)
        if self.codec != "torch_tensor":
            raise ValueError("direct_alignment requires the torch_tensor codec")


@dataclass
class RemoteBundleRef:
    """Reference to a generic named-buffer bundle stored in Mooncake."""

    manifest_key: str
    manifest: dict[str, Any]


@dataclass(frozen=True, init=False)
class StructuredObjectPayload:
    """Structured object encoded as metadata plus named buffers."""

    metadata: Mapping[str, Any]
    buffers: Mapping[str, Any]
    field_schemas: Mapping[str, FieldSchema]

    def __init__(
        self,
        metadata: Optional[Mapping[str, Any]] = None,
        buffers: Optional[Mapping[str, Any]] = None,
        field_schemas: Optional[Mapping[str, FieldSchema]] = None,
    ) -> None:
        if buffers is None:
            raise TypeError("StructuredObjectPayload requires buffers")
        object.__setattr__(self, "metadata", {} if metadata is None else metadata)
        object.__setattr__(self, "buffers", buffers)
        object.__setattr__(self, "field_schemas", dict(field_schemas or {}))


@dataclass
class StructuredObjectResult:
    """Materialized structured object data fetched from Mooncake."""

    metadata: dict[str, Any]
    objects: dict[str, Any]


@dataclass(frozen=True)
class StructuredFieldLocation:
    """Location of a DataProto field inside stage-level structured objects."""

    stage: str
    member: str
    section: Literal["batch", "non_tensor_batch"]


@dataclass
class MooncakeDataProtoRef:
    """Lightweight DataProto handle backed by structured object refs."""

    batch_size: int
    stage_refs: dict[str, RemoteBundleRef]
    field_index: dict[str, StructuredFieldLocation]
    meta_info: dict[str, Any]
    namespace: str = "default"
    partition: str = "default"
    global_indexes: list[int] | None = None
    encoded_non_tensor: dict[str, Any] = field(default_factory=dict)
    _storage_group_id: str | None = field(default=None, repr=False)


@dataclass(frozen=True)
class _TensorPayload:
    tensor: Any
    direct_alignment: int | None = None


@dataclass(frozen=True)
class _TensorObjectBufferPayload:
    ptr: int
    size: int
    owner: Any
    batch_size: int | None = None

    def __len__(self) -> int:
        if self.batch_size is None:
            raise TypeError(
                "tensor object buffer requires batch_size for DataProto use"
            )
        return self.batch_size


@dataclass(frozen=True)
class _MultiBufferPayload:
    buffers: tuple[memoryview, ...]
    owners: tuple[Any, ...] = ()
    dtype: str | None = None
    shape: tuple[int, ...] | None = None

    @property
    def nbytes(self) -> int:
        return _buffer_group_nbytes(self.buffers)


@dataclass(frozen=True)
class _DirectCopyPayload:
    """Deferred-copy ndarray list copied directly into pool memory at PUT time."""

    arrays: list[np.ndarray]
    total_bytes: int
    dtype: str | None = None
    shape: tuple[int, ...] | None = None

    @property
    def nbytes(self) -> int:
        return self.total_bytes

    @staticmethod
    def from_flat_arrays(
        flat_arrays: list[np.ndarray],
        dtype: np.dtype,
        total_elems: int,
    ) -> "_DirectCopyPayload":
        return _DirectCopyPayload(
            arrays=flat_arrays,
            total_bytes=sum(a.nbytes for a in flat_arrays),
            dtype=np.dtype(dtype).str,
            shape=(total_elems,),
        )


@dataclass
class _RawDestinationBuffer:
    ptr: int
    size: int
    owner: Any
    pre_registered: bool = False


class _PoolLeaseOwner:
    def __init__(self, lease: Any) -> None:
        self.lease = lease
        self.released = False

    def release(self) -> None:
        if not self.released:
            self.lease.release()
            self.released = True

    def __del__(self) -> None:
        self.release()


class _PoolBackedNdarray(np.ndarray):
    def __new__(
        cls, owner: _PoolLeaseOwner, dtype: np.dtype[Any], shape: tuple[int, ...]
    ) -> "_PoolBackedNdarray":
        nbytes = (
            int(np.prod(shape, dtype=np.int64)) * dtype.itemsize
            if shape
            else dtype.itemsize
        )
        array = (
            np.ctypeslib.as_array(
                (ctypes.c_uint8 * nbytes).from_address(owner.lease.ptr)
            )
            .view(dtype)
            .reshape(shape)
            .view(cls)
        )
        array._mooncake_pool_owner = owner
        return array

    def __array_finalize__(self, obj: Any) -> None:
        # WARNING: slicing/viewing propagates the same _PoolLeaseOwner to the
        # derived array. If the original array is GC'd first its __del__
        # releases the pool lease, leaving the slice pointing at freed memory.
        # Callers must ensure the original array outlives any derived views.
        if obj is not None:
            self._mooncake_pool_owner = getattr(obj, "_mooncake_pool_owner", None)


@dataclass(frozen=True)
class StructuredMemberSlice:
    """Slice description for one structured member."""

    axis: int
    start: int
    end: int
    step: int = 1


@dataclass(frozen=True)
class StructuredObjectReadSpec:
    """Lazy read plan for structured object materialization."""

    ref: RemoteBundleRef | Mapping[str, Any]
    member_names: tuple[str, ...] | None = None
    member_slices: tuple[tuple[str, StructuredMemberSlice], ...] = ()

    def select_members(
        self, names: Optional[Sequence[str]]
    ) -> "StructuredObjectReadSpec":
        """Return a new spec that materializes only the selected members."""
        return StructuredObjectReadSpec(
            ref=self.ref,
            member_names=None if names is None else tuple(names),
            member_slices=self.member_slices,
        )

    def slice_member(
        self,
        name: str,
        axis: int,
        start: int,
        end: int,
        step: int = 1,
    ) -> "StructuredObjectReadSpec":
        """Return a new spec with a slice applied to one member."""
        slice_spec = StructuredMemberSlice(axis=axis, start=start, end=end, step=step)
        member_slices = dict(self.member_slices)
        member_slices[name] = slice_spec
        return StructuredObjectReadSpec(
            ref=self.ref,
            member_names=self.member_names,
            member_slices=tuple(member_slices.items()),
        )

    def member_slice(self, name: str) -> StructuredMemberSlice | None:
        """Return the configured slice for a member, if any."""
        return dict(self.member_slices).get(name)


@dataclass(frozen=True)
class _NdarrayReadPlan:
    dtype: np.dtype[Any]
    full_shape: tuple[int, ...]
    output_shape: tuple[int, ...]
    byte_offset: int
    byte_length: int
    step: int
    cover_row_count: int


@dataclass(frozen=True)
class _DataProtoRowSelection:
    count: int
    member_slice: StructuredMemberSlice | None = None
    indices: tuple[int, ...] | None = None


@dataclass
class _MatrixRead:
    name: str
    payload_spec: Mapping[str, Any]
    field_spec: Mapping[str, Any]
    dtype: np.dtype[Any] | None
    rows: range | tuple[int, ...]
    columns: slice
    plan: MatrixReadPlan
    ranges: tuple[tuple[int, int, int], ...]
    metadata_bytes: int
    destination: Any
    deserialize_tensor: Callable[[bytes], Any]

    def decode(self, staging: bytes) -> Any:
        if self.dtype is not None:
            value = np.frombuffer(
                staging,
                dtype=self.dtype,
                count=self.plan.nbytes // self.dtype.itemsize,
            ).reshape(self.plan.shape)
            return value if self.destination is not None else value.copy()
        payload = (
            _slice_tensor_metadata(
                staging[: self.metadata_bytes], self.plan.shape, self.plan.nbytes
            )
            + staging[self.metadata_bytes :]
        )
        return (
            payload
            if self.destination is not None
            else self.deserialize_tensor(payload)
        )

    def finish(self, value: Any) -> Any:
        if self.destination is None:
            return value
        if self.dtype is not None:
            np.copyto(self.destination, value)
            return self.destination
        ctypes.memmove(self.destination.ptr, value, len(value))
        _ = self.destination.owner
        return self.destination


DATAPROTO_REF_HANDLE_TYPE = "mooncake_dataproto_ref"
DATAPROTO_REF_HANDLE_VERSION = 1
# Optional v1 extension; older readers ignore unknown top-level fields.
STORAGE_GROUP_ID = "storage_group_id"
DataProtoRefLike = MooncakeDataProtoRef | Mapping[str, Any]


def is_dataproto_ref_handle(value: Any) -> bool:
    return isinstance(value, Mapping) and value.get("type") == DATAPROTO_REF_HANDLE_TYPE


def export_dataproto_ref(ref: MooncakeDataProtoRef) -> dict[str, Any]:
    """Export a DataProto ref as a JSON-safe transport handle."""
    if not isinstance(ref, MooncakeDataProtoRef):
        raise TypeError(f"expected MooncakeDataProtoRef, got {type(ref).__name__}")
    handle = {
        "type": DATAPROTO_REF_HANDLE_TYPE,
        "version": DATAPROTO_REF_HANDLE_VERSION,
        "kind": "bundle_stages",
        "batch_size": int(ref.batch_size),
        "namespace": ref.namespace,
        "partition": ref.partition,
        "global_indexes": _json_safe_value(ref.global_indexes),
        "stage_refs": {
            stage: {"manifest_key": stage_ref.manifest_key}
            for stage, stage_ref in ref.stage_refs.items()
        },
        "field_index": {
            name: {
                "stage": location.stage,
                "member": location.member,
                "section": location.section,
            }
            for name, location in ref.field_index.items()
        },
        "meta_info": _json_safe_value(ref.meta_info),
        "encoded_non_tensor": _json_safe_value(ref.encoded_non_tensor),
    }
    if ref._storage_group_id is not None:
        handle[STORAGE_GROUP_ID] = ref._storage_group_id
    json.dumps(handle, ensure_ascii=False)
    return handle


def import_dataproto_ref(handle: Mapping[str, Any]) -> MooncakeDataProtoRef:
    """Import a JSON-safe DataProto transport handle into a lazy ref."""
    if not is_dataproto_ref_handle(handle):
        raise ValueError("not a Mooncake DataProto ref handle")
    version = int(handle.get("version", -1))
    if version not in (DATAPROTO_REF_HANDLE_VERSION, 2):
        raise ValueError(
            f"unsupported DataProto ref handle version: {handle.get('version')!r}"
        )
    if handle.get("kind") != "bundle_stages":
        raise ValueError(
            f"unsupported DataProto ref handle kind: {handle.get('kind')!r}"
        )
    stage_refs: dict[str, RemoteBundleRef] = {}
    for stage, stage_ref in _require_mapping(
        handle.get("stage_refs"), "stage_refs"
    ).items():
        manifest_key = _require_mapping(stage_ref, f"stage_refs[{stage!r}]").get(
            "manifest_key"
        )
        if (
            not isinstance(stage, str)
            or not stage
            or not isinstance(manifest_key, str)
            or not manifest_key
        ):
            raise ValueError(
                "DataProto ref handle stage refs must contain non-empty string names and manifest_key values"
            )
        stage_refs[stage] = RemoteBundleRef(manifest_key=manifest_key, manifest={})
    field_index: dict[str, StructuredFieldLocation] = {}
    for name, raw_location in _require_mapping(
        handle.get("field_index"), "field_index"
    ).items():
        location = _require_mapping(raw_location, f"field_index[{name!r}]")
        section = location.get("section")
        if section not in {"batch", "non_tensor_batch"}:
            raise ValueError(f"invalid DataProto field section: {section!r}")
        stage = location.get("stage")
        member = location.get("member")
        if (
            not isinstance(name, str)
            or not name
            or not isinstance(stage, str)
            or not stage
            or not isinstance(member, str)
            or not member
        ):
            raise ValueError(
                "DataProto ref handle field locations must be non-empty strings"
            )
        if stage not in stage_refs:
            raise ValueError(
                f"DataProto ref handle field {name!r} references unknown stage {stage!r}"
            )
        field_index[name] = StructuredFieldLocation(
            stage=stage, member=member, section=section
        )
    storage_group_id = handle.get(STORAGE_GROUP_ID)
    if (version == 2 and storage_group_id is None) or (
        storage_group_id is not None
        and (not isinstance(storage_group_id, str) or not storage_group_id)
    ):
        raise ValueError("DataProto ref handle has invalid storage_group_id")
    return MooncakeDataProtoRef(
        batch_size=int(handle["batch_size"]),
        stage_refs=stage_refs,
        field_index=field_index,
        meta_info=dict(_require_mapping(handle.get("meta_info", {}), "meta_info")),
        namespace=str(handle.get("namespace", "default")),
        partition=str(handle.get("partition", "default")),
        global_indexes=_import_global_indexes(handle.get("global_indexes")),
        encoded_non_tensor=dict(
            _require_mapping(handle.get("encoded_non_tensor", {}), "encoded_non_tensor")
        ),
        _storage_group_id=storage_group_id,
    )


export_ref = export_dataproto_ref
import_ref = import_dataproto_ref


def _resolve_dataproto_ref(ref: DataProtoRefLike) -> MooncakeDataProtoRef:
    if isinstance(ref, MooncakeDataProtoRef):
        return ref
    if is_dataproto_ref_handle(ref):
        return import_dataproto_ref(ref)
    raise TypeError(
        f"expected MooncakeDataProtoRef or DataProto handle, got {type(ref).__name__}"
    )


def _require_mapping(value: Any, name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError(f"DataProto ref handle {name} must be a mapping")
    return value


def _import_global_indexes(value: Any) -> list[int] | None:
    if value is None:
        return None
    if not isinstance(value, list):
        raise ValueError("DataProto ref handle global_indexes must be a list or null")
    indexes: list[int] = []
    for index in value:
        if isinstance(index, bool) or not isinstance(index, int):
            raise ValueError(
                "DataProto ref handle global_indexes must contain integers"
            )
        indexes.append(index)
    return indexes


def _json_safe_value(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, np.ndarray):
        return _json_safe_value(value.tolist())
    if isinstance(value, Mapping):
        return {str(key): _json_safe_value(val) for key, val in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe_value(item) for item in value]
    raise TypeError(
        f"DataProto ref handles support only JSON-safe values, got {type(value).__name__}"
    )


class MooncakeBundleTransfer:
    """Transfer structured objects through Mooncake, with a low-level bundle fallback."""

    def __init__(
        self,
        store: BundleStore,
        key_prefix: str = "bundle",
        default_chunk_bytes: int = DEFAULT_BUNDLE_CHUNK_BYTES,
        buffer_pool: Any = None,
    ) -> None:
        """Initialize a bundle transfer helper with a configurable default chunk size."""
        self.store = store
        self.key_prefix = _normalize_key_prefix(key_prefix)
        self.default_chunk_bytes = _validate_chunk_bytes(default_chunk_bytes)
        self._transport = _MooncakePayloadTransport(store, buffer_pool=buffer_pool)
        self._bundle_store = _BundleManifestStore(
            store=store,
            transport=self._transport,
            key_prefix=self.key_prefix,
            default_chunk_bytes=self.default_chunk_bytes,
        )
        self._structured_store = _StructuredObjectLayer(self._bundle_store)

    @property
    def buffer_pool(self) -> Any:
        """The existing transport pool, or None when the store has no pool support."""
        return self._transport._ensure_buffer_pool()

    def _new_storage_group_id(self, config: Any) -> str | None:
        raw_group_ids = getattr(config, "group_ids", None)
        if raw_group_ids is None:
            group_id = None
        elif isinstance(raw_group_ids, str):
            group_id = raw_group_ids
        else:
            try:
                group_ids = list(raw_group_ids)
            except TypeError as error:
                raise ValueError(
                    "structured object store config.group_ids must contain strings"
                ) from error
            if len(group_ids) > 1:
                raise ValueError(
                    "structured object store config.group_ids must contain exactly one "
                    "logical group id; it is expanded across internal Mooncake keys"
                )
            group_id = group_ids[0] if group_ids else None
        if group_id is None:
            if not self._transport._backend.supports_storage_groups:
                return None
            return f"structured-{uuid.uuid4().hex}"
        if not isinstance(group_id, str):
            raise ValueError(
                "structured object store config.group_ids must contain strings"
            )
        if group_id == "":
            return None
        if not self._transport._backend.supports_storage_groups:
            raise NotImplementedError(
                "this store backend does not support storage groups"
            )
        return group_id

    def put_bundle(
        self,
        meta: bytes | bytearray | memoryview,
        buffers: Mapping[str, Any],
        partition: str = "default",
        chunk_bytes: Optional[int] = None,
        policy: Optional[BundleTransferPolicy] = None,
        max_inflight_put: Optional[int] = None,
        config: Any = None,
        *,
        pre_registered_buffers: Optional[Mapping[str, bool]] = None,
    ) -> RemoteBundleRef:
        """Store raw metadata bytes plus named buffers as a low-level bundle."""
        # Older RS callers passed a boolean registration map in the config slot.
        if isinstance(config, Mapping) and all(
            isinstance(v, bool) for v in config.values()
        ):
            if pre_registered_buffers is not None:
                raise TypeError("pre_registered_buffers was specified twice")
            pre_registered_buffers, config = config, None
        return self._bundle_store.put_bundle(
            meta=meta,
            buffers=buffers,
            partition=partition,
            chunk_bytes=chunk_bytes,
            policy=policy,
            max_inflight_put=max_inflight_put,
            config=config,
            pre_registered_buffers=pre_registered_buffers,
        )

    def remove_bundle(self, ref: RemoteBundleRef | Mapping[str, Any]) -> None:
        """Remove all Mooncake objects that belong to a stored bundle."""
        self._bundle_store.remove_bundle(ref)

    def cleanup_dataproto_append(
        self, previous: DataProtoRefLike, appended: DataProtoRefLike
    ) -> None:
        """Remove an unpublished append without touching the previous handle."""
        previous = _resolve_dataproto_ref(previous)
        appended = _resolve_dataproto_ref(appended)
        for stage, stage_ref in appended.stage_refs.items():
            previous_stage_ref = previous.stage_refs.get(stage)
            if previous_stage_ref is None:
                self.remove_bundle(stage_ref)
                continue
            if stage_ref.manifest_key == previous_stage_ref.manifest_key:
                continue

            if self._transport._backend.existence_status(stage_ref.manifest_key) == 0:
                continue
            new_manifest = self._bundle_store.resolve_manifest(stage_ref)
            old_buffer_names = {
                location.member
                for location in previous.field_index.values()
                if location.stage == stage
            }
            for name, encoded in previous.encoded_non_tensor.items():
                if previous.field_index[name].stage == stage:
                    old_buffer_names.update(encoded["payload_members"].values())
            new_payloads = [
                payload
                for name, payload in new_manifest["buffers"].items()
                if name not in old_buffer_names
            ]
            new_object_ids = {
                self._bundle_store._object_id_from_bundle_key(payload["key"])
                for payload in new_payloads
            }
            cleanup_keys = [
                *self._bundle_store.payload_keys(new_manifest["meta"]),
                *[
                    chunk["key"]
                    for payload in new_payloads
                    for chunk in payload["chunks"]
                ],
            ]
            cleanup_keys.extend(
                key
                for key in new_manifest.get("cleanup_keys", [])
                if self._bundle_store._object_id_from_bundle_key(key) in new_object_ids
            )
            self._bundle_store.remove_keys(cleanup_keys, strict=True)
            self._bundle_store.remove_keys([stage_ref.manifest_key], strict=True)

    def put_structured_object(
        self,
        payload: StructuredObjectPayload,
        partition: str = "default",
        chunk_bytes: Optional[int] = None,
        policy: Optional[BundleTransferPolicy] = None,
        max_inflight_put: Optional[int] = None,
        config: Any = None,
    ) -> RemoteBundleRef:
        """Store a structured object described by JSON metadata plus named members."""
        return self._structured_store.put_structured_object(
            payload=payload,
            partition=partition,
            chunk_bytes=chunk_bytes,
            policy=policy,
            max_inflight_put=max_inflight_put,
            config=config,
        )

    def put_object(
        self,
        obj: Any,
        partition: str = "default",
        chunk_bytes: Optional[int] = None,
        policy: Optional[BundleTransferPolicy] = None,
        max_inflight_put: Optional[int] = None,
        config: Any = None,
    ) -> RemoteBundleRef:
        """Store a mapping object or a single tensor/array value."""
        if isinstance(obj, Mapping):
            payload = StructuredObjectPayload(metadata={}, buffers=obj)
        else:
            payload = StructuredObjectPayload(
                metadata={"__mooncake_wrapped_object__": True},
                buffers={"value": obj},
            )
        return self.put_structured_object(
            payload,
            partition=partition,
            chunk_bytes=chunk_bytes,
            policy=policy,
            max_inflight_put=max_inflight_put,
            config=config,
        )

    def get_object(self, ref: RemoteBundleRef | Mapping[str, Any]) -> Any:
        """Materialize an object stored by put_object()."""
        result = self.materialize(self.read_spec(ref))
        if result.metadata.get("__mooncake_wrapped_object__"):
            return result.objects["value"]
        return result.objects

    def read_spec(
        self, ref: RemoteBundleRef | Mapping[str, Any]
    ) -> StructuredObjectReadSpec:
        """Create a lazy read spec for a structured object reference."""
        return self._structured_store.read_spec(ref)

    def materialize(self, spec: StructuredObjectReadSpec) -> StructuredObjectResult:
        """Materialize a structured object read spec."""
        return self._structured_store.materialize(spec)

    def materialize_into(
        self,
        spec: StructuredObjectReadSpec,
        destinations: Optional[Mapping[str, Any]],
    ) -> StructuredObjectResult:
        """Materialize a structured object read spec into caller-provided destinations when possible."""
        return self._structured_store.materialize_into(spec, destinations)

    def materialize_ranges_into(
        self,
        spec: StructuredObjectReadSpec,
        ranges: Sequence[StructuredMemberRange],
        destinations: Mapping[str, _RawDestinationBuffer],
    ) -> StructuredObjectResult:
        """Read member byte ranges into caller-owned pre-registered buffers."""
        return self._structured_store.materialize_ranges_into(
            spec, ranges, destinations
        )

    def materialize_ranges_batch(
        self,
        requests: Sequence[
            tuple[
                StructuredObjectReadSpec,
                Sequence[StructuredMemberRange],
                Mapping[str, _RawDestinationBuffer],
            ]
        ],
    ) -> list[StructuredObjectResult]:
        """Read ranges from many structured objects, sharing transfer calls."""
        return self._structured_store.materialize_ranges_batch(requests)

    def prepare_member_ranges(
        self,
        spec: StructuredObjectReadSpec,
        ranges: Sequence[StructuredMemberRange],
        destination: _RawDestinationBuffer,
    ) -> PreparedStructuredMemberRanges:
        """Compile relative chunk geometry without reading member payloads."""
        return self._structured_store.prepare_member_ranges(spec, ranges, destination)

    def materialize_prepared_ranges_into(
        self,
        spec: StructuredObjectReadSpec,
        prepared: PreparedStructuredMemberRanges,
        destination: _RawDestinationBuffer,
    ) -> StructuredObjectResult:
        """Rebind current keys and destination to a reusable relative plan."""
        return self._structured_store.materialize_prepared_ranges_into(
            spec, prepared, destination
        )

    @staticmethod
    def release(
        result: Any, *, type: Literal["dataproto", "dict"] = "dataproto"
    ) -> None:
        """Release pool-backed buffers in a GET result.

        ``type`` selects the public lifecycle path. DataProto and flat-dict
        results currently share the same buffer-owner walker, but the split is
        kept explicit so future type-specific lifecycle rules have a stable
        dispatch point.
        """
        if type == "dataproto":
            return MooncakeBundleTransfer.release_dataproto(result)
        if type == "dict":
            return MooncakeBundleTransfer.release_dict(result)
        raise ValueError(f"unsupported Mooncake payload type: {type!r}")

    @staticmethod
    def release_dataproto(result: Any) -> None:
        """Release pool-backed buffers in a DataProto GET result."""
        MooncakeBundleTransfer._release_result(result)

    @staticmethod
    def release_dict(result: Any) -> None:
        """Release pool-backed buffers in a flat-dict GET result."""
        MooncakeBundleTransfer._release_result(result)

    @staticmethod
    def release_result(result: Any) -> None:
        """Release pool-backed buffers in a structured GET result.

        This compatibility helper uses the DataProto release path, which also
        accepts flat dicts. New code should use ``release(..., type=...)``.
        """
        MooncakeBundleTransfer.release_dataproto(result)

    @staticmethod
    def _release_result(result: Any) -> None:
        """Release pool-backed buffers in a GET result.

        After get(..., type="dataproto"), get(..., type="dict"), or
        get_dataproto, ndarray payloads may be backed by the BufferPool. Call
        this to release those leases deterministically instead of waiting for GC ``__del__``.

        Works for both flat dicts and nested envelope dicts
        (dataproto: {batch: {...}, non_tensor_batch: {...}, meta_info: {...}}).
        """
        released_owners: set[int] = set()
        visited_containers: set[int] = set()

        def release_owner(owner: Any) -> None:
            owner_id = id(owner)
            if owner_id in released_owners:
                return
            released_owners.add(owner_id)
            owner.release()

        def visit(value: Any) -> None:
            owner = getattr(value, "_mooncake_pool_owner", None)
            if owner is not None:
                release_owner(owner)
                return

            items_to_visit = None
            if isinstance(value, Mapping):
                items_to_visit = value.values()
            elif hasattr(value, "batch") and hasattr(value, "non_tensor_batch"):
                items_to_visit = (
                    value.batch,
                    value.non_tensor_batch,
                    getattr(value, "meta_info", None),
                )
            elif isinstance(value, (list, tuple)):
                items_to_visit = value
            elif isinstance(value, np.ndarray) and value.dtype == object:
                items_to_visit = value.flat

            if items_to_visit is not None:
                container_id = id(value)
                if container_id in visited_containers:
                    return
                visited_containers.add(container_id)
                for item in items_to_visit:
                    visit(item)

        visit(result)

    def put(
        self,
        data: Any,
        *,
        type: Literal["dataproto", "dict"] = "dataproto",
        namespace: str = "default",
        partition: str = "default",
        stage: str = "default",
        chunk_bytes: Optional[int] = None,
        policy: Optional[BundleTransferPolicy] = None,
        config: Any = None,
        field_schemas: Optional[Mapping[str, FieldSchema]] = None,
    ) -> MooncakeDataProtoRef:
        """Store a DataProto-like object or flat dict as a structured object."""
        if type == "dataproto":
            stage_data = data
        elif type == "dict":
            stage_data = _flat_dict_to_envelope(data, field_schemas)
        else:
            raise ValueError(f"unsupported Mooncake payload type: {type!r}")
        return self._put_dataproto_stage(
            None,
            stage_data,
            namespace=namespace,
            partition=partition,
            stage=stage,
            chunk_bytes=chunk_bytes,
            policy=policy,
            overwrite=False,
            config=config,
            field_schemas=field_schemas,
        )

    def get(
        self,
        ref: DataProtoRefLike,
        *,
        type: Literal["dataproto", "dict"] = "dataproto",
        fields: Optional[Sequence[str]] = None,
        batch_fields: Optional[Sequence[str]] = None,
        non_tensor_fields: Optional[Sequence[str]] = None,
        meta_info_keys: Optional[Sequence[str]] = None,
        data_cls: Optional[Any] = None,
        destinations: Optional[Mapping[str, Any]] = None,
        rows: slice | StructuredMemberSlice | Sequence[int] | None = None,
        batch_slices: Optional[Mapping[str, slice]] = None,
    ) -> Any:
        """Materialize a DataProto-like object or flat dict."""
        if type not in {"dataproto", "dict"}:
            raise ValueError(f"unsupported Mooncake payload type: {type!r}")
        result = self._get_dataproto(
            ref,
            fields=fields,
            batch_fields=batch_fields,
            non_tensor_fields=non_tensor_fields,
            meta_info_keys=meta_info_keys,
            data_cls=dict if type == "dict" else data_cls,
            destinations=destinations,
            rows=rows,
            batch_slices=batch_slices,
            _flat_dict_output=(type == "dict"),
        )
        return _envelope_to_flat_dict(result) if type == "dict" else result

    def put_dataproto(
        self,
        data: Any,
        *,
        namespace: str = "default",
        partition: str = "default",
        stage: str = "default",
        chunk_bytes: Optional[int] = None,
        policy: Optional[BundleTransferPolicy] = None,
        field_schemas: Optional[Mapping[str, FieldSchema]] = None,
        config: Any = None,
    ) -> MooncakeDataProtoRef:
        """Store a DataProto-like object as a stage-level structured object."""
        return self.put(
            data,
            type="dataproto",
            namespace=namespace,
            partition=partition,
            stage=stage,
            chunk_bytes=chunk_bytes,
            policy=policy,
            field_schemas=field_schemas,
            config=config,
        )

    def append_dataproto_fields(
        self,
        ref: DataProtoRefLike,
        data: Any,
        *,
        stage: str,
        overwrite: bool = False,
        chunk_bytes: Optional[int] = None,
        policy: Optional[BundleTransferPolicy] = None,
        field_schemas: Optional[Mapping[str, FieldSchema]] = None,
        config: Any = None,
    ) -> MooncakeDataProtoRef:
        """Append DataProto fields, optionally using schema hints for new fields."""
        ref = _resolve_dataproto_ref(ref)
        return self._put_dataproto_stage(
            ref,
            data,
            namespace=ref.namespace,
            partition=ref.partition,
            stage=stage,
            chunk_bytes=chunk_bytes,
            policy=policy,
            overwrite=overwrite,
            field_schemas=field_schemas,
            config=config,
        )

    def dataproto_manifest_view(self, ref: DataProtoRefLike) -> dict[str, Any]:
        """Return a DataProto field view derived from stage structured-object manifests."""
        return _dataproto_manifest_view(self, _resolve_dataproto_ref(ref))

    def get_dataproto(
        self,
        ref: DataProtoRefLike,
        *,
        fields: Optional[Sequence[str]] = None,
        batch_fields: Optional[Sequence[str]] = None,
        non_tensor_fields: Optional[Sequence[str]] = None,
        meta_info_keys: Optional[Sequence[str]] = None,
        data_cls: Optional[Any] = None,
        destinations: Optional[Mapping[str, Any]] = None,
        rows: slice | StructuredMemberSlice | Sequence[int] | None = None,
        batch_slices: Optional[Mapping[str, slice]] = None,
    ) -> Any:
        """Materialize selected DataProto fields from structured object refs."""
        return self._get_dataproto(
            ref,
            fields=fields,
            batch_fields=batch_fields,
            non_tensor_fields=non_tensor_fields,
            meta_info_keys=meta_info_keys,
            data_cls=data_cls,
            destinations=destinations,
            rows=rows,
            batch_slices=batch_slices,
        )

    def _get_dataproto(
        self,
        ref: DataProtoRefLike,
        *,
        fields: Optional[Sequence[str]] = None,
        batch_fields: Optional[Sequence[str]] = None,
        non_tensor_fields: Optional[Sequence[str]] = None,
        meta_info_keys: Optional[Sequence[str]] = None,
        data_cls: Optional[Any] = None,
        destinations: Optional[Mapping[str, Any]] = None,
        rows: slice | StructuredMemberSlice | Sequence[int] | None = None,
        batch_slices: Optional[Mapping[str, slice]] = None,
        _flat_dict_output: bool = False,
    ) -> Any:
        """Materialize selected DataProto fields from structured object refs."""
        ref = _resolve_dataproto_ref(ref)
        row_selection = _coerce_dataproto_row_selection(rows, ref.batch_size)
        row_slice = None if row_selection is None else row_selection.member_slice
        row_indices = None if row_selection is None else row_selection.indices
        output_rows = ref.batch_size if row_selection is None else row_selection.count
        batch_names, non_tensor_names = _resolve_dataproto_field_selection(
            ref, fields, batch_fields, non_tensor_fields
        )
        if batch_slices is not None and not isinstance(batch_slices, Mapping):
            raise TypeError("DataProto batch_slices must be a mapping")
        matrix_slices = dict(batch_slices or {})
        non_tensor_batch: dict[str, Any] = {}
        destination_map = destinations or {}
        validate_tensor_destinations(destination_map)
        batch, matrix_reads = (
            self._read_dataproto_matrices(
                ref, batch_names, row_slice, row_indices, matrix_slices, destination_map
            )
            if matrix_slices or row_selection is not None
            else ({}, [])
        )
        requested = [
            *[("batch", name) for name in batch_names if name not in batch],
            *[("non_tensor_batch", name) for name in non_tensor_names],
        ]
        by_stage: dict[str, list[tuple[str, StructuredFieldLocation]]] = {}
        encoded_requests: list[tuple[str, StructuredFieldLocation]] = []
        for _section, name in requested:
            location = ref.field_index[name]
            if (
                location.section == "non_tensor_batch"
                and name in ref.encoded_non_tensor
            ):
                encoded_requests.append((name, location))
                continue
            by_stage.setdefault(location.stage, []).append((name, location))
        for stage, entries in by_stage.items():
            stage_ref = ref.stage_refs[stage]
            members = [location.member for _name, location in entries]
            stage_destinations = {
                location.member: destination_map[name]
                for name, location in entries
                if name in destination_map
            }
            if row_indices is None:
                spec = self.read_spec(stage_ref).select_members(members)
                if row_slice is not None:
                    for member in members:
                        spec = spec.slice_member(
                            member,
                            axis=row_slice.axis,
                            start=row_slice.start,
                            end=row_slice.end,
                            step=row_slice.step,
                        )
                result = self.materialize_into(spec, stage_destinations)
                for name, location in entries:
                    value = result.objects[location.member]
                    if location.section == "batch":
                        batch[name] = value
                    else:
                        non_tensor_batch[name] = value
                continue
            for name, location in entries:
                value = self._read_dataproto_member_indices(
                    stage_ref,
                    location.member,
                    row_indices,
                    destination_map.get(name),
                )
                if location.section == "batch":
                    batch[name] = value
                else:
                    non_tensor_batch[name] = value
        if row_selection is None and encoded_requests:
            by_stage_encoded: dict[str, list[tuple[str, StructuredFieldLocation]]] = {}
            for name, location in encoded_requests:
                by_stage_encoded.setdefault(location.stage, []).append((name, location))
            for stage, entries in by_stage_encoded.items():
                stage_ref = ref.stage_refs[stage]
                members: list[str] = []
                for name, _location in entries:
                    encoded = ref.encoded_non_tensor[name]
                    members.extend(encoded["payload_members"].values())
                result = self.materialize(
                    self.read_spec(stage_ref).select_members(members)
                )
                for name, _location in entries:
                    encoded = ref.encoded_non_tensor[name]
                    payload = {
                        payload_name: result.objects[member]
                        for payload_name, member in encoded["payload_members"].items()
                    }
                    values = _decode_structured_non_tensor_encoded(
                        encoded, payload, ref.batch_size, encoded.get("metadata")
                    )
                    non_tensor_batch[name] = (
                        values
                        if _flat_dict_output
                        else _object_array_from_decoded_values(values)
                    )
        else:
            for name, location in encoded_requests:
                stage_ref = ref.stage_refs[location.stage]
                encoded = ref.encoded_non_tensor[name]
                if row_indices is not None:
                    payload, metadata = (
                        self._read_structured_non_tensor_payload_indices(
                            stage_ref,
                            encoded,
                            row_indices,
                        )
                    )
                    values = _decode_structured_non_tensor_encoded(
                        encoded, payload, output_rows, metadata
                    )
                else:
                    payload, metadata = self._read_structured_non_tensor_payload_slice(
                        stage_ref,
                        encoded,
                        row_slice,
                        ref.batch_size,
                    )
                    values = _decode_structured_non_tensor_encoded(
                        encoded, payload, output_rows, metadata
                    )
                non_tensor_batch[name] = (
                    values
                    if _flat_dict_output
                    else _object_array_from_decoded_values(values)
                )
        meta_info = _select_mapping(ref.meta_info, meta_info_keys)
        staged_matrices = {read.name: batch[read.name] for read in matrix_reads}
        result = _build_dataproto_like_result(
            batch, non_tensor_batch, meta_info, data_cls
        )
        destination_batch = (
            _dataproto_result_batch_mapping(result)
            if any(read.destination is not None for read in matrix_reads)
            else None
        )
        if destination_batch is not None:
            for read in matrix_reads:
                if read.destination is not None:
                    # Validate every result rebinding before writing any caller
                    # destination. The assignments are local until finish().
                    destination_batch[read.name] = read.destination
        for read in matrix_reads:
            read.finish(staged_matrices[read.name])
        return result

    def _read_dataproto_matrices(
        self,
        ref: MooncakeDataProtoRef,
        batch_names: Sequence[str],
        row_slice: StructuredMemberSlice | None,
        row_indices: tuple[int, ...] | None,
        slices: Mapping[str, slice],
        destinations: Mapping[str, Any],
    ) -> tuple[dict[str, Any], list[_MatrixRead]]:
        rows = row_indices
        if rows is None:
            rows = (
                range(ref.batch_size)
                if row_slice is None
                else range(*_normalized_member_slice(row_slice, ref.batch_size))
            )
        requests = []
        include_rows = row_slice is not None or row_indices is not None
        for name in slices:
            if name not in ref.field_index:
                raise KeyError(f"unknown DataProto field: {name!r}")
            if name not in batch_names or ref.field_index[name].section != "batch":
                raise ValueError(f"DataProto matrix field {name!r} is not selected")
        names = [name for name in batch_names if include_rows or name in slices]
        for name in names:
            if isinstance(destinations.get(name), TensorDestination):
                if name in slices:
                    raise ValueError(
                        "direct tensor destinations do not support batch_slices"
                    )
                # The payload-only tensor reader handles row gathers directly.
                continue
            columns = slices.get(name, slice(None))
            if not isinstance(columns, slice):
                raise TypeError(f"DataProto batch_slices for {name!r} must be a slice")
            location = ref.field_index[name]
            requests.append(
                (
                    name,
                    ref.stage_refs[location.stage],
                    location.member,
                    rows,
                    columns,
                    destinations.get(name),
                    name in slices,
                )
            )
        return self._structured_store.materialize_matrices(requests, ref.batch_size)

    def _read_dataproto_member_indices(
        self,
        stage_ref: RemoteBundleRef,
        member: str,
        indices: Sequence[int],
        destination: Any,
    ) -> Any:
        manifest = self._bundle_store.resolve_manifest(stage_ref)
        metadata = _decode_structured_metadata(
            self._bundle_store.read_payload(manifest["meta"])
        )
        field_spec = _structured_field_specs(metadata).get(
            member, {"encoding": "bytes"}
        )
        validate_schema_destination(field_spec, destination)
        payload_spec = manifest["buffers"][member]
        encoding = field_spec.get("encoding", "bytes")
        if encoding == "ndarray":
            return self._read_ndarray_member_indices(
                member, payload_spec, field_spec, indices, destination
            )
        if encoding == "torch_tensor":
            if field_spec.get("nested"):
                result = self.materialize_into(
                    self.read_spec(stage_ref).select_members([member]),
                    None if destination is None else {member: destination},
                )
                return _select_nested_tensor_rows(result.objects[member], indices)
            return self._read_torch_tensor_member_indices(
                member, payload_spec, field_spec, indices, destination
            )
        raise ValueError(f"structured member {member} does not support indexed rows")

    def _read_ndarray_member_indices(
        self,
        name: str,
        payload_spec: Mapping[str, Any],
        field_spec: Mapping[str, Any],
        indices: Sequence[int],
        destination: Any,
    ) -> np.ndarray:
        dtype = field_spec.get("dtype")
        shape = field_spec.get("shape")
        if not isinstance(dtype, str) or not isinstance(shape, list):
            raise ValueError(
                f"structured ndarray field {name} is missing dtype or shape"
            )
        dtype_obj = np.dtype(dtype)
        full_shape = tuple(int(dim) for dim in shape)
        if not full_shape:
            raise ValueError(
                "structured ndarray indexed read requires at least one dimension"
            )
        output_shape = (len(indices), *full_shape[1:])
        if isinstance(destination, _RawDestinationBuffer):
            nbytes = int(np.prod(output_shape, dtype=np.int64)) * dtype_obj.itemsize
            if destination.size < nbytes:
                raise ValueError(
                    f"raw destination has {destination.size} bytes, expected at least {nbytes}"
                )
            target = (
                np.ctypeslib.as_array(
                    (ctypes.c_uint8 * nbytes).from_address(destination.ptr)
                )
                .view(dtype_obj)
                .reshape(output_shape)
            )
            if not indices:
                return target
            row_width = dtype_obj.itemsize * int(
                np.prod(full_shape[1:], dtype=np.int64)
            )
            ranges = [
                (row * row_width, out * row_width, row_width)
                for out, row in enumerate(indices)
            ]
            if destination.pre_registered:
                self._bundle_store.read_payload_ranges_into_raw_destination(
                    payload_spec, destination.ptr, ranges
                )
            else:
                data = bytearray(nbytes)
                self._bundle_store.read_payload_ranges_into_bytearray(
                    payload_spec, data, ranges
                )
                ctypes.memmove(destination.ptr, bytes(data), nbytes)
            _ = destination.owner
            return target
        target = _resolve_ndarray_destination(
            name, destination, dtype_obj, output_shape
        )
        if not indices:
            return target
        row_width = dtype_obj.itemsize * int(np.prod(full_shape[1:], dtype=np.int64))
        self._bundle_store.read_payload_ranges_into_array(
            payload_spec,
            target.view(np.uint8).reshape(-1),
            [
                (row * row_width, out * row_width, row_width)
                for out, row in enumerate(indices)
            ],
        )
        return target

    def _read_torch_tensor_member_indices(
        self,
        name: str,
        payload_spec: Mapping[str, Any],
        field_spec: Mapping[str, Any],
        indices: Sequence[int],
        destination: Any,
    ) -> Any:
        if isinstance(destination, TensorDestination):
            return self._structured_store._read_tensor_destination(
                payload_spec, field_spec, destination, indices
            )
        if payload_spec.get("format") == "torch_save":
            if destination is not None:
                raise ValueError(
                    f"structured torch_save tensor member {name} does not support destinations"
                )
            value = _deserialize_torch_save_payload(
                self._bundle_store.read_payload(payload_spec)
            )
            return value[list(indices)]
        metadata_bytes = int(payload_spec.get("metadata_bytes", -1))
        shape = field_spec.get("shape")
        element_size = int(field_spec.get("element_size", 0))
        if metadata_bytes < 0 or not isinstance(shape, list) or element_size <= 0:
            raise ValueError(
                f"structured tensor field {name} is missing slice metadata"
            )
        if not shape:
            raise ValueError(
                "structured tensor indexed read requires at least one dimension"
            )
        output_shape, data_length, ranges = _plan_tensor_rows(
            shape, element_size, metadata_bytes, indices
        )
        metadata = self._bundle_store.read_payload_range(
            payload_spec, 0, metadata_bytes
        )
        sliced_metadata = _slice_tensor_metadata(metadata, output_shape, data_length)
        if destination is not None:
            if not isinstance(
                destination, (_TensorObjectBufferPayload, _RawDestinationBuffer)
            ):
                raise ValueError(
                    f"structured tensor member {name} only supports tensor_object_buffer or raw_destination destinations"
                )
            expected_bytes = metadata_bytes + data_length
            if destination.size < expected_bytes:
                raise ValueError(
                    f"tensor destination has {destination.size} bytes, expected at least {expected_bytes}"
                )
            ctypes.memmove(destination.ptr, sliced_metadata, metadata_bytes)
            if data_length:
                if (
                    isinstance(destination, _RawDestinationBuffer)
                    and destination.pre_registered
                ):
                    self._bundle_store.read_payload_ranges_into_raw_destination(
                        payload_spec,
                        destination.ptr,
                        [
                            (source, metadata_bytes + target, size)
                            for source, target, size in ranges
                        ],
                    )
                else:
                    data = bytearray(data_length)
                    self._bundle_store.read_payload_ranges_into_bytearray(
                        payload_spec,
                        data,
                        ranges,
                    )
                    ctypes.memmove(
                        destination.ptr + metadata_bytes, bytes(data), data_length
                    )
            _ = destination.owner
            return destination
        data = bytearray(data_length)
        if data_length:
            self._bundle_store.read_payload_ranges_into_bytearray(
                payload_spec,
                data,
                ranges,
            )
        return self._transport._backend.deserialize_tensor(sliced_metadata + data)

    def _read_structured_non_tensor_payload_indices(
        self,
        stage_ref: RemoteBundleRef,
        encoded: Mapping[str, Any],
        indices: Sequence[int],
    ) -> tuple[dict[str, Any], Mapping[str, Any]]:
        codec = encoded["codec"]
        payload_members = encoded["payload_members"]
        manifest = self._bundle_store.resolve_manifest(stage_ref)
        stage_metadata = _decode_structured_metadata(
            self._bundle_store.read_payload(manifest["meta"])
        )
        field_specs = _structured_field_specs(stage_metadata)
        metadata = dict(encoded.get("metadata") or {})

        def member(payload_name: str) -> str:
            return payload_members[payload_name]

        def member_dtype(payload_name: str) -> np.dtype[Any]:
            spec = field_specs.get(member(payload_name), {})
            dtype = spec.get("dtype")
            if not isinstance(dtype, str):
                raise ValueError(
                    f"structured non-tensor payload {member(payload_name)} is missing dtype"
                )
            return np.dtype(dtype)

        def read_member_indices(
            payload_name: str, member_indices: Sequence[int]
        ) -> Any:
            return self._read_dataproto_member_indices(
                stage_ref, member(payload_name), member_indices, None
            )

        def read_data_ranges(
            payload_name: str,
            ranges: Sequence[tuple[int, int, int]],
            dtype: np.dtype[Any] | None = None,
        ) -> Any:
            total_bytes = sum(byte_length for _src, _dst, byte_length in ranges)
            payload_spec = manifest["buffers"][member(payload_name)]
            if dtype is None:
                data = bytearray(total_bytes)
                self._bundle_store.read_payload_ranges_into_bytearray(
                    payload_spec, data, ranges
                )
                return bytes(data)
            array = np.empty(total_bytes // dtype.itemsize, dtype=dtype)
            self._bundle_store.read_payload_ranges_into_array(
                payload_spec, array.view(np.uint8).reshape(-1), ranges
            )
            return array

        if _is_recursive_encoded_non_tensor(encoded):
            metadata = _copy_recursive_metadata_for_leaf_updates(metadata)
            recursive_payload: dict[str, Any] = {}
            for node in metadata.get("nodes", []):
                for key in ("missing_payload", "row_mask_payload", "lengths_payload"):
                    payload_name = node.get(key)
                    if payload_name is not None:
                        recursive_payload[payload_name] = read_member_indices(
                            payload_name, indices
                        )
            for leaf in metadata.get("leaves", []):
                leaf_payload_members = leaf["payload_members"]
                flat_payload_members = {
                    name: payload_members[global_name]
                    for name, global_name in leaf_payload_members.items()
                    if name != "missing"
                }
                leaf_payload, _leaf_metadata = (
                    self._read_structured_non_tensor_payload_indices(
                        stage_ref,
                        {
                            "codec": leaf["codec"],
                            "metadata": leaf.get("metadata") or {},
                            "payload_members": flat_payload_members,
                        },
                        indices,
                    )
                )
                leaf["metadata"] = _leaf_metadata
                for name, value in leaf_payload.items():
                    recursive_payload[leaf_payload_members[name]] = value
                recursive_payload[leaf_payload_members["missing"]] = (
                    read_member_indices(leaf_payload_members["missing"], indices)
                )
            return recursive_payload, metadata

        if codec == "ndarray":
            return {
                "data": read_member_indices("data", indices),
                "nulls": read_member_indices("nulls", indices),
            }, metadata

        if codec in {"ragged_tensor", "typed_ragged"}:
            offsets = read_member_indices(
                "offsets", [index for row in indices for index in (row, row + 1)]
            )
            begins = offsets[0::2]
            ends = offsets[1::2]
            item_counts = [int(end) - int(begin) for begin, end in zip(begins, ends)]
            gathered_offsets = np.empty(len(indices) + 1, dtype=offsets.dtype)
            gathered_offsets[0] = 0
            for index, count in enumerate(item_counts):
                gathered_offsets[index + 1] = int(gathered_offsets[index]) + count
            dtype = member_dtype("data")
            ranges = []
            destination_item = 0
            for begin, count in zip(begins, item_counts):
                if count:
                    ranges.append(
                        (
                            int(begin) * dtype.itemsize,
                            destination_item * dtype.itemsize,
                            count * dtype.itemsize,
                        )
                    )
                destination_item += count
            return {
                "data": read_data_ranges("data", ranges, dtype),
                "offsets": gathered_offsets,
                "shapes": read_member_indices("shapes", indices),
                "ndims": read_member_indices("ndims", indices),
                "nulls": read_member_indices("nulls", indices),
            }, metadata

        if codec == "ragged_tensor_dict":
            return self._read_ragged_tensor_dict_payload(
                payload_members,
                metadata,
                read_null_mask=lambda: read_member_indices("null_mask", indices),
                read_key_payload=lambda encoded: (
                    self._read_structured_non_tensor_payload_indices(
                        stage_ref, encoded, indices
                    )
                ),
            )

        if codec in {
            "media_bytes",
            "bytes_ragged",
            "utf8_ragged",
            "msgpack_ragged",
            "json_ragged",
        }:
            offsets = read_member_indices(
                "offsets", [index for row in indices for index in (row, row + 1)]
            )
            begins = offsets[0::2]
            ends = offsets[1::2]
            byte_counts = [int(end) - int(begin) for begin, end in zip(begins, ends)]
            gathered_offsets = np.empty(len(indices) + 1, dtype=offsets.dtype)
            gathered_offsets[0] = 0
            ranges = []
            destination_offset = 0
            for index, (begin, count) in enumerate(zip(begins, byte_counts)):
                gathered_offsets[index + 1] = destination_offset + count
                if count:
                    ranges.append((int(begin), destination_offset, count))
                destination_offset += count
            if "media_encodings" in metadata:
                metadata["media_encodings"] = [
                    metadata["media_encodings"][index] for index in indices
                ]
            return {
                "data": read_data_ranges("data", ranges),
                "offsets": gathered_offsets,
                "nulls": read_member_indices("nulls", indices),
            }, metadata

        if codec == "media_list_ragged":
            row_offsets = read_member_indices(
                "row_offsets", [index for row in indices for index in (row, row + 1)]
            )
            item_begins = row_offsets[0::2]
            item_ends = row_offsets[1::2]
            item_counts = [
                int(end) - int(begin) for begin, end in zip(item_begins, item_ends)
            ]
            gathered_row_offsets = np.empty(len(indices) + 1, dtype=row_offsets.dtype)
            gathered_row_offsets[0] = 0
            for index, count in enumerate(item_counts):
                gathered_row_offsets[index + 1] = (
                    int(gathered_row_offsets[index]) + count
                )
            boundary_indices = [
                boundary
                for begin, end in zip(item_begins, item_ends)
                for boundary in range(int(begin), int(end) + 1)
            ]
            byte_offsets = read_member_indices("byte_offsets", boundary_indices)
            ranges = []
            gathered_byte_offsets = np.empty(
                int(gathered_row_offsets[-1]) + 1, dtype=byte_offsets.dtype
            )
            gathered_byte_offsets[0] = 0
            destination_offset = 0
            source_index = 0
            destination_boundary = 1
            media_encodings = []
            for begin, count in zip(item_begins, item_counts):
                for item in range(count):
                    byte_begin = int(byte_offsets[source_index + item])
                    byte_end = int(byte_offsets[source_index + item + 1])
                    byte_count = byte_end - byte_begin
                    if byte_count:
                        ranges.append((byte_begin, destination_offset, byte_count))
                    destination_offset += byte_count
                    gathered_byte_offsets[destination_boundary] = destination_offset
                    destination_boundary += 1
                if "media_encodings" in metadata:
                    media_encodings.extend(
                        metadata["media_encodings"][int(begin) : int(begin) + count]
                    )
                source_index += count + 1
            if "media_encodings" in metadata:
                metadata["media_encodings"] = media_encodings
            return {
                "data": read_data_ranges("data", ranges),
                "row_offsets": gathered_row_offsets,
                "byte_offsets": gathered_byte_offsets,
                "nulls": read_member_indices("nulls", indices),
            }, metadata

        raise ValueError(f"unknown structured non-tensor codec: {codec}")

    def _read_structured_non_tensor_payload_slice(
        self,
        stage_ref: RemoteBundleRef,
        encoded: Mapping[str, Any],
        row_slice: StructuredMemberSlice,
        total_rows: int,
    ) -> tuple[dict[str, Any], Mapping[str, Any]]:
        start, end, step = _normalized_member_slice(row_slice, total_rows)
        if step != 1:
            raise ValueError(
                "DataProto structured non-tensor slicing currently requires step=1"
            )
        codec = encoded["codec"]
        payload_members = encoded["payload_members"]
        manifest = self._bundle_store.resolve_manifest(stage_ref)
        metadata = dict(encoded.get("metadata") or {})

        def read_member(payload_name: str, row_start: int, row_end: int) -> Any:
            member = payload_members[payload_name]
            spec = (
                self.read_spec(stage_ref)
                .select_members([member])
                .slice_member(member, axis=0, start=row_start, end=row_end)
            )
            return self.materialize(spec).objects[member]

        def read_bytes(payload_name: str, byte_start: int, byte_end: int) -> bytes:
            member = payload_members[payload_name]
            payload_spec = manifest["buffers"][member]
            return self._bundle_store.read_payload_range(
                payload_spec, byte_start, byte_end - byte_start
            )

        if _is_recursive_encoded_non_tensor(encoded):
            metadata = _copy_recursive_metadata_for_leaf_updates(metadata)
            recursive_payload: dict[str, Any] = {}
            for node in metadata.get("nodes", []):
                for key in ("missing_payload", "row_mask_payload", "lengths_payload"):
                    payload_name = node.get(key)
                    if payload_name is not None:
                        recursive_payload[payload_name] = read_member(
                            payload_name, start, end
                        )
            for leaf in metadata.get("leaves", []):
                leaf_payload_members = leaf["payload_members"]
                flat_payload_members = {
                    name: payload_members[global_name]
                    for name, global_name in leaf_payload_members.items()
                    if name != "missing"
                }
                leaf_payload, _leaf_metadata = (
                    self._read_structured_non_tensor_payload_slice(
                        stage_ref,
                        {
                            "codec": leaf["codec"],
                            "metadata": leaf.get("metadata") or {},
                            "payload_members": flat_payload_members,
                        },
                        row_slice,
                        total_rows,
                    )
                )
                leaf["metadata"] = _leaf_metadata
                for name, value in leaf_payload.items():
                    recursive_payload[leaf_payload_members[name]] = value
                recursive_payload[leaf_payload_members["missing"]] = read_member(
                    leaf_payload_members["missing"], start, end
                )
            return recursive_payload, metadata

        if codec == "ndarray":
            return {
                "data": read_member("data", start, end),
                "nulls": read_member("nulls", start, end),
            }, metadata

        if codec in {"ragged_tensor", "typed_ragged"}:
            offsets = read_member("offsets", start, end + 1)
            base = int(offsets[0])
            limit = int(offsets[-1])
            offsets = offsets - base
            return {
                "data": read_member("data", base, limit),
                "offsets": offsets,
                "shapes": read_member("shapes", start, end),
                "ndims": read_member("ndims", start, end),
                "nulls": read_member("nulls", start, end),
            }, metadata

        if codec == "ragged_tensor_dict":
            return self._read_ragged_tensor_dict_payload(
                payload_members,
                metadata,
                read_null_mask=lambda: read_member("null_mask", start, end),
                read_key_payload=lambda encoded: (
                    self._read_structured_non_tensor_payload_slice(
                        stage_ref, encoded, row_slice, total_rows
                    )
                ),
            )

        if codec in {
            "media_bytes",
            "bytes_ragged",
            "utf8_ragged",
            "msgpack_ragged",
            "json_ragged",
        }:
            offsets = read_member("offsets", start, end + 1)
            base = int(offsets[0])
            limit = int(offsets[-1])
            offsets = offsets - base
            if "media_encodings" in metadata:
                metadata["media_encodings"] = metadata["media_encodings"][start:end]
            return {
                "data": read_bytes("data", base, limit),
                "offsets": offsets,
                "nulls": read_member("nulls", start, end),
            }, metadata

        if codec == "media_list_ragged":
            row_offsets = read_member("row_offsets", start, end + 1)
            item_start = int(row_offsets[0])
            item_end = int(row_offsets[-1])
            row_offsets = row_offsets - item_start
            byte_offsets = read_member("byte_offsets", item_start, item_end + 1)
            byte_start = int(byte_offsets[0])
            byte_end = int(byte_offsets[-1])
            byte_offsets = byte_offsets - byte_start
            if "media_encodings" in metadata:
                metadata["media_encodings"] = metadata["media_encodings"][
                    item_start:item_end
                ]
            return {
                "data": read_bytes("data", byte_start, byte_end),
                "row_offsets": row_offsets,
                "byte_offsets": byte_offsets,
                "nulls": read_member("nulls", start, end),
            }, metadata

        raise ValueError(f"unknown structured non-tensor codec: {codec}")

    def _read_ragged_tensor_dict_payload(
        self,
        payload_members: Mapping[str, str],
        metadata: dict[str, Any],
        *,
        read_null_mask: Callable[[], Any],
        read_key_payload: Callable[
            [Mapping[str, Any]], tuple[dict[str, Any], Mapping[str, Any]]
        ],
    ) -> tuple[dict[str, Any], Mapping[str, Any]]:
        key_codecs = dict(metadata.get("key_codecs") or {})
        metadata["key_codecs"] = key_codecs
        dict_payload: dict[str, Any] = {"null_mask": read_null_mask()}
        for key in _normalize_ragged_tensor_dict_keys(metadata.get("keys", [])):
            key_members = _ragged_tensor_dict_payload_items(
                payload_members, key, kind="manifest"
            )
            key_payload, key_metadata = read_key_payload(
                {
                    "codec": "ragged_tensor",
                    "metadata": key_codecs.get(key) or {},
                    "payload_members": key_members,
                }
            )
            key_codecs[key] = key_metadata
            for name, value in key_payload.items():
                dict_payload[f"{key}.{name}"] = value
        return dict_payload, metadata

    def cleanup(
        self, ref: DataProtoRefLike, *, type: Literal["dataproto", "dict"] = "dataproto"
    ) -> None:
        """Remove all structured object stages referenced by a structured handle.

        ``type`` selects the public lifecycle path. DataProto and flat-dict
        refs currently share the same structured-ref cleanup mechanics, but the
        split is kept explicit so future type-specific lifecycle rules have a
        stable dispatch point.
        """
        if type == "dataproto":
            return self.cleanup_dataproto(ref)
        if type == "dict":
            return self.cleanup_dict(ref)
        raise ValueError(f"unsupported Mooncake payload type: {type!r}")

    def cleanup_dataproto(self, ref: DataProtoRefLike) -> None:
        """Remove all structured object stages referenced by a DataProto handle."""
        self._cleanup_structured_ref(ref)

    def cleanup_dict(self, ref: DataProtoRefLike) -> None:
        """Remove all structured object stages referenced by a flat-dict handle.

        Refs returned by ``put(..., type="dict")`` use the same structured
        handle representation as DataProto refs.
        """
        self._cleanup_structured_ref(ref)

    def _cleanup_structured_ref(self, ref: DataProtoRefLike) -> None:
        ref = _resolve_dataproto_ref(ref)
        seen: set[str] = set()
        for stage_ref in ref.stage_refs.values():
            if stage_ref.manifest_key in seen:
                continue
            seen.add(stage_ref.manifest_key)
            self.remove_bundle(stage_ref)

    def _append_dataproto_stage_manifest(
        self,
        old_stage_ref: RemoteBundleRef,
        payload: StructuredObjectPayload,
        *,
        partition: str,
        chunk_bytes: Optional[int],
        policy: Optional[BundleTransferPolicy],
        config: Any = None,
    ) -> RemoteBundleRef:
        new_stage_ref = self.put_structured_object(
            payload,
            partition=partition,
            chunk_bytes=chunk_bytes,
            policy=policy,
            config=config,
        )
        try:
            old_manifest = self._bundle_store.resolve_manifest(old_stage_ref)
            new_manifest = self._bundle_store.resolve_manifest(new_stage_ref)
            old_metadata = _decode_structured_metadata(
                self._bundle_store.read_payload(old_manifest["meta"])
            )
            new_metadata = _decode_structured_metadata(
                self._bundle_store.read_payload(new_manifest["meta"])
            )
            merged_metadata = _merge_structured_stage_metadata(
                old_metadata, new_metadata
            )
            merged_buffers = dict(old_manifest["buffers"])
            collisions = sorted(set(merged_buffers) & set(new_manifest["buffers"]))
            if collisions:
                raise ValueError(f"structured members already exist: {collisions}")
            merged_buffers.update(new_manifest["buffers"])
            cleanup_keys = [
                *old_manifest.get("cleanup_keys", []),
                self._bundle_store.manifest_key(old_stage_ref),
                *self._bundle_store.payload_keys(old_manifest["meta"]),
                self._bundle_store.manifest_key(new_stage_ref),
                *self._bundle_store.payload_keys(new_manifest["meta"]),
            ]
            merged_ref = self._bundle_store.put_bundle_manifest(
                _encode_structured_metadata(merged_metadata),
                merged_buffers,
                partition=partition,
                chunk_bytes=chunk_bytes,
                policy=policy,
                cleanup_keys=cleanup_keys,
                config=config,
            )
        except Exception:
            self.remove_bundle(new_stage_ref)
            raise
        obsolete_keys = [
            self._bundle_store.manifest_key(new_stage_ref),
            *self._bundle_store.payload_keys(new_manifest["meta"]),
        ]
        self._bundle_store.remove_keys(obsolete_keys, strict=False)
        return merged_ref

    def _put_dataproto_stage(
        self,
        ref: MooncakeDataProtoRef | None,
        data: Any,
        *,
        namespace: str,
        partition: str,
        stage: str,
        chunk_bytes: Optional[int],
        policy: Optional[BundleTransferPolicy],
        overwrite: bool,
        field_schemas: Optional[Mapping[str, FieldSchema]] = None,
        config: Any = None,
    ) -> MooncakeDataProtoRef:
        self._transport._backend.validate_write_config(config)
        batch, non_tensor_batch, meta_info = _split_dataproto_like(data)
        _validate_dataproto_schema_sections(
            batch, non_tensor_batch, meta_info, field_schemas
        )
        batch_size = _dataproto_batch_size(batch, non_tensor_batch)
        if ref is not None and batch_size != ref.batch_size:
            raise ValueError(
                f"DataProto append batch size {batch_size} does not match ref batch size {ref.batch_size}"
            )
        cross_section_fields = sorted(set(batch) & set(non_tensor_batch))
        if cross_section_fields:
            raise ValueError(
                f"DataProto batch and non_tensor_batch fields overlap: {cross_section_fields}"
            )
        buffers: dict[str, Any] = {}
        field_updates: dict[str, StructuredFieldLocation] = {}
        for name, value in batch.items():
            member = f"batch.{name}"
            buffers[member] = value
            field_updates[name] = StructuredFieldLocation(stage, member, "batch")
        encoded_updates: dict[str, Any] = {}
        for name, value in non_tensor_batch.items():
            schema = _schema_for_section(field_schemas, name, "non_tensor_batch")
            encoded: _EncodedStructuredLeaf | None = None
            if schema is not None:
                try:
                    encode_value = _coerce_schema_non_tensor_value(name, value)
                    if schema.codec == "auto":
                        _validate_schema_nullable(
                            f"non_tensor_batch.{name}", encode_value, schema
                        )
                    else:
                        encoded = _encode_with_schema(
                            f"non_tensor_batch.{name}", encode_value, schema
                        )
                except (TypeError, ValueError, RuntimeError, AttributeError) as exc:
                    raise type(exc)(
                        f"failed to encode non_tensor_batch field {name!r} "
                        f"with FieldSchema codec {schema.codec!r}: {exc}"
                    ) from exc
            if encoded is None and _should_encode_non_tensor_field(value):
                encoded = _encode_structured_non_tensor_field(
                    f"non_tensor_batch.{name}", value
                )
            if encoded is not None:
                payload_members: dict[str, str] = {}
                for payload_name, payload_value in encoded.payload.items():
                    member = f"non_tensor_batch.{name}.{payload_name}"
                    buffers[member] = payload_value
                    payload_members[payload_name] = member
                field_updates[name] = StructuredFieldLocation(
                    stage, f"non_tensor_batch.{name}", "non_tensor_batch"
                )
                encoded_updates[name] = {
                    "codec": encoded.codec,
                    "rows": encoded.rows,
                    "metadata": encoded.metadata,
                    "payload_members": payload_members,
                }
                continue
            member = f"non_tensor_batch.{name}"
            buffers[member] = value
            field_updates[name] = StructuredFieldLocation(
                stage, member, "non_tensor_batch"
            )
        if not buffers:
            if ref is not None:
                merged_meta_info = dict(ref.meta_info)
                merged_meta_info.update(meta_info)
                return MooncakeDataProtoRef(
                    batch_size=ref.batch_size,
                    stage_refs=dict(ref.stage_refs),
                    field_index=dict(ref.field_index),
                    meta_info=merged_meta_info,
                    namespace=ref.namespace,
                    partition=ref.partition,
                    global_indexes=ref.global_indexes,
                    encoded_non_tensor=dict(ref.encoded_non_tensor),
                    _storage_group_id=ref._storage_group_id,
                )
            group_id = self._new_storage_group_id(config)
            return MooncakeDataProtoRef(
                batch_size=batch_size,
                stage_refs={},
                field_index={},
                meta_info=dict(meta_info),
                namespace=namespace,
                partition=partition,
                encoded_non_tensor={},
                _storage_group_id=group_id,
            )
        duplicates = (
            sorted(set(ref.field_index) & set(field_updates)) if ref is not None else []
        )
        if duplicates and not overwrite:
            raise ValueError(f"DataProto fields already exist: {duplicates}")
        if ref is not None and overwrite:
            dangling = [
                name
                for name, location in ref.field_index.items()
                if location.stage == stage and name not in field_updates
            ]
            if dangling:
                raise ValueError(
                    f"DataProto overwrite for stage {stage!r} must include existing fields: {sorted(dangling)}"
                )
        if ref is None:
            group_id = self._new_storage_group_id(config)
            effective_config = (
                config if group_id is None else _config_with_group_id(config, group_id)
            )
        else:
            group_id = ref._storage_group_id
            effective_config = (
                config if group_id is None else _config_with_group_id(config, group_id)
            )
        payload = StructuredObjectPayload(
            metadata={
                "layout": "dataproto_stage",
                "dataproto": {
                    "version": 1,
                    "namespace": namespace,
                    "partition": partition,
                    "stage": stage,
                    "batch_size": batch_size,
                },
            },
            buffers=buffers,
            field_schemas={
                f"batch.{name}": schema
                for name in batch
                if (schema := _schema_for_section(field_schemas, name, "batch"))
                is not None
                and schema.direct_alignment is not None
            },
        )
        existing_stage_ref = ref.stage_refs.get(stage) if ref is not None else None
        if existing_stage_ref is not None and not overwrite:
            stage_ref = self._append_dataproto_stage_manifest(
                existing_stage_ref,
                payload,
                partition=partition,
                chunk_bytes=chunk_bytes,
                policy=policy,
                config=effective_config,
            )
        else:
            stage_ref = self.put_structured_object(
                payload,
                partition=partition,
                chunk_bytes=chunk_bytes,
                policy=policy,
                config=effective_config,
            )
            if (
                existing_stage_ref is not None
                and overwrite
                and existing_stage_ref.manifest_key != stage_ref.manifest_key
            ):
                self.remove_bundle(existing_stage_ref)
        if ref is None:
            stage_refs = {stage: stage_ref}
            field_index = dict(field_updates)
            merged_meta_info = dict(meta_info)
            encoded_non_tensor = dict(encoded_updates)
        else:
            stage_refs = dict(ref.stage_refs)
            stage_refs[stage] = stage_ref
            field_index = dict(ref.field_index)
            field_index.update(field_updates)
            merged_meta_info = dict(ref.meta_info)
            merged_meta_info.update(meta_info)
            encoded_non_tensor = dict(ref.encoded_non_tensor)
            for name in field_updates:
                encoded_non_tensor.pop(name, None)
            encoded_non_tensor.update(encoded_updates)
        return MooncakeDataProtoRef(
            batch_size=batch_size,
            stage_refs=stage_refs,
            field_index=field_index,
            meta_info=merged_meta_info,
            namespace=namespace,
            partition=partition,
            global_indexes=None if ref is None else ref.global_indexes,
            encoded_non_tensor=encoded_non_tensor,
            _storage_group_id=group_id,
        )


def _copy_transfer_policy(policy: BundleTransferPolicy) -> BundleTransferPolicy:
    if policy.copy_mode == "copy":
        return policy
    return BundleTransferPolicy(
        max_inflight_put=policy.max_inflight_put,
        put_mode=policy.put_mode,
        copy_mode="copy",
    )


def _dataproto_manifest_view(
    transfer: MooncakeBundleTransfer, ref: MooncakeDataProtoRef
) -> dict[str, Any]:
    stage_manifests = {
        stage: transfer._bundle_store.resolve_manifest(stage_ref)
        for stage, stage_ref in ref.stage_refs.items()
    }
    stage_metadata = {
        stage: _decode_structured_metadata(
            transfer._bundle_store.read_payload(stage_manifest["meta"])
        )
        for stage, stage_manifest in stage_manifests.items()
    }
    fields: dict[str, dict[str, Any]] = {}
    for name, location in ref.field_index.items():
        metadata = stage_metadata[location.stage]
        field_specs = _structured_field_specs(metadata)
        member_spec = dict(field_specs.get(location.member, {"encoding": "bytes"}))
        encoded = ref.encoded_non_tensor.get(name)
        if encoded is not None:
            member_spec = {
                "encoding": "structured_non_tensor",
                "codec": encoded["codec"],
                "metadata": encoded.get("metadata"),
                "payload_members": dict(encoded["payload_members"]),
                "payload_specs": {
                    payload_name: dict(field_specs.get(member, {"encoding": "bytes"}))
                    for payload_name, member in encoded["payload_members"].items()
                },
            }
        fields[name] = {
            "section": location.section,
            "stage": location.stage,
            "member": location.member,
            "spec": member_spec,
        }
    return {
        "namespace": ref.namespace,
        "partition": ref.partition,
        "batch_size": ref.batch_size,
        "batch_fields": {
            name: info for name, info in fields.items() if info["section"] == "batch"
        },
        "non_tensor_fields": {
            name: info
            for name, info in fields.items()
            if info["section"] == "non_tensor_batch"
        },
        "meta_info_keys": list(ref.meta_info),
        "stages": {
            stage: {
                "manifest_key": stage_ref.manifest_key,
                "dataproto": stage_metadata[stage].get("dataproto", {}),
            }
            for stage, stage_ref in ref.stage_refs.items()
        },
    }


def _flat_dict_to_envelope(
    data: Mapping[str, Any],
    field_schemas: Optional[Mapping[str, FieldSchema]] = None,
) -> dict[str, Any]:
    if not isinstance(data, Mapping):
        raise TypeError("flat dict payload must be a mapping")
    if not field_schemas:
        field_schemas = {}
    schema_row_count = _flat_dict_schema_row_count(data, field_schemas)
    row_count = schema_row_count
    if row_count == 0:
        schema_meta_fields = {
            name
            for name, schema in field_schemas.items()
            if name in data and _schema_section(name, schema) == "meta_info"
        }
        row_count = _flat_dict_auto_row_count(data, exclude=schema_meta_fields)
    batch: dict[str, Any] = {}
    non_tensor_batch: dict[str, Any] = {}
    meta_info: dict[str, Any] = {}
    for key, value in data.items():
        schema = field_schemas.get(key)
        section = None if schema is None else _schema_section(key, schema)
        if section is None:
            if _is_row_aligned_dense_field(value, row_count):
                batch[key] = value
            elif (
                schema_row_count == 0
                and _is_non_string_sequence(value)
                and len(value) == row_count
            ):
                non_tensor_batch[key] = _coerce_flat_dict_non_tensor_field(
                    key, value, row_count, schema
                )
            else:
                meta_info[key] = value
            continue
        if section == "batch":
            batch[key] = value
        elif section == "non_tensor_batch":
            non_tensor_batch[key] = _coerce_flat_dict_non_tensor_field(
                key, value, row_count, schema
            )
        else:
            meta_info[key] = value
    return {
        "batch": batch,
        "non_tensor_batch": non_tensor_batch,
        "meta_info": meta_info,
    }


def _flat_dict_schema_row_count(
    data: Mapping[str, Any], field_schemas: Mapping[str, FieldSchema]
) -> int:
    sizes = {
        _field_len(name, data[name])
        for name, schema in field_schemas.items()
        if name in data
        and _schema_section(name, schema) in {"batch", "non_tensor_batch"}
    }
    if not sizes:
        return 0
    if len(sizes) != 1:
        raise ValueError(
            f"flat dict fields have inconsistent batch sizes: {sorted(sizes)}"
        )
    return sizes.pop()


def _field_len(name: str, value: Any) -> int:
    try:
        return len(value)
    except TypeError as error:
        raise ValueError(
            f"flat dict row-aligned field {name!r} must be sized"
        ) from error


def _flat_dict_auto_row_count(
    data: Mapping[str, Any], exclude: set[str] | frozenset[str] = frozenset()
) -> int:
    dense_sizes = {
        len(value)
        for key, value in data.items()
        if key not in exclude
        and (
            (_torch is not None and isinstance(value, _torch.Tensor) and value.ndim > 0)
            or (
                isinstance(value, np.ndarray)
                and value.dtype != object
                and value.ndim > 0
            )
        )
    }
    if len(dense_sizes) > 1:
        raise ValueError(
            f"flat dict dense fields have ambiguous batch sizes: {sorted(dense_sizes)}"
        )
    if dense_sizes:
        return dense_sizes.pop()

    sizes = {
        len(value)
        for key, value in data.items()
        if key not in exclude
        and (
            (isinstance(value, np.ndarray) and value.ndim > 0)
            or _is_non_string_sequence(value)
        )
    }
    if not sizes:
        return 0
    if len(sizes) != 1:
        raise ValueError(
            f"flat dict fields have ambiguous batch sizes: {sorted(sizes)}; "
            "pass FieldSchema metadata['section'] for list-valued metadata fields"
        )
    return sizes.pop()


def _coerce_flat_dict_non_tensor_field(
    name: str, value: Any, row_count: int, schema: Optional[FieldSchema] = None
) -> Any:
    if isinstance(value, np.ndarray):
        if len(value) != row_count:
            raise ValueError(
                f"flat dict non_tensor_batch field {name!r} has batch size {len(value)}, expected {row_count}"
            )
        schema_dtype = _schema_ndarray_dtype(schema) if schema is not None else None
        if (
            schema is not None
            and schema.codec == "ndarray"
            and schema_dtype is not None
            and (value.dtype != object or all(item is not None for item in value))
        ):
            return np.asarray(value, dtype=schema_dtype)
        return value
    if _is_non_string_sequence(value):
        if len(value) != row_count:
            raise ValueError(
                f"flat dict non_tensor_batch field {name!r} has batch size {len(value)}, expected {row_count}"
            )
        array = np.empty(row_count, dtype=object)
        array[:] = list(value)
        return array
    raise TypeError(
        f"flat dict non_tensor_batch field {name!r} must be an ndarray or non-string sequence"
    )


def _is_non_string_sequence(value: Any) -> bool:
    return isinstance(value, Sequence) and not isinstance(
        value, (str, bytes, bytearray)
    )


def _is_row_aligned_dense_field(value: Any, row_count: int) -> bool:
    if row_count == 0:
        return False
    if _torch is not None and isinstance(value, _torch.Tensor):
        return value.shape[:1] == (row_count,)
    return (
        isinstance(value, np.ndarray)
        and value.dtype != object
        and value.shape[:1] == (row_count,)
    )


def _envelope_to_flat_dict(data: Mapping[str, Any]) -> dict[str, Any]:
    meta_info = _mapping_to_dict(data.get("meta_info"))
    batch = _mapping_to_dict(data.get("batch"))
    non_tensor_batch = _mapping_to_dict(data.get("non_tensor_batch"))
    overlap = (
        (set(meta_info) & set(batch))
        | (set(meta_info) & set(non_tensor_batch))
        | (set(batch) & set(non_tensor_batch))
    )
    if overlap:
        raise ValueError(
            f"Duplicate keys found across DataProto sections: {sorted(overlap)}"
        )

    result = dict(meta_info)
    result.update(batch)
    for name, value in non_tensor_batch.items():
        result[name] = (
            value.tolist()
            if isinstance(value, np.ndarray) and value.dtype == object
            else value
        )
    return result


def _build_dataproto_like_result(
    batch: dict[str, Any],
    non_tensor_batch: dict[str, Any],
    meta_info: dict[str, Any],
    data_cls: Optional[Any],
) -> Any:
    payload = {
        "batch": batch,
        "non_tensor_batch": non_tensor_batch,
        "meta_info": meta_info,
    }
    if data_cls is None or data_cls is dict:
        return payload
    from_dict = getattr(data_cls, "from_dict", None)
    try:
        if callable(from_dict):
            return from_dict(batch, non_tensor_batch, meta_info=meta_info)
        return data_cls(
            batch=batch, non_tensor_batch=non_tensor_batch, meta_info=meta_info
        )
    except TypeError as error:
        raise TypeError(
            f"{getattr(data_cls, '__name__', data_cls)!r} cannot be constructed from "
            "batch, non_tensor_batch, and meta_info"
        ) from error


def _dataproto_result_batch_mapping(result: Any) -> MutableMapping[str, Any]:
    """Return the mutable batch mapping of a constructed DataProto result."""
    if isinstance(result, Mapping):
        batch = result.get("batch")
    else:
        batch = getattr(result, "batch", None)
    if not isinstance(batch, MutableMapping):
        raise TypeError(
            "DataProto result batch must be mutable when using destinations"
        )
    return batch


def _split_dataproto_like(
    data: Any,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    if isinstance(data, Mapping):
        if _is_dataproto_envelope_mapping(data):
            return (
                _mapping_to_dict(data.get("batch")),
                _mapping_to_dict(data.get("non_tensor_batch")),
                _mapping_to_dict(data.get("meta_info")),
            )
        return dict(data), {}, {}
    batch = _mapping_to_dict(getattr(data, "batch", None))
    non_tensor_batch = _mapping_to_dict(getattr(data, "non_tensor_batch", None))
    meta_info = _mapping_to_dict(getattr(data, "meta_info", None))
    return batch, non_tensor_batch, meta_info


def _is_dataproto_envelope_mapping(data: Mapping[str, Any]) -> bool:
    envelope_keys = {"batch", "non_tensor_batch", "meta_info"}
    if not data or not set(data).issubset(envelope_keys):
        return False
    return all(_is_mapping_like_or_none(value) for value in data.values())


def _is_mapping_like_or_none(value: Any) -> bool:
    return (
        value is None
        or isinstance(value, Mapping)
        or callable(getattr(value, "items", None))
    )


def _mapping_to_dict(value: Any) -> dict[str, Any]:
    if value is None:
        return {}
    if isinstance(value, Mapping):
        return dict(value)
    items = getattr(value, "items", None)
    if callable(items):
        return dict(items())
    raise TypeError(f"expected mapping-like value, got {type(value).__name__}")


def _dataproto_batch_size(
    batch: Mapping[str, Any], non_tensor_batch: Mapping[str, Any]
) -> int:
    sizes = {
        len(value) for values in (batch, non_tensor_batch) for value in values.values()
    }
    if not sizes:
        return 0
    if len(sizes) != 1:
        raise ValueError(
            f"DataProto fields have inconsistent batch sizes: {sorted(sizes)}"
        )
    return sizes.pop()


def _resolve_dataproto_field_selection(
    ref: MooncakeDataProtoRef,
    fields: Optional[Sequence[str]],
    batch_fields: Optional[Sequence[str]],
    non_tensor_fields: Optional[Sequence[str]],
) -> tuple[list[str], list[str]]:
    if fields is not None and (
        batch_fields is not None or non_tensor_fields is not None
    ):
        raise ValueError(
            "fields cannot be combined with batch_fields or non_tensor_fields"
        )
    if fields is not None:
        requested = list(fields)
        _validate_dataproto_fields_exist(ref, requested)
        return (
            [name for name in requested if ref.field_index[name].section == "batch"],
            [
                name
                for name in requested
                if ref.field_index[name].section == "non_tensor_batch"
            ],
        )
    if batch_fields is None and non_tensor_fields is None:
        batch_names = [
            name
            for name, location in ref.field_index.items()
            if location.section == "batch"
        ]
        non_tensor_names = [
            name
            for name, location in ref.field_index.items()
            if location.section == "non_tensor_batch"
        ]
    else:
        batch_names = [] if batch_fields is None else list(batch_fields)
        non_tensor_names = [] if non_tensor_fields is None else list(non_tensor_fields)
    _validate_dataproto_fields_exist(ref, [*batch_names, *non_tensor_names])
    return batch_names, non_tensor_names


def _validate_dataproto_fields_exist(
    ref: MooncakeDataProtoRef, names: Sequence[str]
) -> None:
    missing = [name for name in names if name not in ref.field_index]
    if missing:
        raise KeyError(f"unknown DataProto fields: {missing}")


def _coerce_dataproto_row_selection(
    rows: slice | StructuredMemberSlice | Sequence[int] | None, total_rows: int
) -> _DataProtoRowSelection | None:
    if rows is None:
        return None
    if isinstance(rows, StructuredMemberSlice):
        if rows.axis != 0:
            raise ValueError("DataProto row slicing currently supports axis=0 only")
        _normalized_member_slice(rows, total_rows)
        return _DataProtoRowSelection(
            count=_slice_length(rows, total_rows), member_slice=rows
        )
    if isinstance(rows, slice):
        start, end, step = rows.indices(total_rows)
        if step <= 0:
            raise ValueError("DataProto row slicing step must be positive")
        member_slice = StructuredMemberSlice(axis=0, start=start, end=end, step=step)
        return _DataProtoRowSelection(
            count=_slice_length(member_slice, total_rows), member_slice=member_slice
        )
    if isinstance(rows, Sequence) and not isinstance(rows, (str, bytes, bytearray)):
        indices = tuple(
            _normalize_dataproto_row_index(index, total_rows) for index in rows
        )
        return _DataProtoRowSelection(count=len(indices), indices=indices)
    raise TypeError(
        "DataProto rows must be a slice, StructuredMemberSlice, or row index sequence"
    )


def _normalize_dataproto_row_index(index: Any, total_rows: int) -> int:
    if not isinstance(index, (int, np.integer)):
        raise TypeError("DataProto row indices must be integers")
    normalized = int(index)
    if normalized < 0:
        normalized += total_rows
    if normalized < 0 or normalized >= total_rows:
        raise IndexError(
            f"DataProto row index {index} out of range for {total_rows} rows"
        )
    return normalized


def _slice_length(member_slice: StructuredMemberSlice, total_rows: int) -> int:
    start, end, step = _normalized_member_slice(member_slice, total_rows)
    if start >= end:
        return 0
    return 1 + (end - 1 - start) // step


def _select_mapping(
    value: Mapping[str, Any], keys: Optional[Sequence[str]]
) -> dict[str, Any]:
    if keys is None:
        return dict(value)
    return {key: value[key] for key in keys if key in value}


_DATAPROTO_SCHEMA_SECTIONS = frozenset({"batch", "non_tensor_batch", "meta_info"})
_RAGGED_TENSOR_PAYLOAD_NAMES = frozenset(
    {"data", "offsets", "shapes", "ndims", "nulls"}
)


def _schema_section(name: str, schema: FieldSchema) -> str | None:
    section = schema.metadata.get("section")
    if section is None:
        return None
    if section not in _DATAPROTO_SCHEMA_SECTIONS:
        raise ValueError(
            f"FieldSchema for {name!r} metadata['section'] must be one of "
            f"{sorted(_DATAPROTO_SCHEMA_SECTIONS)}"
        )
    return section


def _schema_for_section(
    field_schemas: Optional[Mapping[str, FieldSchema]],
    name: str,
    section: str,
) -> FieldSchema | None:
    if not field_schemas:
        return None
    schema = field_schemas.get(name)
    if schema is None:
        return None
    declared = _schema_section(name, schema)
    return schema if declared is None or declared == section else None


def _schema_ndarray_dtype(
    schema: FieldSchema, *, required: bool = False
) -> np.dtype[Any] | None:
    dtype_name = schema.metadata.get("dtype")
    if dtype_name is None:
        if required:
            raise ValueError("FieldSchema metadata['dtype'] is required")
        return None
    try:
        dtype = np.dtype(dtype_name)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"invalid FieldSchema metadata['dtype']: {dtype_name!r}"
        ) from exc
    if dtype.kind not in "biufc":
        raise ValueError(
            f"FieldSchema metadata['dtype'] must be numeric or bool, got {dtype}"
        )
    return dtype


def _validate_dataproto_schema_sections(
    batch: Mapping[str, Any],
    non_tensor_batch: Mapping[str, Any],
    meta_info: Mapping[str, Any],
    field_schemas: Optional[Mapping[str, FieldSchema]],
) -> None:
    if not field_schemas:
        return
    sections = {
        "batch": batch,
        "non_tensor_batch": non_tensor_batch,
        "meta_info": meta_info,
    }
    actual_sections: dict[str, set[str]] = {}
    for section, fields in sections.items():
        for name in fields:
            actual_sections.setdefault(name, set()).add(section)
    for name, schema in field_schemas.items():
        if (
            schema.direct_alignment is not None
            and name in actual_sections
            and actual_sections[name] != {"batch"}
        ):
            raise ValueError(
                "direct_alignment requires a dense tensor in the batch section"
            )
        declared = _schema_section(name, schema)
        if declared is None:
            continue
        actual = actual_sections.get(name)
        if not actual or declared in actual:
            continue
        actual_text = ", ".join(repr(section) for section in sorted(actual))
        raise ValueError(
            f"FieldSchema for {name!r} declares section {declared!r}, "
            f"but data contains it in {actual_text}"
        )


def _coerce_schema_non_tensor_value(name: str, value: Any) -> np.ndarray:
    if isinstance(value, np.ndarray):
        return value
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        result = np.empty(len(value), dtype=object)
        result[:] = list(value)
        return result
    raise TypeError(
        f"non_tensor_batch field {name!r} with FieldSchema must be an ndarray or non-string sequence"
    )


def _validate_schema_nullable(
    path: str, value: np.ndarray, schema: FieldSchema
) -> None:
    if not schema.nullable and any(item is None for item in value):
        raise ValueError(f"FieldSchema for {path!r} is not nullable")


def _should_encode_non_tensor_field(value: Any) -> bool:
    return isinstance(value, np.ndarray) and value.dtype == object


def _encode_structured_non_tensor_field(
    path: str, value: np.ndarray
) -> _EncodedStructuredLeaf:
    values = list(value)
    leaves: list[_InferredLeaf] = []
    nodes: list[_InferredNode] = []
    infer_structure(path, values, leaves, nodes)
    if nodes and _should_encode_recursive_structure(leaves):
        return _encode_recursive_structured_non_tensor_field(
            path, values, leaves, nodes
        )
    decision = _choose_leaf_codec(values)
    return _encode_structured_leaf(values, decision)


def _encode_with_schema(
    path: str, value: np.ndarray, schema: FieldSchema
) -> "_EncodedStructuredLeaf":
    """Encode a non_tensor_batch field using an explicit schema (no inference)."""
    values = list(value)
    _validate_schema_nullable(path, values, schema)
    codec = schema.codec
    if codec == "auto":
        return _encode_with_fallback(path, value)
    if codec == "ragged_tensor_dict":
        return _encode_ragged_tensor_dict_values(values, schema)
    if codec == "ragged_tensor":
        payload, metadata = _encode_ragged_tensor_values(values)
    elif codec == "typed_ragged":
        payload, metadata = _encode_typed_ragged_values(
            values, dtype_hint=_schema_ndarray_dtype(schema)
        )
    elif codec == "ndarray":
        dtype = _schema_ndarray_dtype(schema)
        if dtype is None:
            return _encode_with_fallback(path, value)
        decision = _CodecDecision(
            True, "ndarray", "schema", "numeric scalar", {"dtype": str(dtype)}
        )
        payload, metadata = _encode_numeric_scalar_values(values, decision)
    elif codec in ("bytes_ragged", "media_bytes"):
        payload, metadata = _encode_bytes_like_values(values)
    elif codec == "media_list_ragged":
        payload, metadata = _encode_media_list_values(values)
    elif codec == "utf8_ragged":
        payload, metadata = _encode_bytes_like_values(
            [None if v is None else v.encode("utf-8") for v in values]
        )
    elif codec == "msgpack_ragged":
        payload, metadata = _encode_msgpack_ragged_values(path, values)
    elif codec == "json_ragged":
        payload, metadata = _encode_bytes_like_values(
            [
                None
                if v is None
                else json.dumps(v, ensure_ascii=False, separators=(",", ":")).encode(
                    "utf-8"
                )
                for v in values
            ]
        )
    else:
        raise ValueError(f"unsupported schema codec: {codec!r}")
    return _EncodedStructuredLeaf(
        codec=codec, rows=len(values), payload=payload, metadata=metadata
    )


def _should_encode_recursive_structure(leaves: Sequence[_InferredLeaf]) -> bool:
    return any(_should_encode_recursive_leaf(leaf) for leaf in leaves)


def _should_encode_recursive_leaf(leaf: _InferredLeaf) -> bool:
    codec = leaf.decision.codec
    if codec in {"ragged_tensor", "bytes_ragged", "media_bytes", "media_list_ragged"}:
        return True
    if codec == "typed_ragged":
        return any(isinstance(value, np.ndarray) for value in _non_null(leaf.values))
    return False


def _recursive_leaf_decision(
    values: list[Any], decision: _CodecDecision
) -> _CodecDecision:
    if decision.accepted:
        return decision
    if all(value is None or isinstance(value, _Missing) for value in values):
        return _CodecDecision(
            True,
            "json_ragged",
            "all rows are null or missing",
            "json",
        )
    return decision


def _encode_recursive_structured_non_tensor_field(
    path: str,
    values: list[Any],
    leaves: Sequence[_InferredLeaf],
    nodes: Sequence[_InferredNode],
) -> _EncodedStructuredLeaf:
    payload: dict[str, Any] = {}
    node_specs: list[dict[str, Any]] = []
    for node_id, node in enumerate(nodes):
        spec: dict[str, Any] = {
            "id": node_id,
            "path": node.path,
            "node_type": node.node_type,
            "children": list(node.children),
        }
        missing_payload_name = f"node.{node_id}.missing"
        payload[missing_payload_name] = np.asarray(
            [
                _lookup_structured_path(value, path, node.path) is MISSING
                for value in values
            ],
            dtype=np.bool_,
        )
        spec["missing_payload"] = missing_payload_name
        if node.row_mask is not None:
            payload_name = f"node.{node_id}.row_mask"
            payload[payload_name] = np.asarray(node.row_mask, dtype=np.bool_)
            spec["row_mask_payload"] = payload_name
        if node.lengths is not None:
            payload_name = f"node.{node_id}.lengths"
            payload[payload_name] = np.asarray(node.lengths, dtype=np.int64)
            spec["lengths_payload"] = payload_name
        node_specs.append(spec)

    leaf_specs: list[dict[str, Any]] = []
    for leaf_id, leaf in enumerate(leaves):
        missing = np.asarray(
            [isinstance(value, _Missing) for value in leaf.values], dtype=np.bool_
        )
        codec_values = [
            None if is_missing else value
            for is_missing, value in zip(missing, leaf.values)
        ]
        decision = _recursive_leaf_decision(leaf.values, leaf.decision)
        encoded = _encode_structured_leaf(codec_values, decision)
        leaf_payload_members: dict[str, str] = {}
        for payload_name, payload_value in encoded.payload.items():
            recursive_payload_name = f"leaf.{leaf_id}.{payload_name}"
            payload[recursive_payload_name] = payload_value
            leaf_payload_members[payload_name] = recursive_payload_name
        missing_payload_name = f"leaf.{leaf_id}.missing"
        payload[missing_payload_name] = missing
        leaf_payload_members["missing"] = missing_payload_name
        leaf_specs.append(
            {
                "id": leaf_id,
                "path": leaf.path,
                "codec": encoded.codec,
                "rows": encoded.rows,
                "metadata": encoded.metadata,
                "payload_members": leaf_payload_members,
            }
        )

    return _EncodedStructuredLeaf(
        codec="structured_recursive",
        rows=len(values),
        payload=payload,
        metadata={
            "schema_source": "inferred_from_runtime_values",
            "structure_version": 1,
            "root_path": path,
            "nodes": node_specs,
            "leaves": leaf_specs,
        },
    )


def _is_recursive_encoded_non_tensor(encoded: Mapping[str, Any]) -> bool:
    return encoded.get("codec") == "structured_recursive"


def _structured_path_tokens(path: str) -> list[Any]:
    tokens: list[Any] = []
    index = 0
    current: list[str] = []
    while index < len(path):
        char = path[index]
        if char == "\\" and index + 1 < len(path):
            current.append(path[index + 1])
            index += 2
            continue
        if char == ".":
            if current:
                tokens.append("".join(current))
                current = []
            index += 1
            continue
        if char == "[":
            if current:
                tokens.append("".join(current))
                current = []
            end = path.index("]", index)
            tokens.append(int(path[index + 1 : end]))
            index = end + 1
            continue
        current.append(char)
        index += 1
    if current:
        tokens.append("".join(current))
    return tokens


def _lookup_structured_path(value: Any, root_path: str, target_path: str) -> Any:
    suffix = target_path[len(root_path) :]
    if suffix.startswith("."):
        suffix = suffix[1:]
    if not suffix:
        return value
    current = value
    for token in _structured_path_tokens(suffix):
        if isinstance(current, _Missing):
            return MISSING
        if isinstance(token, str):
            if not isinstance(current, dict) or token not in current:
                return MISSING
            current = current[token]
        else:
            if not isinstance(current, (list, tuple)) or token >= len(current):
                return MISSING
            current = current[token]
    return current


def _encode_structured_leaf(
    values: list[Any], decision: _CodecDecision
) -> _EncodedStructuredLeaf:
    if not decision.accepted:
        raise ValueError(f"unsupported structured non-tensor field: {decision.reason}")
    codec = decision.codec
    if codec == "ragged_tensor":
        payload, metadata = _encode_ragged_tensor_values(values)
    elif codec == "typed_ragged":
        payload, metadata = _encode_typed_ragged_values(values)
    elif codec == "media_list_ragged":
        payload, metadata = _encode_media_list_values(values)
    elif codec == "ndarray":
        payload, metadata = _encode_numeric_scalar_values(values, decision)
    elif codec == "bytes_ragged":
        payload, metadata = _encode_bytes_like_values(values)
    elif codec == "media_bytes":
        payload, metadata = _encode_bytes_like_values(values)
    elif codec == "utf8_ragged":
        payload, metadata = _encode_bytes_like_values(
            [None if value is None else value.encode("utf-8") for value in values]
        )
    elif codec == "msgpack_ragged":
        payload, metadata = _encode_bytes_like_values(
            [
                None
                if value is None
                else _msgpack.packb(value, use_bin_type=True, strict_types=True)
                for value in values
            ]
        )
    elif codec == "json_ragged":
        payload, metadata = _encode_bytes_like_values(
            [
                None
                if value is None
                else json.dumps(
                    value, ensure_ascii=False, separators=(",", ":")
                ).encode("utf-8")
                for value in values
            ]
        )
    else:
        raise ValueError(f"unsupported structured non-tensor codec: {codec}")
    metadata.update(
        {
            "schema_source": "inferred_from_runtime_values"
            if decision.accepted
            else "fallback",
            "decision_reason": decision.reason,
            "normalized_type": decision.normalized_type,
            **decision.metadata,
        }
    )
    return _EncodedStructuredLeaf(
        codec=codec, rows=len(values), payload=payload, metadata=metadata
    )


def _decode_structured_non_tensor_encoded(
    encoded: Mapping[str, Any],
    payload: dict[str, Any],
    rows: int,
    metadata: Optional[Mapping[str, Any]] = None,
) -> list[Any]:
    codec = encoded.get("codec")
    if codec == "ragged_tensor_dict":
        return _decode_ragged_tensor_dict_values(
            payload, rows, metadata or encoded.get("metadata", {})
        )
    if encoded.get("codec") == "structured_recursive":
        if metadata is not None:
            encoded = {**encoded, "metadata": metadata}
        return _decode_structured_recursive_field(encoded, payload, rows)
    return _decode_structured_leaf(encoded["codec"], payload, rows, metadata)


def _copy_recursive_metadata_for_leaf_updates(
    metadata: Mapping[str, Any],
) -> dict[str, Any]:
    copied = dict(metadata)
    copied["leaves"] = [dict(leaf) for leaf in metadata.get("leaves", [])]
    return copied


def _decode_structured_recursive_field(
    encoded: Mapping[str, Any], payload: dict[str, Any], rows: int
) -> list[Any]:
    metadata = encoded.get("metadata") or {}
    leaf_values: dict[str, list[Any]] = {}
    for leaf in metadata.get("leaves", []):
        leaf_payload_members = leaf["payload_members"]
        leaf_payload = {
            name: payload[global_name]
            for name, global_name in leaf_payload_members.items()
            if name != "missing"
        }
        values = _decode_structured_leaf(
            leaf["codec"], leaf_payload, rows, leaf.get("metadata")
        )
        missing = payload[leaf_payload_members["missing"]]
        leaf_values[leaf["path"]] = [
            MISSING if bool(missing[row]) else values[row] for row in range(rows)
        ]
    return _reconstruct_structured_rows(metadata, payload, leaf_values, rows)


def _child_path(node: Mapping[str, Any], child: Any) -> str:
    if node["node_type"] == "dict":
        return f"{node['path']}.{_escape_key(str(child))}"
    return f"{node['path']}[{int(child)}]"


def _path_depth(path: str) -> int:
    return path.count(".") + path.count("[")


def _reconstruct_structured_rows(
    metadata: Mapping[str, Any],
    payload: Mapping[str, Any],
    leaf_values: Mapping[str, list[Any]],
    rows: int,
) -> list[Any]:
    values_by_path: dict[str, list[Any]] = dict(leaf_values)
    nodes = sorted(
        metadata.get("nodes", []),
        key=lambda node: _path_depth(node["path"]),
        reverse=True,
    )
    for node in nodes:
        missing_payload = node.get("missing_payload")
        missing = payload[missing_payload] if missing_payload is not None else None
        row_mask_payload = node.get("row_mask_payload")
        row_mask = payload[row_mask_payload] if row_mask_payload is not None else None
        lengths_payload = node.get("lengths_payload")
        lengths = payload[lengths_payload] if lengths_payload is not None else None
        node_values = []
        for row in range(rows):
            if missing is not None and bool(missing[row]):
                node_values.append(MISSING)
                continue
            if row_mask is not None and not bool(row_mask[row]):
                node_values.append(None)
                continue
            if node["node_type"] == "dict":
                item = {}
                for child in node["children"]:
                    child_values = values_by_path[_child_path(node, child)]
                    child_value = child_values[row]
                    if not isinstance(child_value, _Missing):
                        item[child] = child_value
                node_values.append(item)
                continue
            length = int(lengths[row]) if lengths is not None else len(node["children"])
            item = [None] * length
            for child in node["children"]:
                index = int(child)
                if index >= length:
                    continue
                child_values = values_by_path[_child_path(node, child)]
                child_value = child_values[row]
                if not isinstance(child_value, _Missing):
                    item[index] = child_value
            node_values.append(item)
        values_by_path[node["path"]] = node_values
    return values_by_path[metadata["root_path"]]


def _decode_structured_leaf(
    codec: str,
    payload: dict[str, Any],
    rows: int,
    metadata: Optional[Mapping[str, Any]] = None,
) -> list[Any]:
    if codec == "ragged_tensor":
        return _decode_ragged_tensor_values(payload, rows, metadata)
    if codec == "typed_ragged":
        return _decode_typed_ragged_values(payload, rows, metadata)
    if codec == "media_list_ragged":
        return _decode_media_list_values(payload, rows, metadata)
    if codec == "ndarray":
        return _decode_numeric_scalar_values(payload)
    if codec == "media_bytes":
        return _decode_bytes_like_values(payload, rows, metadata)
    if codec == "bytes_ragged":
        return _decode_bytes_like_values(payload, rows)
    if codec == "utf8_ragged":
        return [
            None if value is None else value.decode("utf-8")
            for value in _decode_bytes_like_values(payload, rows)
        ]
    if codec == "msgpack_ragged":
        return _decode_msgpack_ragged_values(payload, rows)
    if codec == "json_ragged":
        return [
            None if value is None else json.loads(value)
            for value in _decode_bytes_like_values(payload, rows)
        ]
    raise ValueError(f"unknown structured non-tensor codec: {codec}")


def _encode_ragged_tensor_values(
    values: list[Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    if _torch is None:
        raise RuntimeError("torch is required to encode ragged tensor fields")
    # Determine torch dtype and convert all values to numpy arrays.
    torch_dtype = None
    converted: list[Any] = []
    for value in values:
        if value is None:
            converted.append(None)
            continue
        if isinstance(value, np.ndarray):
            if value.dtype == object:
                raise ValueError("ragged tensor codec requires numeric ndarray values")
            if not value.flags.writeable:
                value = value.copy()
            tensor = _torch.as_tensor(value)
        else:
            tensor = value.detach()
        if tensor.device.type != "cpu" or not tensor.is_contiguous():
            tensor = tensor.cpu().contiguous()
        if tensor.dtype == _torch.bfloat16:
            raise ValueError("ragged tensor codec does not support torch.bfloat16")
        torch_dtype = tensor.dtype if torch_dtype is None else torch_dtype
        if tensor.dtype != torch_dtype:
            raise ValueError(f"mixed tensor dtype: {torch_dtype} vs {tensor.dtype}")
        converted.append(tensor.numpy())
    data_dtype = torch_dtype or _parse_torch_dtype(_RAGGED_TENSOR_DEFAULT_DTYPE)
    np_dtype = np.dtype(_torch_dtype_to_numpy(str(data_dtype)))
    payload, meta = _encode_typed_ragged_values(converted, np_dtype)
    meta["dtype"] = str(data_dtype)
    return payload, meta


def _decode_ragged_tensor_values(
    payload: dict[str, Any], rows: int, metadata: Optional[Mapping[str, Any]] = None
) -> list[Any]:
    if _torch is None:
        raise RuntimeError("torch is required to decode ragged tensor fields")
    # Metadata stores torch dtype strings (e.g. "torch.int64"); convert to numpy
    # dtype so _decode_typed_ragged_values can parse it.
    dtype_str = (metadata or {}).get("dtype", _RAGGED_TENSOR_DEFAULT_DTYPE)
    np_dtype = _torch_dtype_to_numpy(dtype_str)
    patched_meta = dict(metadata) if metadata else {}
    patched_meta["dtype"] = str(np_dtype)
    np_values = _decode_typed_ragged_values(payload, rows, patched_meta)
    torch_dtype = _parse_torch_dtype(dtype_str)
    result: list[Any] = []
    for v in np_values:
        if v is None:
            result.append(None)
        elif isinstance(v, np.ndarray):
            result.append(_torch.from_numpy(v).to(torch_dtype))
        else:
            result.append(_torch.as_tensor(v, dtype=torch_dtype))
    return result


def _normalize_ragged_tensor_dict_keys(keys: Any) -> list[str]:
    if isinstance(keys, Mapping):
        iterable = keys.keys()
    else:
        iterable = keys
    normalized: list[str] = []
    seen: set[str] = set()
    for key in iterable:
        if not isinstance(key, str):
            raise TypeError("ragged_tensor_dict keys must be strings")
        if not key:
            raise ValueError("ragged_tensor_dict keys must not be empty")
        if any(separator in key for separator in (".", "/", "\\")):
            raise ValueError(
                "ragged_tensor_dict keys must not contain '.', '/', or '\\'"
            )
        if key in seen:
            raise ValueError(f"ragged_tensor_dict keys contain duplicate key {key!r}")
        seen.add(key)
        normalized.append(key)
    return normalized


def _ragged_tensor_dict_payload_items(
    payload: Mapping[str, Any], key: str, *, kind: str
) -> dict[str, Any]:
    prefix = f"{key}."
    items = {
        name[len(prefix) :]: value
        for name, value in payload.items()
        if name.startswith(prefix)
    }
    missing = sorted(_RAGGED_TENSOR_PAYLOAD_NAMES - set(items))
    if missing:
        raise ValueError(
            f"ragged_tensor_dict {kind} for key {key!r} is missing payloads: {missing}"
        )
    return items


def _encode_ragged_tensor_dict_values(
    values: list[Any],
    schema: FieldSchema,
) -> "_EncodedStructuredLeaf":
    """Encode list[dict[str, Tensor] | None] directly without inference.

    Each dict key's tensors are encoded as a separate ragged_tensor sub-payload,
    giving per-key zero-copy RDMA transfer and independent partial-read access.
    """
    rows = len(values)
    null_mask = np.asarray([v is None for v in values], dtype=np.bool_)

    schema_keys = schema.metadata.get("keys")
    keys = (
        None if schema_keys is None else _normalize_ragged_tensor_dict_keys(schema_keys)
    )
    declared_keys = None if keys is None else set(keys)
    inferred_keys: set[str] = set()
    for row, item in enumerate(values):
        if item is None:
            continue
        if not isinstance(item, Mapping):
            raise TypeError(
                "ragged_tensor_dict rows must be mappings or None; "
                f"row {row} is {type(item).__name__}"
            )
        explicit_null_keys = sorted(key for key, value in item.items() if value is None)
        if explicit_null_keys:
            raise TypeError(
                "ragged_tensor_dict rows cannot contain explicit None tensor values; "
                f"row {row} has explicit None for {explicit_null_keys}"
            )
        row_keys = _normalize_ragged_tensor_dict_keys(item.keys())
        if declared_keys is None:
            inferred_keys.update(row_keys)
            continue
        extra_keys = sorted(set(row_keys) - declared_keys)
        if extra_keys:
            raise ValueError(
                "ragged_tensor_dict rows contain keys not declared in "
                f"FieldSchema metadata['keys']; row {row} has keys not declared: {extra_keys}"
            )
    if keys is None:
        keys = _normalize_ragged_tensor_dict_keys(sorted(inferred_keys))
    if keys and _torch is None:
        raise RuntimeError("torch is required to encode ragged_tensor_dict fields")

    payload: dict[str, Any] = {"null_mask": null_mask}
    key_codecs: dict[str, Any] = {}
    for key in keys:
        try:
            key_values = [None if v is None else v.get(key) for v in values]
            sub_payload, sub_metadata = _encode_ragged_tensor_values(key_values)
        except _ENCODING_FALLBACK_ERRORS as exc:
            raise ValueError(
                f"failed to encode ragged_tensor_dict key {key!r}"
            ) from exc
        for payload_name, payload_value in sub_payload.items():
            payload[f"{key}.{payload_name}"] = payload_value
        key_codecs[key] = sub_metadata

    return _EncodedStructuredLeaf(
        codec="ragged_tensor_dict",
        rows=rows,
        payload=payload,
        metadata={"keys": keys, "key_codecs": key_codecs},
    )


def _decode_ragged_tensor_dict_values(
    payload: dict[str, Any],
    rows: int,
    metadata: Mapping[str, Any],
) -> list[Any]:
    """Decode ragged_tensor_dict payload back to list[dict[str, Tensor] | None]."""
    null_mask = payload["null_mask"]
    if isinstance(null_mask, (bytes, bytearray)):
        null_mask = np.frombuffer(null_mask, dtype=np.bool_)
    keys = metadata.get("keys", [])

    key_values: dict[str, list[Any]] = {}
    for key in keys:
        prefix = f"{key}."
        sub_payload = {
            name[len(prefix) :]: payload[name]
            for name in payload
            if name.startswith(prefix)
        }
        sub_metadata = metadata.get("key_codecs", {}).get(key)
        key_values[key] = _decode_ragged_tensor_values(sub_payload, rows, sub_metadata)

    result: list[Any] = []
    for row in range(rows):
        if bool(null_mask[row]):
            result.append(None)
        else:
            d: dict[str, Any] = {}
            for key in keys:
                val = key_values[key][row]
                if val is not None:
                    d[key] = val
            result.append(d)
    return result


def _typed_ragged_row_dtypes(
    rows: list[Any], arrays: list[np.ndarray]
) -> list[np.dtype[Any]]:
    """Return the row dtypes that should take part in typed_ragged promotion.

    NumPy gives an empty Python list or tuple a float64 dtype even though it
    carries no element type, so such rows would promote integer rows to float64.
    They are ignored unless every row is empty.
    """
    dtypes = [
        array.dtype
        for row, array in zip(rows, arrays)
        if array.size or not isinstance(row, (list, tuple))
    ]
    return dtypes or [array.dtype for array in arrays]


def _encode_typed_ragged_values(
    values: list[Any], dtype_hint: np.dtype[Any] | None = None
) -> tuple[dict[str, Any], dict[str, Any]]:
    if dtype_hint is None:
        source_rows = [value for value in values if value is not None]
        source_arrays = [np.asarray(value) for value in source_rows]
        dtype = (
            np.result_type(*_typed_ragged_row_dtypes(source_rows, source_arrays))
            if source_arrays
            else np.dtype(_TYPED_RAGGED_DEFAULT_DTYPE)
        )
    else:
        dtype = np.dtype(dtype_hint)
    if dtype.hasobject:
        raise ValueError("typed_ragged codec requires non-object dtype")

    ndarray_encoded = _encode_typed_ragged_ndarray_rows(values, dtype)
    if ndarray_encoded is not None:
        return ndarray_encoded

    arrays = [
        np.asarray([], dtype=dtype)
        if value is None
        else _as_contiguous_array_preserve_ndim(value, dtype)
        for value in values
    ]
    max_ndim = max((array.ndim for array in arrays), default=0)
    offsets = np.zeros(len(arrays) + 1, dtype=np.int64)
    ndims = np.zeros(len(arrays), dtype=np.int16)
    shapes = np.zeros((len(arrays), max(max_ndim, 1)), dtype=np.int64)
    nulls = np.asarray([value is None for value in values], dtype=np.bool_)
    flat_arrays = []
    offset = 0
    for row, array in enumerate(arrays):
        flat = array.reshape(-1)
        flat_arrays.append(flat)
        offset += flat.size
        offsets[row + 1] = offset
        ndims[row] = array.ndim
        if array.ndim > 0:
            shapes[row, : array.ndim] = array.shape
    total_elems = int(offset)
    if flat_arrays:
        if _concat_arrays_into is not None:
            data = _DirectCopyPayload.from_flat_arrays(flat_arrays, dtype, total_elems)
        else:
            buffers = tuple(memoryview(flat.data).cast("B") for flat in flat_arrays)
            data = _MultiBufferPayload(
                buffers=buffers,
                owners=tuple(flat_arrays),
                dtype=np.dtype(dtype).str,
                shape=(total_elems,),
            )
    else:
        empty = np.empty(0, dtype=dtype)
        data = _MultiBufferPayload(
            buffers=(memoryview(empty.data).cast("B"),),
            owners=(empty,),
            dtype=np.dtype(dtype).str,
            shape=(0,),
        )
    ndarray_rows = [
        value is not None and isinstance(value, np.ndarray) for value in values
    ]
    if all(value is None or is_array for value, is_array in zip(values, ndarray_rows)):
        row_format = "ndarray"
    elif any(ndarray_rows):
        row_format = "mixed"
    else:
        row_format = "list"
    return (
        {
            "data": data,
            "offsets": offsets,
            "shapes": shapes,
            "ndims": ndims,
            "nulls": nulls,
        },
        {
            "dtype": str(dtype),
            "max_ndim": int(max_ndim),
            "shape_policy": "ragged",
            "row_format": row_format,
            "ndarray_rows": ndarray_rows if row_format == "mixed" else None,
        },
    )


def _decode_typed_ragged_values(
    payload: dict[str, Any], rows: int, metadata: Optional[Mapping[str, Any]] = None
) -> list[Any]:
    raw = payload["data"]
    dtype_str = (metadata or {}).get("dtype", _TYPED_RAGGED_DEFAULT_DTYPE)
    np_dtype = np.dtype(dtype_str)
    # data may arrive as torch.Tensor, bytes, or numpy (pool-backed or typed)
    if _torch is not None and isinstance(raw, _torch.Tensor):
        data = raw.numpy()
    elif isinstance(raw, (bytes, bytearray, memoryview)):
        data = np.frombuffer(raw, dtype=np_dtype)
    elif isinstance(raw, np.ndarray):
        data = raw if raw.dtype == np_dtype else np.frombuffer(raw, dtype=np_dtype)
    else:
        data = np.asarray(raw, dtype=np_dtype)
    offsets = payload["offsets"]
    shapes = payload["shapes"]
    ndims = payload["ndims"]
    nulls = payload["nulls"]
    metadata = metadata or {}
    row_format = metadata.get("row_format")
    if row_format == "ndarray" and metadata.get("physical_layout") == "contiguous_flat":
        fast_values = _decode_typed_ragged_ndarray_rows_fast(
            data, offsets, shapes, ndims, nulls, rows, metadata
        )
        if fast_values is not None:
            return fast_values

    ndarray_rows = metadata.get("ndarray_rows") or []
    values = []
    for row in range(rows):
        if bool(nulls[row]):
            values.append(None)
            continue
        begin = int(offsets[row])
        end = int(offsets[row + 1])
        ndim = int(ndims[row])
        shape = tuple(int(v) for v in shapes[row, :ndim].tolist())
        array = data[begin:end].reshape(shape)
        if row_format == "ndarray" or (
            row_format == "mixed" and bool(ndarray_rows[row])
        ):
            values.append(array)
        else:
            values.append(array.tolist())
    return values


def _encode_numeric_scalar_values(
    values: list[Any], decision: _CodecDecision
) -> tuple[dict[str, Any], dict[str, Any]]:
    dtype = np.dtype(decision.metadata["dtype"])
    nulls = np.asarray([value is None for value in values], dtype=np.bool_)
    fill_value = False if dtype == np.dtype(np.bool_) else 0
    data = np.asarray(
        [fill_value if value is None else value for value in values], dtype=dtype
    )
    return {"data": data, "nulls": nulls}, {
        "dtype": str(data.dtype),
        "shape": list(data.shape),
    }


def _decode_numeric_scalar_values(payload: dict[str, Any]) -> list[Any]:
    data = payload["data"]
    nulls = payload["nulls"]
    if not bool(nulls.any()):
        return data.tolist()
    values = data.astype(object)
    values[nulls] = None
    return values.tolist()


def _value_to_media_bytes(value: Any) -> tuple[bytes, str | None, dict[str, Any]]:
    if value is None:
        return b"", None, {"kind": "null"}
    if _is_bytes_like(value):
        return bytes(value), None, {"kind": "bytes"}
    if _is_pil_image(value):
        image = (
            value.convert(value.mode) if getattr(value, "readonly", False) else value
        )
        return (
            image.tobytes(),
            "image/raw",
            {
                "kind": "pil_raw",
                "mode": image.mode,
                "size": list(image.size),
                "format": getattr(value, "format", None),
            },
        )
    return bytes(value), None, {"kind": "bytes"}


def _encode_bytes_like_values(
    values: list[Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    offsets = [0]
    parts = []
    media_types = []
    encodings = []
    for value in values:
        data, media_type, encoding = _value_to_media_bytes(value)
        parts.append(data)
        media_types.append(media_type)
        encodings.append(encoding)
        offsets.append(offsets[-1] + len(data))
    payload_bytes = _multi_buffer_bytes_payload(parts)
    metadata: dict[str, Any] = {}
    if any(encoding.get("kind") == "pil_raw" for encoding in encodings):
        metadata["media_encodings"] = encodings
    non_null_media_types = sorted(
        {media_type for media_type in media_types if media_type}
    )
    if non_null_media_types:
        metadata["media_types"] = non_null_media_types
        metadata["encode_source"] = "raw_pixels_from_object"
    return (
        {
            "data": payload_bytes,
            "offsets": np.asarray(offsets, dtype=np.int64),
            "nulls": np.asarray([value is None for value in values], dtype=np.bool_),
        },
        metadata,
    )


def _multi_buffer_bytes_payload(
    parts: Sequence[bytes | memoryview],
) -> _MultiBufferPayload:
    buffers = tuple(_bytes_view(part, "payload part") for part in parts if part)
    return _MultiBufferPayload(buffers, tuple(parts))


def _decode_media_bytes(data: Any, encoding: Optional[Mapping[str, Any]]) -> Any:
    if not encoding or encoding.get("kind") != "pil_raw":
        return bytes(data)
    try:
        from PIL import Image
    except ImportError:
        return bytes(data)
    image = Image.frombuffer(
        encoding["mode"], tuple(encoding["size"]), data, "raw", encoding["mode"], 0, 1
    )
    image.format = encoding.get("format")
    return image


def _decode_bytes_like_values(
    payload: dict[str, Any], rows: int, metadata: Optional[Mapping[str, Any]] = None
) -> list[Any]:
    data = payload["data"]
    offsets = payload["offsets"]
    nulls = payload["nulls"]
    encodings = (metadata or {}).get("media_encodings", [])
    values = []
    for row in range(rows):
        if bool(nulls[row]):
            values.append(None)
            continue
        item = memoryview(data)[int(offsets[row]) : int(offsets[row + 1])]
        encoding = encodings[row] if row < len(encodings) else None
        values.append(_decode_media_bytes(item, encoding))
    return values


def _encode_media_list_values(
    values: list[Any],
) -> tuple[dict[str, Any], dict[str, Any]]:
    row_offsets = [0]
    byte_offsets = [0]
    parts = []
    media_types = []
    encodings = []
    for value in values:
        items = [] if value is None else list(value)
        for item in items:
            data, media_type, encoding = _value_to_media_bytes(item)
            parts.append(data)
            media_types.append(media_type)
            encodings.append(encoding)
            byte_offsets.append(byte_offsets[-1] + len(data))
        row_offsets.append(row_offsets[-1] + len(items))
    metadata: dict[str, Any] = {
        "encode_source": "raw_pixels_from_object",
        "media_encodings": encodings,
    }
    non_null_media_types = sorted(
        {media_type for media_type in media_types if media_type}
    )
    if non_null_media_types:
        metadata["media_types"] = non_null_media_types
    return (
        {
            "data": b"".join(parts),
            "row_offsets": np.asarray(row_offsets, dtype=np.int64),
            "byte_offsets": np.asarray(byte_offsets, dtype=np.int64),
            "nulls": np.asarray([value is None for value in values], dtype=np.bool_),
        },
        metadata,
    )


def _decode_media_list_values(
    payload: dict[str, Any], rows: int, metadata: Optional[Mapping[str, Any]] = None
) -> list[Any]:
    data = payload["data"]
    row_offsets = payload["row_offsets"]
    byte_offsets = payload["byte_offsets"]
    nulls = payload["nulls"]
    encodings = (metadata or {}).get("media_encodings", [])
    values = []
    for row in range(rows):
        if bool(nulls[row]):
            values.append(None)
            continue
        items = []
        for item_index in range(int(row_offsets[row]), int(row_offsets[row + 1])):
            item = memoryview(data)[
                int(byte_offsets[item_index]) : int(byte_offsets[item_index + 1])
            ]
            encoding = encodings[item_index] if item_index < len(encodings) else None
            items.append(_decode_media_bytes(item, encoding))
        values.append(items)
    return values


class _StructuredObjectLayer:
    def __init__(self, bundle_store: "_BundleManifestStore") -> None:
        self._bundle_store = bundle_store

    def put_structured_object(
        self,
        payload: StructuredObjectPayload,
        partition: str,
        chunk_bytes: Optional[int],
        policy: Optional[BundleTransferPolicy],
        max_inflight_put: Optional[int],
        config: Any = None,
    ) -> RemoteBundleRef:
        metadata, buffers = _encode_structured_fields(
            payload.metadata, payload.buffers, payload.field_schemas
        )
        transfer_policy = self._bundle_store._policy(
            policy, max_inflight_put=max_inflight_put
        )
        return self._bundle_store.put_bundle(
            meta=_encode_structured_metadata(metadata),
            buffers=buffers,
            partition=partition,
            chunk_bytes=chunk_bytes,
            policy=transfer_policy,
            max_inflight_put=None,
            config=config,
        )

    def read_spec(
        self, ref: RemoteBundleRef | Mapping[str, Any]
    ) -> StructuredObjectReadSpec:
        return StructuredObjectReadSpec(ref=ref)

    def _range_read_inputs(
        self,
        spec: StructuredObjectReadSpec,
        destinations: Mapping[str, _RawDestinationBuffer],
    ) -> tuple[dict[str, Any], Mapping[str, Any], list[str]]:
        if spec.member_slices:
            raise ValueError(
                "structured member slices cannot be combined with byte ranges"
            )
        if not isinstance(destinations, Mapping) or any(
            not isinstance(destination, _RawDestinationBuffer)
            for destination in destinations.values()
        ):
            raise TypeError(
                "structured ranged destinations must map members to raw_destination"
            )
        resolved = self._resolve_structured_read(spec)
        fields = _structured_field_specs(resolved[0])
        for member in resolved[2]:
            if fields.get(member, {}).get("direct_alignment") is not None:
                raise ValueError(
                    "schema direct_alignment requires typed tensor materialization"
                )
        return resolved

    def materialize_ranges_into(
        self,
        spec: StructuredObjectReadSpec,
        ranges: Sequence[StructuredMemberRange],
        destinations: Mapping[str, _RawDestinationBuffer],
    ) -> StructuredObjectResult:
        return self.materialize_ranges_batch([(spec, ranges, destinations)])[0]

    def materialize_ranges_batch(
        self,
        requests: Sequence[
            tuple[
                StructuredObjectReadSpec,
                Sequence[StructuredMemberRange],
                Mapping[str, _RawDestinationBuffer],
            ]
        ],
    ) -> list[StructuredObjectResult]:
        """Read ranges from many objects, resolving each object once.

        Each item is the (spec, ranges, destinations) triple accepted by
        materialize_ranges_into. Each object is resolved once. Prepared ranges
        share get_into_ranges calls and split only at the structured range
        budget. An empty list does not transfer.
        """

        resolved = []
        results: list[StructuredObjectResult] = []
        occupied: list[tuple[int, int]] = []
        for spec, ranges, destinations in requests:
            ranged = tuple(ranges)
            metadata, buffers, selected = self._range_read_inputs(spec, destinations)
            # Validate the complete request before any transfer. The range
            # budget below only limits execution and must not weaken checks.
            _prepare_member_ranges(
                metadata,
                buffers,
                selected,
                ranged,
                destinations,
                seen_intervals=occupied,
            )
            resolved.append((metadata, buffers, selected, ranged, destinations))
            results.append(
                StructuredObjectResult(
                    metadata=dict(metadata), objects=dict(destinations)
                )
            )
        _reject_overlapping_destinations(occupied)
        prepared: list[tuple[Any, list[str], PreparedStructuredMemberRanges]] = []
        pending = 0

        def flush() -> None:
            nonlocal pending
            if not prepared:
                return
            _execute_member_ranges(
                self._bundle_store._transport._get_into_ranges, prepared
            )
            prepared.clear()
            pending = 0

        for metadata, buffers, selected, ranged, destinations in resolved:
            offset = 0
            total = len(ranged)
            while offset < total:
                count = min(MAX_MATRIX_RANGES - pending, total - offset)
                chunk = ranged[offset : offset + count]
                members = {span.member_name for span in chunk}
                plans = _prepare_member_ranges(
                    metadata,
                    buffers,
                    selected,
                    chunk,
                    {name: destinations[name] for name in members},
                    seen_intervals=[],
                )
                for name, plan in plans.items():
                    prepared.append(
                        (
                            destinations[name],
                            _bind_prepared_ranges(
                                metadata,
                                buffers,
                                selected,
                                plan,
                                destinations[name],
                            ),
                            plan,
                        )
                    )
                offset += count
                pending += count
                if pending == MAX_MATRIX_RANGES:
                    flush()
        flush()
        return results

    def prepare_member_ranges(
        self,
        spec: StructuredObjectReadSpec,
        ranges: Sequence[StructuredMemberRange],
        destination: _RawDestinationBuffer,
    ) -> PreparedStructuredMemberRanges:
        ranges = tuple(ranges)
        if not ranges or not isinstance(ranges[0], StructuredMemberRange):
            raise ValueError(
                "prepared member read requires StructuredMemberRange values"
            )
        name = ranges[0].member_name
        metadata, buffers, selected = self._range_read_inputs(spec, {name: destination})
        return _prepare_member_ranges(
            metadata, buffers, selected, ranges, {name: destination}
        )[name]

    def materialize_prepared_ranges_into(
        self,
        spec: StructuredObjectReadSpec,
        prepared: PreparedStructuredMemberRanges,
        destination: _RawDestinationBuffer,
    ) -> StructuredObjectResult:
        if not isinstance(prepared, PreparedStructuredMemberRanges):
            raise TypeError("prepared must be PreparedStructuredMemberRanges")
        metadata, buffers, selected = self._range_read_inputs(
            spec, {prepared.member_name: destination}
        )
        keys = _bind_prepared_ranges(metadata, buffers, selected, prepared, destination)
        _execute_member_ranges(
            self._bundle_store._transport._get_into_ranges,
            [(destination, keys, prepared)],
        )
        return StructuredObjectResult(
            metadata=dict(metadata), objects={prepared.member_name: destination}
        )

    def materialize(self, spec: StructuredObjectReadSpec) -> StructuredObjectResult:
        return self.materialize_into(spec, destinations=None)

    def materialize_into(
        self,
        spec: StructuredObjectReadSpec,
        destinations: Optional[Mapping[str, Any]],
    ) -> StructuredObjectResult:
        destination_map = destinations or {}
        metadata, buffers, selected = self._resolve_structured_read(spec)
        field_specs = _structured_field_specs(metadata)
        validate_tensor_destinations(destination_map)
        member_slices = dict(spec.member_slices)
        objects = {
            name: self._read_structured_member(
                name=name,
                payload_spec=buffers[name],
                field_spec=field_specs.get(name, {"encoding": "bytes"}),
                member_slice=member_slices.get(name),
                destination=destination_map.get(name),
            )
            for name in selected
        }
        return StructuredObjectResult(metadata=dict(metadata), objects=objects)

    def materialize_matrices(
        self, requests: Sequence[tuple[Any, ...]], batch_size: int
    ) -> tuple[dict[str, Any], list[_MatrixRead]]:
        reads: list[_MatrixRead] = []
        stage_cache: dict[str, tuple[Mapping[str, Any], Mapping[str, Any]]] = {}
        for name, stage_ref, member, rows, columns, destination, required in requests:
            manifest_key = stage_ref.manifest_key
            if manifest_key not in stage_cache:
                manifest = self._bundle_store.resolve_manifest(stage_ref)
                metadata = _decode_structured_metadata(
                    self._bundle_store.read_payload(manifest["meta"])
                )
                stage_cache[manifest_key] = (
                    manifest["buffers"],
                    _structured_field_specs(metadata),
                )
            buffers, fields = stage_cache[manifest_key]
            payload_spec = buffers[member]
            field_spec = fields.get(member, {"encoding": "bytes"})
            validate_schema_destination(field_spec, destination)
            is_matrix = (
                field_spec.get("encoding") in {"ndarray", "torch_tensor"}
                and not field_spec.get("nested")
                and payload_spec.get("format") != "torch_save"
                and len(field_spec.get("shape", ())) == 2
            )
            if not is_matrix:
                if required:
                    raise TypeError(f"DataProto field {name!r} is not a dense matrix")
                continue
            reads.append(
                _prepare_matrix_read(
                    name,
                    payload_spec,
                    field_spec,
                    rows,
                    columns,
                    destination,
                    self._bundle_store._transport._backend,
                )
            )
        if any(int(read.field_spec["shape"][0]) != batch_size for read in reads):
            raise ValueError("DataProto matrix field shape does not match batch size")
        staged = (
            None
            if any(read.plan.ranges is None for read in reads)
            else (
                self._bundle_store._transport.read_payload_ranges_batch(
                    [(read.payload_spec, read.ranges) for read in reads],
                    MAX_MATRIX_RANGES,
                )
            )
        )
        values = (
            [read.decode(data) for read, data in zip(reads, staged)]
            if staged is not None
            else [self._materialize_matrix_fallback(read) for read in reads]
        )
        return dict(zip((read.name for read in reads), values)), reads

    def _materialize_matrix_fallback(self, read: _MatrixRead) -> Any:
        value = self._read_structured_member(
            read.name,
            read.payload_spec,
            read.field_spec,
            None,
            None,
            use_buffer_pool=False,
        )
        rows = (
            slice(read.rows.start, read.rows.stop, read.rows.step)
            if isinstance(read.rows, range)
            else list(read.rows)
        )
        value = value[rows, read.columns]
        value = (
            np.ascontiguousarray(value)
            if read.dtype is not None
            else value.contiguous()
        )
        if read.dtype is None and read.destination is not None:
            metadata = self._bundle_store.read_payload_range(
                read.payload_spec, 0, read.metadata_bytes
            )
            value = value.cpu()
            nbytes = value.numel() * value.element_size()
            value = _slice_tensor_metadata(metadata, value.shape, nbytes) + (
                ctypes.string_at(value.data_ptr(), nbytes) if nbytes else b""
            )
        return value

    def _resolve_structured_read(
        self,
        spec: StructuredObjectReadSpec,
    ) -> tuple[dict[str, Any], Mapping[str, Any], list[str]]:
        if spec.member_names is not None and not spec.member_names:
            raise ValueError("structured read spec selected no members")
        manifest = self._bundle_store.resolve_manifest(spec.ref)
        metadata = _decode_structured_metadata(
            self._bundle_store.read_payload(manifest["meta"])
        )
        buffers = manifest["buffers"]
        selected = (
            list(buffers) if spec.member_names is None else list(spec.member_names)
        )
        missing = [name for name in selected if name not in buffers]
        if missing:
            raise KeyError(f"unknown bundle buffers: {missing}")
        return metadata, buffers, selected

    def _read_structured_member(
        self,
        name: str,
        payload_spec: Mapping[str, Any],
        field_spec: Mapping[str, Any],
        member_slice: StructuredMemberSlice | None,
        destination: Any,
        *,
        use_buffer_pool: bool = True,
    ) -> Any:
        validate_schema_destination(field_spec, destination)
        encoding = field_spec.get("encoding", "bytes")
        if encoding == "bytes":
            return self._read_bytes_member(
                name, payload_spec, member_slice, destination
            )
        if encoding == "torch_tensor":
            return self._read_torch_tensor_member(
                name, payload_spec, field_spec, member_slice, destination
            )
        if encoding != "ndarray":
            raise ValueError(f"unsupported structured field encoding: {encoding}")
        return self._read_ndarray_member(
            name,
            payload_spec,
            field_spec,
            member_slice,
            destination,
            use_buffer_pool=use_buffer_pool,
        )

    def _read_torch_tensor_member(
        self,
        name: str,
        payload_spec: Mapping[str, Any],
        field_spec: Mapping[str, Any],
        member_slice: StructuredMemberSlice | None,
        destination: Any,
    ) -> Any:
        if isinstance(destination, TensorDestination):
            return self._read_tensor_destination(
                payload_spec, field_spec, destination, member_slice
            )
        if field_spec.get("nested"):
            if destination is not None:
                raise ValueError(
                    f"structured nested tensor member {name} does not support destinations"
                )
            value = _deserialize_nested_tensor_payload(
                self._bundle_store.read_payload(payload_spec), field_spec
            )
            if member_slice is None:
                return value
            if member_slice.axis != 0:
                raise ValueError(
                    "structured nested tensor slicing currently supports axis=0 only"
                )
            start, end, step = _normalized_member_slice(member_slice, len(value))
            return _select_nested_tensor_rows(value, range(start, end, step))
        if member_slice is not None:
            return self._read_sliced_torch_tensor_member(
                name, payload_spec, field_spec, member_slice, destination
            )
        if destination is not None:
            if not isinstance(
                destination, (_TensorObjectBufferPayload, _RawDestinationBuffer)
            ):
                raise ValueError(
                    f"structured tensor member {name} only supports tensor_object_buffer or raw_destination destinations"
                )
            materialized = self._bundle_store.read_tensor_payload_into(
                payload_spec, destination
            )
            return destination if materialized is None else materialized
        if payload_spec.get("kind") == "tensor":
            return self._bundle_store.read_tensor_payload(payload_spec)
        if payload_spec.get("format") == "torch_save":
            return _deserialize_torch_save_payload(
                self._bundle_store.read_payload(payload_spec)
            )
        return self._bundle_store._transport._backend.deserialize_tensor(
            self._bundle_store.read_payload(payload_spec)
        )

    def _read_tensor_destination(
        self,
        payload_spec: Mapping[str, Any],
        field_spec: Mapping[str, Any],
        destination: TensorDestination,
        indices: Sequence[int] | StructuredMemberSlice | None,
    ) -> Any:
        if payload_spec.get("format") == "torch_save":
            raise ValueError("direct tensor reads do not support torch_save payloads")
        # Existing zero-copy tensor-object buffers carry their schema in the
        # native header rather than the structured manifest. Fetch only that
        # prefix and reuse the native codec's validation, never deserialize the
        # payload into a temporary host tensor.
        if "shape" not in field_spec or "metadata_bytes" not in payload_spec:
            prefix = self._bundle_store.read_payload_range(
                payload_spec, 0, _tensor_metadata_size()
            )
            schema = _tensor_codec_helper("_tensor_metadata_spec")(
                prefix, int(payload_spec["bytes"])
            )
            field_spec = {**field_spec, **schema}
            payload_spec = {**payload_spec, "metadata_bytes": schema["metadata_bytes"]}
        shape = field_spec.get("shape")
        metadata_bytes = payload_spec.get("metadata_bytes")
        if (
            not isinstance(shape, list)
            or any(
                isinstance(dim, bool) or not isinstance(dim, int) or dim < 0
                for dim in shape
            )
            or isinstance(metadata_bytes, bool)
            or not isinstance(metadata_bytes, int)
            or metadata_bytes < 0
        ):
            raise ValueError(
                "direct tensor read requires typed shape and metadata size"
            )
        if isinstance(indices, StructuredMemberSlice):
            if indices.axis != 0 or not shape:
                raise ValueError("direct tensor slicing requires axis=0")
            indices = range(*_normalized_member_slice(indices, shape[0]))
        if indices is not None and not shape:
            raise ValueError("direct indexed tensor read requires a batch dimension")
        if indices is not None and any(row < 0 or row >= shape[0] for row in indices):
            raise ValueError("direct tensor row index is out of bounds")
        output_shape, _, ranges = _plan_tensor_rows(
            shape, destination.tensor.element_size(), metadata_bytes, indices
        )
        destination.validate(field_spec, output_shape)
        stored_bytes = math.prod(shape) * destination.tensor.element_size()
        if int(payload_spec["bytes"]) != metadata_bytes + stored_bytes:
            raise ValueError("direct tensor payload byte length differs from schema")
        transport = self._bundle_store._transport
        if not callable(transport._get_into_ranges):
            raise RuntimeError(
                "direct tensor read requires get_into_ranges; staging is disabled"
            )
        tensor = destination.tensor
        if tensor.device.type == "cuda":
            # Finish prior CUDA work before an external device writes the tensor.
            _torch.cuda.current_stream(tensor.device).synchronize()
        if ranges and not transport.read_payload_ranges_into_raw_destination(
            payload_spec, tensor.data_ptr(), ranges, require_direct=True
        ):
            raise RuntimeError("direct tensor read is unavailable; staging is disabled")
        # Native strict reads return after physical drain. The caller submits
        # consumer CUDA work after this return, establishing the required host
        # work-submission ordering without synchronizing unrelated GPU streams.
        return tensor

    def _read_sliced_torch_tensor_member(
        self,
        name: str,
        payload_spec: Mapping[str, Any],
        field_spec: Mapping[str, Any],
        member_slice: StructuredMemberSlice,
        destination: Any,
    ) -> Any:
        if payload_spec.get("format") == "torch_save":
            if destination is not None:
                raise ValueError(
                    f"structured torch_save tensor member {name} does not support destinations"
                )
            if member_slice.axis != 0:
                raise ValueError(
                    "structured tensor slicing currently supports axis=0 only"
                )
            value = _deserialize_torch_save_payload(
                self._bundle_store.read_payload(payload_spec)
            )
            start, end, step = _normalized_member_slice(member_slice, len(value))
            return value[start:end:step]
        metadata_bytes = int(payload_spec.get("metadata_bytes", -1))
        shape = field_spec.get("shape")
        element_size = int(field_spec.get("element_size", 0))
        if metadata_bytes < 0 or not isinstance(shape, list) or element_size <= 0:
            raise ValueError(
                f"structured tensor field {name} is missing slice metadata"
            )
        if member_slice.axis != 0:
            raise ValueError("structured tensor slicing currently supports axis=0 only")
        if not shape:
            raise ValueError(
                "structured tensor slicing requires at least one dimension"
            )
        start, end, step = _normalized_member_slice(member_slice, int(shape[0]))
        if step != 1:
            raise ValueError("structured tensor slicing currently requires step=1")
        output_shape, data_length, ranges = _plan_tensor_rows(
            shape, element_size, metadata_bytes, range(start, end)
        )
        data_offset = ranges[0][0] if ranges else metadata_bytes
        metadata = self._bundle_store.read_payload_range(
            payload_spec, 0, metadata_bytes
        )
        sliced_metadata = _slice_tensor_metadata(metadata, output_shape, data_length)
        if destination is not None:
            if not isinstance(
                destination, (_TensorObjectBufferPayload, _RawDestinationBuffer)
            ):
                raise ValueError(
                    f"structured tensor member {name} only supports tensor_object_buffer or raw_destination destinations"
                )
            expected_bytes = metadata_bytes + data_length
            if destination.size < expected_bytes:
                raise ValueError(
                    f"tensor destination has {destination.size} bytes, expected at least {expected_bytes}"
                )
            ctypes.memmove(destination.ptr, sliced_metadata, metadata_bytes)
            if (
                isinstance(destination, _RawDestinationBuffer)
                and destination.pre_registered
            ):
                self._bundle_store.read_payload_range_into_raw_destination(
                    payload_spec,
                    destination.ptr,
                    metadata_bytes,
                    data_offset,
                    data_length,
                )
            else:
                data = self._bundle_store.read_payload_range(
                    payload_spec, data_offset, data_length
                )
                ctypes.memmove(destination.ptr + metadata_bytes, data, data_length)
            _ = destination.owner
            return destination
        data = self._bundle_store.read_payload_range(
            payload_spec, data_offset, data_length
        )
        return self._bundle_store._transport._backend.deserialize_tensor(
            sliced_metadata + data
        )

    def _read_bytes_member(
        self,
        name: str,
        payload_spec: Mapping[str, Any],
        member_slice: StructuredMemberSlice | None,
        destination: Any,
    ) -> bytes | np.ndarray:
        if member_slice is not None:
            raise ValueError(f"structured bytes member {name} does not support slicing")
        if destination is not None:
            raise ValueError(
                f"structured bytes member {name} does not support materialize_into"
            )
        # Try pool-backed read first: pool memory is pre-registered,
        # so RDMA reads go directly into pool memory without extra copies.
        expected_bytes = int(payload_spec.get("bytes", 0))
        if expected_bytes > 0:
            result = self._bundle_store.read_payload_range_into_pool_array(
                payload_spec, np.dtype(np.uint8), (expected_bytes,), 0
            )
            if result is not None:
                return result
        # Pool unavailable or size unknown - fall back to plain bytes.
        return self._bundle_store.read_payload(payload_spec)

    def _read_ndarray_member(
        self,
        name: str,
        payload_spec: Mapping[str, Any],
        field_spec: Mapping[str, Any],
        member_slice: StructuredMemberSlice | None,
        destination: Any,
        *,
        use_buffer_pool: bool = True,
    ) -> np.ndarray:
        dtype = field_spec.get("dtype")
        shape = field_spec.get("shape")
        if not isinstance(dtype, str) or not isinstance(shape, list):
            raise ValueError(
                f"structured ndarray field {name} is missing dtype or shape"
            )
        read_plan = _resolve_ndarray_read_plan(
            tuple(int(dim) for dim in shape), np.dtype(dtype), member_slice
        )
        if (
            use_buffer_pool
            and destination is None
            and read_plan.byte_length > 0
            and read_plan.step == 1
        ):
            target = self._bundle_store.read_payload_range_into_pool_array(
                payload_spec,
                read_plan.dtype,
                read_plan.output_shape,
                read_plan.byte_offset,
            )
            if target is not None:
                return target
        target = _resolve_ndarray_destination(
            name, destination, read_plan.dtype, read_plan.output_shape
        )
        if read_plan.byte_length == 0:
            return target
        destination_view = target.reshape(-1).view(np.uint8)
        if read_plan.step == 1:
            self._bundle_store.read_payload_range_into_destination(
                payload_spec,
                destination_view,
                read_plan.byte_offset,
            )
            return target
        temp_shape = (read_plan.cover_row_count, *read_plan.full_shape[1:])
        temp = np.empty(temp_shape, dtype=read_plan.dtype)
        temp_view = temp.view(np.uint8).reshape(-1)
        self._bundle_store.read_payload_range_into_destination(
            payload_spec, temp_view, read_plan.byte_offset
        )
        target[...] = temp[:: read_plan.step]
        return target


class _BundleManifestStore:
    def __init__(
        self,
        store: BundleStore,
        transport: "_MooncakePayloadTransport",
        key_prefix: str,
        default_chunk_bytes: int,
    ) -> None:
        self._store = store
        self._transport = transport
        self._key_prefix = key_prefix
        self._default_chunk_bytes = default_chunk_bytes

    def put_bundle(
        self,
        meta: bytes | bytearray | memoryview,
        buffers: Mapping[str, Any],
        partition: str,
        chunk_bytes: Optional[int],
        policy: Optional[BundleTransferPolicy],
        max_inflight_put: Optional[int],
        config: Any = None,
        pre_registered_buffers: Optional[Mapping[str, bool]] = None,
    ) -> RemoteBundleRef:
        self._transport._backend.validate_write_config(config)
        _validate_key_segment(partition, "partition")
        meta_view = _bytes_view(meta, "meta")
        target_chunk_bytes = _validate_chunk_bytes(
            self._default_chunk_bytes if chunk_bytes is None else chunk_bytes
        )
        transfer_policy = self._policy(policy, max_inflight_put=max_inflight_put)
        object_id = f"{partition}/{uuid.uuid4().hex}"
        base_key = f"{self._key_prefix}/{object_id}"
        manifest_key = f"{base_key}/manifest"
        written_keys: list[str] = []
        buffer_specs: dict[str, Any] = {}
        pre_registered_map = dict(pre_registered_buffers or {})
        try:
            meta_spec, meta_keys = self._put_payload(
                f"{base_key}/meta",
                meta_view,
                target_chunk_bytes,
                _copy_transfer_policy(transfer_policy),
                config=config,
            )
            written_keys.extend(meta_keys)
            for name, value in buffers.items():
                _validate_key_segment(name, "buffer name")
                payload_key = f"{base_key}/buffer/{name}"
                if isinstance(value, (_TensorPayload, _TensorObjectBufferPayload)):
                    payload_spec, payload_keys = self._put_tensor_payload(
                        payload_key,
                        value,
                        target_chunk_bytes,
                        transfer_policy,
                        config=config,
                    )
                elif isinstance(value, _MultiBufferPayload):
                    payload_spec, payload_keys = self._put_multi_buffer_payload(
                        payload_key,
                        value,
                        target_chunk_bytes,
                        transfer_policy,
                        config=config,
                    )
                elif isinstance(value, _DirectCopyPayload):
                    payload_spec, payload_keys = self._put_direct_copy_payload(
                        payload_key,
                        value,
                        target_chunk_bytes,
                        transfer_policy,
                        config=config,
                    )
                else:
                    payload_spec, payload_keys = self._put_payload(
                        payload_key,
                        _bytes_view(value, name),
                        target_chunk_bytes,
                        transfer_policy,
                        config=config,
                        pre_registered=bool(pre_registered_map.get(name, False)),
                    )
                buffer_specs[name] = payload_spec
                written_keys.extend(payload_keys)
            manifest = {
                "version": 1,
                "layout": "bundle",
                "object_id": object_id,
                "meta": meta_spec,
                "buffers": buffer_specs,
            }
            manifest_blob = _encode_manifest(manifest)
            written_keys.append(manifest_key)
            _check_status(
                _put_with_optional_config(
                    self._store, manifest_key, manifest_blob, config
                ),
                "put",
                manifest_key,
            )
        except Exception:
            _cleanup_keys(self._store, written_keys, strict=False)
            raise
        return RemoteBundleRef(manifest_key=manifest_key, manifest=manifest)

    def put_bundle_manifest(
        self,
        meta: bytes | bytearray | memoryview,
        buffers: Mapping[str, Any],
        *,
        partition: str,
        chunk_bytes: Optional[int],
        policy: Optional[BundleTransferPolicy],
        cleanup_keys: Optional[Sequence[str]] = None,
        config: Any = None,
    ) -> RemoteBundleRef:
        self._transport._backend.validate_write_config(config)
        _validate_key_segment(partition, "partition")
        meta_view = _bytes_view(meta, "meta")
        target_chunk_bytes = _validate_chunk_bytes(
            self._default_chunk_bytes if chunk_bytes is None else chunk_bytes
        )
        transfer_policy = self._policy(policy)
        object_id = f"{partition}/{uuid.uuid4().hex}"
        base_key = f"{self._key_prefix}/{object_id}"
        manifest_key = f"{base_key}/manifest"
        written_keys: list[str] = []
        try:
            meta_spec, meta_keys = self._put_payload(
                f"{base_key}/meta",
                meta_view,
                target_chunk_bytes,
                _copy_transfer_policy(transfer_policy),
                config=config,
            )
            written_keys.extend(meta_keys)
            cleanup_key_list = list(dict.fromkeys(cleanup_keys or []))
            buffer_object_ids = {
                self._object_id_from_bundle_key(str(payload_spec["key"]))
                for payload_spec in buffers.values()
            }
            buffer_object_ids.update(
                self._object_id_from_bundle_key(key) for key in cleanup_key_list
            )
            manifest = {
                "version": 1,
                "layout": "bundle",
                "object_id": object_id,
                "meta": meta_spec,
                "buffers": dict(buffers),
                "buffer_object_ids": sorted(item for item in buffer_object_ids if item),
            }
            if cleanup_key_list:
                manifest["cleanup_keys"] = cleanup_key_list
            self._validate_manifest(manifest)
            manifest_blob = _encode_manifest(manifest)
            written_keys.append(manifest_key)
            _check_status(
                _put_with_optional_config(
                    self._store, manifest_key, manifest_blob, config
                ),
                "put",
                manifest_key,
            )
        except Exception:
            _cleanup_keys(self._store, written_keys, strict=False)
            raise
        return RemoteBundleRef(manifest_key=manifest_key, manifest=manifest)

    def remove_bundle(self, ref: RemoteBundleRef | Mapping[str, Any]) -> None:
        manifest_key = (
            ref.manifest_key
            if isinstance(ref, RemoteBundleRef)
            else ref.get("manifest_key")
        )
        embedded_manifest = (
            ref.manifest if isinstance(ref, RemoteBundleRef) else ref.get("manifest")
        )
        backend = self._transport._backend
        if not embedded_manifest and isinstance(manifest_key, str):
            if backend.existence_status(manifest_key) == 0:
                return
        try:
            manifest = self.resolve_manifest(ref)
        except (KeyError, json.JSONDecodeError) as error:
            if isinstance(error, json.JSONDecodeError) and error.doc:
                raise
            if (
                isinstance(manifest_key, str)
                and backend.existence_status(manifest_key) == 0
            ):
                return
            raise
        keys = self._payload_keys(manifest)
        keys.extend(manifest.get("cleanup_keys", []))
        _cleanup_keys(self._store, keys, strict=True)
        _cleanup_keys(self._store, [self._manifest_key(ref, manifest)], strict=True)

    def manifest_key(self, ref: RemoteBundleRef | Mapping[str, Any]) -> str:
        return self._manifest_key(ref, self.resolve_manifest(ref))

    def payload_keys(self, payload_spec: Mapping[str, Any]) -> list[str]:
        return [chunk["key"] for chunk in payload_spec["chunks"]]

    def remove_keys(self, keys: Sequence[str], *, strict: bool) -> None:
        _cleanup_keys(self._store, keys, strict=strict)

    def resolve_manifest(
        self, ref: RemoteBundleRef | Mapping[str, Any]
    ) -> dict[str, Any]:
        if isinstance(ref, RemoteBundleRef):
            manifest = ref.manifest
            if not manifest:
                manifest = _decode_manifest(self._store.get(ref.manifest_key))
        else:
            manifest = ref.get("manifest")
            if manifest is None:
                manifest_key = ref.get("manifest_key")
                if not isinstance(manifest_key, str):
                    raise ValueError("bundle ref must include manifest_key")
                manifest = _decode_manifest(self._store.get(manifest_key))
        self._validate_manifest(manifest)
        return manifest

    def read_payload(self, payload_spec: Mapping[str, Any]) -> bytes:
        return self._transport.read_payload(payload_spec)

    def read_payload_range(
        self, payload_spec: Mapping[str, Any], byte_offset: int, byte_length: int
    ) -> bytes:
        return self._transport.read_payload_range(
            payload_spec, byte_offset, byte_length
        )

    def read_payload_range_into_pool_array(
        self,
        payload_spec: Mapping[str, Any],
        dtype: np.dtype[Any],
        shape: tuple[int, ...],
        byte_offset: int,
    ) -> np.ndarray | None:
        return self._transport.read_payload_range_into_pool_array(
            payload_spec, dtype, shape, byte_offset
        )

    def read_tensor_payload(self, payload_spec: Mapping[str, Any]) -> Any:
        return self._transport.read_tensor_payload(payload_spec)

    def read_tensor_payload_into(
        self, payload_spec: Mapping[str, Any], destination: _TensorObjectBufferPayload
    ) -> Any:
        return self._transport.read_tensor_payload_into(payload_spec, destination)

    def read_payload_range_into_destination(
        self,
        payload_spec: Mapping[str, Any],
        destination: np.ndarray,
        byte_offset: int,
        destination_pre_registered: bool = False,
    ) -> None:
        self._transport.read_payload_range_into_destination(
            payload_spec,
            destination,
            byte_offset,
            destination_pre_registered=destination_pre_registered,
        )

    def read_payload_range_into_raw_destination(
        self,
        payload_spec: Mapping[str, Any],
        destination_ptr: int,
        destination_offset: int,
        byte_offset: int,
        byte_length: int,
    ) -> None:
        if not self._transport.read_payload_range_into_raw_destination(
            payload_spec, destination_ptr, destination_offset, byte_offset, byte_length
        ):
            data = self.read_payload_range(payload_spec, byte_offset, byte_length)
            ctypes.memmove(destination_ptr + destination_offset, data, byte_length)

    def read_payload_ranges_into_array(
        self,
        payload_spec: Mapping[str, Any],
        destination: np.ndarray,
        ranges: Sequence[tuple[int, int, int]],
    ) -> None:
        if not ranges:
            return
        self._transport.read_payload_ranges_into_array(
            payload_spec, destination, ranges
        )

    def read_payload_ranges_into_bytearray(
        self,
        payload_spec: Mapping[str, Any],
        destination: bytearray,
        ranges: Sequence[tuple[int, int, int]],
    ) -> None:
        if not ranges:
            return
        self._transport.read_payload_ranges_into_bytearray(
            payload_spec, destination, ranges
        )

    def read_payload_ranges_into_raw_destination(
        self,
        payload_spec: Mapping[str, Any],
        destination_ptr: int,
        ranges: Sequence[tuple[int, int, int]],
    ) -> None:
        if not ranges:
            return
        if self._transport.read_payload_ranges_into_raw_destination(
            payload_spec, destination_ptr, ranges
        ):
            return
        for byte_offset, destination_offset, byte_length in ranges:
            data = self.read_payload_range(payload_spec, byte_offset, byte_length)
            ctypes.memmove(destination_ptr + destination_offset, data, byte_length)

    def _put_tensor_payload(
        self,
        key: str,
        value: _TensorPayload | _TensorObjectBufferPayload,
        chunk_bytes: int,
        transfer_policy: BundleTransferPolicy,
        config: Any = None,
    ) -> tuple[dict[str, Any], list[str]]:
        if isinstance(value, _TensorObjectBufferPayload):
            total_bytes = self._transport.put_tensor_object_buffer(key, value, config)
            return {
                "key": key,
                "bytes": total_bytes,
                "chunks": [{"key": key, "bytes": total_bytes}],
            }, [key]
        if (
            value.direct_alignment is not None
            and transfer_policy.copy_mode == "auto"
            and value.tensor.device.type == "cuda"
            and value.tensor.is_contiguous()
        ):
            # The caller owns the device allocation and its registration.
            return self._transport.put_registered_device_tensor(
                key, value, chunk_bytes, config
            )
        if (
            value.direct_alignment is not None
            and transfer_policy.copy_mode != "zero_copy"
            and value.tensor.nbytes + _tensor_metadata_size() > chunk_bytes
        ):
            # Host byte chunks need a CPU snapshot for device sources. Retain
            # the codec owner, including any contiguous copy, through the PUT.
            # This bounds storage objects without concatenating the tensor.
            metadata, data_ptr, tensor_nbytes, owner = _host_tensor_payload_parts(value)
            data = (ctypes.c_ubyte * tensor_nbytes).from_address(data_ptr)
            payload_spec, payload_keys = self._put_multi_buffer_payload(
                key,
                _MultiBufferPayload(
                    buffers=(memoryview(metadata), memoryview(data).cast("B")),
                    owners=(owner, data),
                ),
                chunk_bytes,
                transfer_policy,
                config=config,
            )
            payload_spec["metadata_bytes"] = len(metadata)
            return payload_spec, payload_keys
        native_tensor = self._transport._backend.supports_native_tensor(value.tensor)
        if transfer_policy.copy_mode == "zero_copy":
            raise ValueError(
                "zero-copy structured tensor fields require a BufferPool tensor-object buffer"
            )
        if native_tensor and transfer_policy.copy_mode != "copy":
            tensor_spec = self._transport.put_tensor_payload_direct(key, value, config)
            if tensor_spec is not None:
                return tensor_spec, [key]
            staged = self._transport.put_tensor_payload_from_pool(key, value, config)
            if staged is not None:
                total_bytes, metadata_bytes = staged
                return {
                    "key": key,
                    "bytes": total_bytes,
                    "metadata_bytes": metadata_bytes,
                    "chunks": [{"key": key, "bytes": total_bytes}],
                }, [key]
        if (
            not native_tensor
            or not _has_tensor_codec_helpers()
            or value.tensor.dim() == 0
        ):
            payload = _torch_save_payload_bytes(value.tensor)
            payload_spec, payload_keys = self._put_payload(
                key,
                memoryview(payload),
                len(payload) or 1,
                transfer_policy,
                config=config,
            )
            payload_spec["format"] = "torch_save"
            return payload_spec, payload_keys
        payload, metadata_bytes = _tensor_payload_bytes(value)
        payload_spec, payload_keys = self._put_payload(
            key,
            memoryview(payload),
            len(payload) or 1,
            transfer_policy,
            config=config,
        )
        payload_spec["metadata_bytes"] = metadata_bytes
        return payload_spec, payload_keys

    def _put_payload(
        self,
        key: str,
        value: memoryview,
        chunk_bytes: int,
        transfer_policy: BundleTransferPolicy,
        config: Any = None,
        pre_registered: bool = False,
    ) -> tuple[dict[str, Any], list[str]]:
        if len(value) == 0:
            return {"key": key, "bytes": 0, "chunks": []}, []
        chunks = _split_view(value, chunk_bytes)
        chunk_keys = [
            key if len(chunks) == 1 else f"{key}/chunk/{index}"
            for index in range(len(chunks))
        ]
        self._transport.put_multi_buffer_payload_chunks(
            chunk_keys,
            [[chunk] for chunk in chunks],
            transfer_policy,
            config,
            pre_registered=pre_registered,
        )
        payload_spec = {
            "key": key,
            "bytes": len(value),
            "chunks": [
                {"key": chunk_key, "bytes": len(chunk)}
                for chunk_key, chunk in zip(chunk_keys, chunks)
            ],
        }
        return payload_spec, list(chunk_keys)

    def _put_multi_buffer_payload(
        self,
        key: str,
        value: _MultiBufferPayload,
        chunk_bytes: int,
        transfer_policy: BundleTransferPolicy,
        config: Any = None,
    ) -> tuple[dict[str, Any], list[str]]:
        total_bytes = value.nbytes
        if total_bytes == 0:
            return {"key": key, "bytes": 0, "chunks": []}, []
        if len(value.buffers) == 1:
            return self._put_payload(
                key, value.buffers[0], chunk_bytes, transfer_policy, config=config
            )
        chunk_groups = _split_multi_buffer_payload(value.buffers, chunk_bytes)
        chunk_keys = [
            key if len(chunk_groups) == 1 else f"{key}/chunk/{index}"
            for index in range(len(chunk_groups))
        ]
        self._transport.put_multi_buffer_payload_chunks(
            chunk_keys,
            chunk_groups,
            transfer_policy,
            config,
        )
        payload_spec = {
            "key": key,
            "bytes": total_bytes,
            "chunks": [
                {"key": chunk_key, "bytes": sum(len(part) for part in group)}
                for chunk_key, group in zip(chunk_keys, chunk_groups)
            ],
        }
        return payload_spec, list(chunk_keys)

    def _put_direct_copy_payload(
        self,
        key: str,
        value: _DirectCopyPayload,
        chunk_bytes: int,
        transfer_policy: BundleTransferPolicy,
        config: Any = None,
    ) -> tuple[dict[str, Any], list[str]]:
        if transfer_policy.copy_mode == "zero_copy":
            raise RuntimeError("zero-copy put requires tensor-object buffers")
        total_bytes = value.total_bytes
        if total_bytes == 0:
            return {"key": key, "bytes": 0, "chunks": []}, []
        if len(value.arrays) == 1:
            buf = memoryview(value.arrays[0].data).cast("B")
            return self._put_payload(
                key,
                buf,
                chunk_bytes,
                transfer_policy,
                config=config,
            )
        arrays = value.arrays
        transport = self._transport
        pool = transport._ensure_buffer_pool()
        batch_put_from = transport._batch_put_from
        if pool is None or not callable(batch_put_from):
            buf = memoryview(
                np.concatenate([a.ravel().view(np.uint8) for a in arrays]).data
            ).cast("B")
            return self._put_payload(
                key,
                buf,
                chunk_bytes,
                transfer_policy,
                config=config,
            )
        # Group arrays into chunk-sized batches
        n = len(arrays)
        chunk_batches: list[tuple[int, int, int]] = []  # (start, count, bytes)
        batch_start = 0
        batch_bytes = 0
        fallback = False
        for i in range(n):
            ab = arrays[i].nbytes
            if ab > chunk_bytes:
                fallback = True
                break
            if batch_bytes + ab > chunk_bytes and batch_bytes > 0:
                chunk_batches.append((batch_start, i - batch_start, batch_bytes))
                batch_start = i
                batch_bytes = 0
            batch_bytes += ab
        if fallback:
            buf = memoryview(
                np.concatenate([a.ravel().view(np.uint8) for a in arrays]).data
            ).cast("B")
            return self._put_payload(
                key,
                buf,
                chunk_bytes,
                transfer_policy,
                config=config,
            )
        if batch_bytes > 0:
            chunk_batches.append((batch_start, n - batch_start, batch_bytes))
        num_chunks = len(chunk_batches)
        chunk_keys = [
            key if num_chunks == 1 else f"{key}/chunk/{idx}"
            for idx in range(num_chunks)
        ]

        attempted_keys: set[str] = set()
        attempted_lock = threading.Lock()
        stop_event = threading.Event()
        cleanup_started = threading.Event()

        def _put_chunk_batch(keys, batches):
            local_attempted: list[str] = []

            def record_attempt(chunk_key: str) -> None:
                local_attempted.append(chunk_key)
                with attempted_lock:
                    attempted_keys.add(chunk_key)

            try:
                for ck, (start, count, size) in zip(keys, batches):
                    if stop_event.is_set():
                        return
                    lease = transport._try_acquire_pool_lease(pool, size)
                    if lease is None:
                        if stop_event.is_set():
                            return
                        buf = memoryview(
                            np.concatenate(
                                [
                                    a.ravel().view(np.uint8)
                                    for a in arrays[start : start + count]
                                ]
                            ).data
                        ).cast("B")
                        if stop_event.is_set():
                            return
                        transport._put_chunks_direct(
                            [ck],
                            [buf],
                            config,
                            on_chunk_attempt=record_attempt,
                            cleanup_on_error=False,
                        )
                        continue
                    try:
                        if stop_event.is_set():
                            return
                        copied = _concat_arrays_into(
                            arrays, lease.ptr, size, start, count
                        )
                        if copied != size:
                            raise RuntimeError(
                                f"native fast-copy wrote {copied} bytes, expected {size}"
                            )
                        if stop_event.is_set():
                            return
                        results = _batch_put_from_with_optional_config(
                            batch_put_from,
                            [ck],
                            [lease.ptr],
                            [size],
                            config,
                            before_write=lambda key=ck: record_attempt(key),
                        )
                        transport._check_batch_put_results(
                            results, [ck], "batch_put_from"
                        )
                    finally:
                        lease.release()
            except BaseException:
                stop_event.set()
                raise
            finally:
                if cleanup_started.is_set() and local_attempted:
                    _cleanup_keys(self._store, local_attempted, strict=False)

        max_inflight = transfer_policy.max_inflight_put
        use_parallel = (
            transfer_policy.put_mode != "batch"
            and max_inflight > 1
            and num_chunks >= AUTO_PARALLEL_MIN_CHUNKS
            and total_bytes >= AUTO_PARALLEL_MIN_BYTES
        )
        futures: list = []
        try:
            if not use_parallel:
                _put_chunk_batch(chunk_keys, chunk_batches)
            else:
                group_count = max(1, min(max_inflight, num_chunks))
                group_size = (num_chunks + group_count - 1) // group_count
                groups = [
                    (chunk_keys[s : s + group_size], chunk_batches[s : s + group_size])
                    for s in range(0, num_chunks, group_size)
                ]
                with ThreadPoolExecutor(max_workers=len(groups)) as executor:
                    try:
                        for gk, gb in groups:
                            futures.append(executor.submit(_put_chunk_batch, gk, gb))
                        for f in as_completed(futures):
                            f.result()
                    except BaseException:
                        stop_event.set()
                        for f in futures:
                            f.cancel()
                        raise
        except BaseException:
            stop_event.set()
            for f in futures:
                f.cancel()
            try:
                for f in futures:
                    if not f.cancelled():
                        try:
                            f.exception()
                        except CancelledError:
                            pass
            finally:
                cleanup_started.set()
                with attempted_lock:
                    keys_to_cleanup = [ck for ck in chunk_keys if ck in attempted_keys]
                _cleanup_keys(self._store, keys_to_cleanup, strict=False)
            raise
        payload_spec = {
            "key": key,
            "bytes": total_bytes,
            "chunks": [
                {"key": ck, "bytes": cb[2]} for ck, cb in zip(chunk_keys, chunk_batches)
            ],
        }
        return payload_spec, list(chunk_keys)

    def _policy(
        self,
        policy: Optional[BundleTransferPolicy],
        max_inflight_put: Optional[int] = None,
    ) -> BundleTransferPolicy:
        result = policy or BundleTransferPolicy()
        if max_inflight_put is not None:
            result = BundleTransferPolicy(
                max_inflight_put=max_inflight_put,
                put_mode=result.put_mode,
                copy_mode=result.copy_mode,
            )
        if result.max_inflight_put < 1:
            raise ValueError("max_inflight_put must be positive")
        if result.put_mode not in {"auto", "batch", "parallel"}:
            raise ValueError(f"unsupported put_mode: {result.put_mode}")
        if result.copy_mode not in {"auto", "zero_copy", "copy"}:
            raise ValueError(f"unsupported copy_mode: {result.copy_mode}")
        return result

    def _object_id_from_bundle_key(self, key: str) -> str | None:
        prefix = f"{self._key_prefix}/"
        if not key.startswith(prefix):
            return None
        suffix = key[len(prefix) :]
        if suffix.endswith("/manifest"):
            return suffix[: -len("/manifest")]
        if suffix.endswith("/meta"):
            return suffix[: -len("/meta")]
        for marker in ("/meta/", "/buffer/"):
            index = suffix.find(marker)
            if index > 0:
                return suffix[:index]
        return None

    def _validate_manifest(self, manifest: Mapping[str, Any]) -> None:
        if manifest.get("version") != 1 or manifest.get("layout") != "bundle":
            raise ValueError("invalid bundle manifest")
        object_id = manifest.get("object_id")
        if not isinstance(object_id, str):
            raise ValueError("bundle manifest object_id must be a string")
        base_key = f"{self._key_prefix}/{object_id}"
        buffer_object_ids = manifest.get("buffer_object_ids", [object_id])
        if not isinstance(buffer_object_ids, list) or not all(
            isinstance(item, str) for item in buffer_object_ids
        ):
            raise ValueError(
                "bundle manifest buffer_object_ids must be a list of strings"
            )
        allowed_buffer_base_keys = [
            f"{self._key_prefix}/{buffer_object_id}"
            for buffer_object_id in buffer_object_ids
        ]
        self._validate_payload_spec(manifest.get("meta"), base_keys=[base_key])
        cleanup_keys = manifest.get("cleanup_keys", [])
        if not isinstance(cleanup_keys, list) or not all(
            self._is_allowed_cleanup_key(item, allowed_buffer_base_keys)
            for item in cleanup_keys
        ):
            raise ValueError(
                "bundle manifest cleanup_keys are outside the bundle namespace"
            )
        buffers = manifest.get("buffers")
        if not isinstance(buffers, dict):
            raise ValueError("bundle manifest buffers must be a dict")
        for name, payload_spec in buffers.items():
            _validate_key_segment(name, "buffer name")
            self._validate_payload_spec(
                payload_spec, base_keys=allowed_buffer_base_keys
            )

    def _is_allowed_cleanup_key(self, key: Any, base_keys: Sequence[str]) -> bool:
        if not isinstance(key, str):
            return False
        return any(
            key == f"{base_key}/manifest" or key.startswith(f"{base_key}/")
            for base_key in base_keys
        )

    def _validate_payload_spec(
        self, payload_spec: Any, base_keys: Sequence[str] | None = None
    ) -> None:
        if not isinstance(payload_spec, dict):
            raise ValueError("bundle payload spec must be a dict")
        payload_key = payload_spec.get("key")
        if not isinstance(payload_key, str) or (
            base_keys is not None
            and not any(
                payload_key.startswith(f"{base_key}/") for base_key in base_keys
            )
        ):
            raise ValueError("bundle payload key is outside the bundle namespace")
        expected_bytes = int(payload_spec.get("bytes", -1))
        if expected_bytes < 0:
            raise ValueError("bundle payload bytes must be non-negative")
        chunks = payload_spec.get("chunks")
        if not isinstance(chunks, list) or (expected_bytes and not chunks):
            raise ValueError("bundle payload chunks are invalid")
        seen_keys = set()
        total_bytes = 0
        for chunk in chunks:
            if not isinstance(chunk, dict):
                raise ValueError("bundle chunk must be a dict")
            key = chunk.get("key")
            chunk_bytes = int(chunk.get("bytes", -1))
            if not isinstance(key, str) or (
                key != payload_key and not key.startswith(f"{payload_key}/")
            ):
                raise ValueError("bundle chunk key is outside the payload namespace")
            if key in seen_keys:
                raise ValueError("bundle chunk keys must be unique")
            if chunk_bytes < 0:
                raise ValueError("bundle chunk bytes must be non-negative")
            seen_keys.add(key)
            total_bytes += chunk_bytes
        if total_bytes != expected_bytes:
            raise ValueError(
                f"bundle payload chunks total {total_bytes} bytes, expected {expected_bytes}"
            )

    def _manifest_key(
        self, ref: RemoteBundleRef | Mapping[str, Any], manifest: Mapping[str, Any]
    ) -> str:
        expected = f"{self._key_prefix}/{manifest['object_id']}/manifest"
        manifest_key = (
            ref.manifest_key
            if isinstance(ref, RemoteBundleRef)
            else ref.get("manifest_key")
        )
        if manifest_key is None:
            return expected
        if manifest_key != expected:
            raise ValueError("bundle manifest_key does not match manifest object_id")
        return manifest_key

    def _payload_keys(self, manifest: Mapping[str, Any]) -> list[str]:
        return [
            chunk["key"]
            for payload_spec in [manifest["meta"], *manifest["buffers"].values()]
            for chunk in payload_spec["chunks"]
        ]


class _MooncakePayloadTransport:
    """Move payload bytes through Mooncake, preferring fast-path APIs and falling back to generic store calls."""

    def __init__(self, store: BundleStore, buffer_pool: Any = None) -> None:
        self._store = store
        self._backend = structured_store_backend(store)
        self._buffer_pool = buffer_pool
        self._batch_put_from = getattr(store, "batch_put_from", None)
        self._batch_get_into = getattr(store, "batch_get_into", None)
        self._get_into = getattr(store, "get_into", None)
        self._get_into_ranges = self._backend.get_into_ranges
        self._register_buffer = getattr(store, "register_buffer", None)
        self._unregister_buffer = getattr(store, "unregister_buffer", None)

    def _ensure_buffer_pool(self) -> Any:
        if self._buffer_pool is None:
            try:
                self._buffer_pool = self._backend.create_buffer_pool()
            except (ImportError, AttributeError, RuntimeError, TypeError):
                return None
        return self._buffer_pool

    @staticmethod
    def _try_acquire_pool_lease(pool: Any, size: int) -> Any:
        try:
            return pool.acquire(size, block=False)
        except RuntimeError:
            return None

    def put_multi_buffer_payload_chunks(
        self,
        chunk_keys: Sequence[str],
        chunk_groups: Sequence[Sequence[memoryview]],
        transfer_policy: BundleTransferPolicy,
        config: Any = None,
        *,
        pre_registered: bool = False,
    ) -> list[str]:
        registered_put = pre_registered or (
            self._backend.prefer_registered_put
            and transfer_policy.copy_mode != "copy"
            and callable(self._batch_put_from)
            and self._has_buffer_registration_support()
            and all(len(group) == 1 for group in chunk_groups)
        )
        if transfer_policy.copy_mode == "zero_copy" and not pre_registered:
            raise RuntimeError("zero-copy put requires tensor-object buffers")
        put_mode = self._resolve_buffer_group_put_mode(chunk_groups, transfer_policy)
        if not registered_put:
            if transfer_policy.copy_mode == "copy":
                chunks = [_flatten_buffer_group(group) for group in chunk_groups]
                return self._put_chunks_direct(chunk_keys, chunks, config)
            if callable(self._batch_put_from):
                self._ensure_buffer_pool()
        if put_mode == "parallel" and len(chunk_keys) > 1:
            return self._put_buffer_groups_parallel(
                list(chunk_keys),
                list(chunk_groups),
                transfer_policy.max_inflight_put,
                config,
                pre_registered,
            )
        self.batch_put_buffer_groups_from(
            chunk_keys, chunk_groups, config, pre_registered
        )
        return list(chunk_keys)

    def read_payload(self, payload_spec: Mapping[str, Any]) -> bytes:
        expected_bytes = int(payload_spec["bytes"])
        if expected_bytes == 0:
            return b""
        data = bytearray(expected_bytes)
        self.read_payload_into(payload_spec, data)
        return bytes(data)

    def read_tensor_payload(self, payload_spec: Mapping[str, Any]) -> Any:
        get_tensor = getattr(self._store, "get_tensor", None)
        key = payload_spec["key"]
        if not callable(get_tensor):
            raise RuntimeError("structured tensor payload does not support get_tensor")
        return get_tensor(key)

    def read_payload_into(
        self, payload_spec: Mapping[str, Any], destination: bytearray | np.ndarray
    ) -> None:
        chunks = payload_spec["chunks"]
        offsets = _chunk_offsets(chunks)
        if self._read_chunks_with_batch_get_into(chunks, offsets, destination):
            return
        for offset, chunk in zip(offsets, chunks):
            self._read_chunk_with_get(chunk, destination, offset)

    def read_tensor_payload_into(
        self,
        payload_spec: Mapping[str, Any],
        destination: _TensorObjectBufferPayload,
    ) -> Any:
        if payload_spec.get("kind") == "tensor":
            result = self._backend.get_tensor_into(
                payload_spec["key"], destination.ptr, destination.size
            )
            _ = destination.owner
            return result
        expected_bytes = int(payload_spec["bytes"])
        if destination.size < expected_bytes:
            raise ValueError(
                f"tensor destination has {destination.size} bytes, expected at least {expected_bytes}"
            )
        chunks = payload_spec["chunks"]
        if not self._read_payload_range_into_raw_destination(
            chunks, destination.ptr, 0, expected_bytes, allow_get_into=False
        ):
            offset = 0
            for chunk in chunks:
                data = self._store.get(chunk["key"])
                size = int(chunk["bytes"])
                if len(data) != size:
                    raise RuntimeError(
                        f"get failed for {chunk['key']}: expected {size} bytes, got {len(data)}"
                    )
                ctypes.memmove(destination.ptr + offset, data, size)
                offset += size
        _ = destination.owner
        return None

    def read_payload_range(
        self,
        payload_spec: Mapping[str, Any],
        byte_offset: int,
        byte_length: int,
    ) -> bytes:
        if byte_length == 0:
            return b""
        data = bytearray(byte_length)
        if not self._read_payload_range_into_registered_destination(
            payload_spec["chunks"], data, byte_offset, byte_length, False
        ):
            self._copy_payload_range_into_bytearray(
                payload_spec["chunks"], data, byte_offset, byte_length
            )
        return bytes(data)

    def read_payload_range_into_destination(
        self,
        payload_spec: Mapping[str, Any],
        destination: np.ndarray,
        byte_offset: int,
        destination_pre_registered: bool,
    ) -> None:
        chunks = payload_spec["chunks"]
        byte_length = _buffer_nbytes(destination)
        if not self._read_payload_range_into_registered_destination(
            chunks,
            destination,
            byte_offset,
            byte_length,
            destination_pre_registered=destination_pre_registered,
        ):
            self._copy_payload_range_into_destination(
                chunks, destination, byte_offset, byte_length
            )

    def read_payload_range_into_raw_destination(
        self,
        payload_spec: Mapping[str, Any],
        destination_ptr: int,
        destination_offset: int,
        byte_offset: int,
        byte_length: int,
    ) -> bool:
        if byte_length == 0:
            return True
        return self._read_payload_range_into_raw_destination(
            payload_spec["chunks"],
            destination_ptr,
            byte_offset,
            byte_length,
            allow_get_into=False,
            destination_offset=destination_offset,
        )

    def read_payload_ranges_into_array(
        self,
        payload_spec: Mapping[str, Any],
        destination: np.ndarray,
        ranges: Sequence[tuple[int, int, int]],
    ) -> None:
        if self._read_payload_ranges_into_registered_destination(
            payload_spec["chunks"], destination, ranges
        ):
            return
        self._copy_payload_ranges_into_destination(
            payload_spec["chunks"], destination.view(np.uint8).reshape(-1), ranges
        )

    def read_payload_ranges_into_bytearray(
        self,
        payload_spec: Mapping[str, Any],
        destination: bytearray,
        ranges: Sequence[tuple[int, int, int]],
    ) -> None:
        if self._read_payload_ranges_into_registered_destination(
            payload_spec["chunks"], destination, ranges
        ):
            return
        self._copy_payload_ranges_into_destination(
            payload_spec["chunks"], destination, ranges
        )

    def read_payload_ranges_into_raw_destination(
        self,
        payload_spec: Mapping[str, Any],
        destination_ptr: int,
        ranges: Sequence[tuple[int, int, int]],
        *,
        require_direct: bool = False,
    ) -> bool:
        return self._read_payload_ranges_into_raw_destination(
            payload_spec["chunks"],
            destination_ptr,
            ranges,
            require_direct=require_direct,
        )

    def read_payload_ranges_batch(
        self,
        requests: Sequence[tuple[Mapping[str, Any], Sequence[tuple[int, int, int]]]],
        max_fragments: int,
    ) -> list[bytes] | None:
        pool = self._ensure_buffer_pool()
        if not callable(self._get_into_ranges) or pool is None:
            return None
        fragments = []
        offsets = []
        lengths = []
        total_bytes = 0
        for payload_spec, ranges in requests:
            offsets.append(total_bytes)
            output_bytes = ranges[-1][1] + ranges[-1][2] if ranges else 0
            lengths.append(output_bytes)
            chunks = payload_spec["chunks"]
            chunk_starts = _chunk_offsets(chunks) if len(ranges) > 1 else None
            for source, destination, size in ranges:
                physical = _payload_range_fragments(
                    chunks,
                    source,
                    size,
                    total_bytes + destination,
                    max_fragments - len(fragments) + 1,
                    chunk_starts,
                )
                if sum(part[4] for part in physical) != size:
                    return None
                fragments.extend(physical)
                if len(fragments) > max_fragments:
                    return None
            total_bytes += output_bytes
            if total_bytes > sys.maxsize:
                return None
        if not fragments:
            return [b"" for _request in requests]
        lease = self._try_acquire_pool_lease(pool, total_bytes)
        if lease is None:
            return None
        sizes = [[part[4]] for part in fragments]
        try:
            results = self._get_into_ranges(
                [lease.ptr],
                [[part[0] for part in fragments]],
                [[[part[2]] for part in fragments]],
                [[[part[3]] for part in fragments]],
                [sizes],
            )
            if results != [sizes]:
                raise RuntimeError("get_into_ranges failed for ranged payload")
            return [
                ctypes.string_at(lease.ptr + offset, length)
                for offset, length in zip(offsets, lengths)
            ]
        finally:
            lease.release()

    @contextmanager
    def _track_tensor_writes(self) -> Iterator[Callable[[str], None]]:
        # A failed PUT may have committed. Record each physical key just
        # before submission, and keep it covered through lease release.
        attempted: list[str] = []
        try:
            yield attempted.append
        except BaseException:
            _cleanup_keys(self._store, attempted, strict=False)
            raise

    def put_tensor_object_buffer(
        self,
        key: str,
        value: _TensorObjectBufferPayload,
        config: Any = None,
    ) -> int:
        with self._track_tensor_writes() as record:
            _check_status(
                _put_from_with_optional_config(
                    self._backend,
                    key,
                    value.ptr,
                    value.size,
                    config,
                    before_write=lambda: record(key),
                ),
                "put_from",
                key,
            )
        _ = value.owner
        return value.size

    def put_registered_device_tensor(
        self,
        key: str,
        value: _TensorPayload,
        chunk_bytes: int,
        config: Any = None,
    ) -> tuple[dict[str, Any], list[str]]:
        put_from = getattr(self._store, "put_from", None)
        if not callable(put_from):
            raise RuntimeError("registered device PUT requires native put_from")
        metadata, ptr, nbytes, owner = _tensor_payload_parts(value)
        if ptr != value.tensor.data_ptr() or nbytes != value.tensor.nbytes:
            raise ValueError(
                "registered device PUT requires the original contiguous source"
            )
        # Complete producer work, including any caller-side contiguous copy,
        # before the external RDMA reader accesses the source allocation.
        _torch.cuda.current_stream(value.tensor.device).synchronize()
        headers = _split_view(memoryview(metadata), chunk_bytes)
        sizes = [len(part) for part in headers]
        sizes.extend(
            min(chunk_bytes, nbytes - offset)
            for offset in range(0, nbytes, chunk_bytes)
        )
        keys = [f"{key}/chunk/{index}" for index in range(len(sizes))]
        options = {"require_direct": True}
        if config is not None:
            options["config"] = _config_for_grouped_keys(config, 1)
        with self._track_tensor_writes() as record:
            self._put_chunks_direct(
                keys[: len(headers)],
                headers,
                config,
                on_chunk_attempt=record,
                cleanup_on_error=False,
            )
            offset = 0
            for chunk_key, size in zip(keys[len(headers) :], sizes[len(headers) :]):
                record(chunk_key)
                _check_status(
                    put_from(chunk_key, ptr + offset, size, **options),
                    "put_from(require_direct=True)",
                    chunk_key,
                )
                offset += size
        # The native strict call drains on success and failure. Registration
        # remains the caller's; keep the actual codec owner through all calls.
        _ = owner
        return {
            "key": key,
            "bytes": len(metadata) + nbytes,
            "metadata_bytes": len(metadata),
            "chunks": [{"key": k, "bytes": size} for k, size in zip(keys, sizes)],
        }, keys

    def put_tensor_payload_direct(
        self,
        key: str,
        value: _TensorPayload,
        config: Any = None,
    ) -> dict[str, Any] | None:
        put_tensor = self._backend.tensor_put(config)
        if not callable(put_tensor):
            return None
        tensor = value.tensor
        nbytes = int(getattr(tensor, "nbytes", 0))
        metadata_bytes = self._backend.tensor_metadata_size()
        total_bytes = metadata_bytes + nbytes
        write_config = _config_for_grouped_keys(config, 1)
        with self._track_tensor_writes() as record:
            record(key)
            _check_status(
                _call_write_with_optional_config(
                    put_tensor, key, tensor, config=write_config
                ),
                "put_tensor",
                key,
            )
        return {
            "key": key,
            "kind": "tensor",
            "bytes": total_bytes,
            "dtype": str(getattr(tensor, "dtype", "")),
            "shape": list(getattr(tensor, "shape", ())),
            "chunks": [{"key": key, "bytes": total_bytes}],
            "metadata_bytes": metadata_bytes,
        }

    def put_tensor_payload_from_pool(
        self,
        key: str,
        value: _TensorPayload,
        config: Any = None,
    ) -> tuple[int, int] | None:
        # Only fall back before submission. A failed PUT may have committed.
        if self._buffer_pool is None:
            return None
        put_from = self._backend.pointer_put(config)
        if not callable(put_from):
            return None
        try:
            metadata, data_ptr, tensor_nbytes, owner = _host_tensor_payload_parts(value)
        except RuntimeError:
            return None
        total_bytes = len(metadata) + tensor_nbytes
        lease = self._try_acquire_pool_lease(self._buffer_pool, total_bytes)
        if lease is None:
            return None
        with self._track_tensor_writes() as record:
            try:
                with lease.buffer as view:
                    view[: len(metadata)] = metadata
                    if tensor_nbytes:
                        ctypes.memmove(
                            lease.ptr + len(metadata), data_ptr, tensor_nbytes
                        )
                _check_status(
                    _put_from_with_optional_config(
                        self._backend,
                        key,
                        lease.ptr,
                        total_bytes,
                        config,
                        before_write=lambda: record(key),
                    ),
                    "put_from",
                    key,
                )
                _ = owner
                return total_bytes, len(metadata)
            finally:
                lease.release()

    def batch_put_buffer_groups_from(
        self,
        chunk_keys: Sequence[str],
        chunk_groups: Sequence[Sequence[memoryview]],
        config: Any = None,
        pre_registered: bool = False,
    ) -> None:
        written_keys: list[str] = []
        try:
            self._put_buffer_groups_from_pool(
                chunk_keys,
                chunk_groups,
                config=config,
                pre_registered=pre_registered,
                on_chunk_attempt=written_keys.append,
            )
        except BaseException:
            _cleanup_keys(self._store, written_keys, strict=False)
            raise

    def _put_buffer_groups_from_pool(
        self,
        chunk_keys: Sequence[str],
        chunk_groups: Sequence[Sequence[memoryview]],
        config: Any = None,
        pre_registered: bool = False,
        *,
        on_chunk_attempt: Callable[[str], None] | None = None,
        stop_event: threading.Event | None = None,
    ) -> None:
        if not chunk_keys or (stop_event is not None and stop_event.is_set()):
            return
        batch_put_from = self._batch_put_from
        registered_put = pre_registered or (
            self._backend.prefer_registered_put
            and callable(batch_put_from)
            and self._has_buffer_registration_support()
            and all(len(group) == 1 for group in chunk_groups)
        )
        if registered_put:
            chunks = [group[0] for group in chunk_groups]
            prepared = [
                (
                    chunk,
                    int(np.frombuffer(chunk, dtype=np.uint8).ctypes.data),
                    len(chunk),
                )
                if pre_registered
                else _prepare_chunk_source_buffer(chunk)
                for chunk in chunks
            ]
            # Keep copied readonly sources alive until every synchronous write completes.
            ptrs = [item[1] for item in prepared]
            sizes = [item[2] for item in prepared]
            if stop_event is not None and stop_event.is_set():
                return
            with self._registered_buffers(ptrs, sizes, "bundle source", pre_registered):
                if stop_event is not None and stop_event.is_set():
                    return
                if callable(batch_put_from):

                    def record_batch_attempts() -> None:
                        if on_chunk_attempt is not None:
                            for key in chunk_keys:
                                on_chunk_attempt(key)

                    results = _batch_put_from_with_optional_config(
                        batch_put_from,
                        chunk_keys,
                        ptrs,
                        sizes,
                        config,
                        before_write=record_batch_attempts,
                    )
                    self._check_batch_put_results(results, chunk_keys, "batch_put_from")
                else:
                    for key, ptr, size in zip(chunk_keys, ptrs, sizes):
                        if stop_event is not None and stop_event.is_set():
                            return
                        _check_status(
                            _put_from_with_optional_config(
                                self._backend,
                                key,
                                ptr,
                                size,
                                config,
                                before_write=(
                                    None
                                    if on_chunk_attempt is None
                                    else lambda chunk_key=key: on_chunk_attempt(
                                        chunk_key
                                    )
                                ),
                            ),
                            "put_from",
                            key,
                        )
            return

        def put_chunk_direct(chunk_key: str, group: Sequence[memoryview]) -> None:
            if stop_event is not None and stop_event.is_set():
                return
            chunk = _flatten_buffer_group(group)
            if stop_event is not None and stop_event.is_set():
                return
            _check_status(
                _put_with_optional_config(
                    self._store,
                    chunk_key,
                    chunk,
                    config,
                    before_write=(
                        None
                        if on_chunk_attempt is None
                        else lambda key=chunk_key: on_chunk_attempt(key)
                    ),
                ),
                "put",
                chunk_key,
            )

        pool = self._ensure_buffer_pool() if callable(batch_put_from) else None
        if not callable(batch_put_from) or pool is None:
            for chunk_key, group in zip(chunk_keys, chunk_groups):
                if stop_event is not None and stop_event.is_set():
                    return
                put_chunk_direct(chunk_key, group)
            return
        sizes = [_buffer_group_nbytes(group) for group in chunk_groups]
        # Stream one chunk at a time: acquire -> memcpy -> put -> release.
        # This keeps pool pressure minimal and allows RDMA transfers to pipeline.
        for chunk_key, group, size in zip(chunk_keys, chunk_groups, sizes):
            if stop_event is not None and stop_event.is_set():
                return
            # Each pool lease maps to one physical key, so a single logical group id
            # stays length-1 for each batch_put_from call in this path.
            lease = self._try_acquire_pool_lease(pool, size)
            if lease is None:
                put_chunk_direct(chunk_key, group)
                continue
            try:
                if stop_event is not None and stop_event.is_set():
                    return
                _copy_memoryviews_to_lease(group, lease)
                if stop_event is not None and stop_event.is_set():
                    return
                results = _batch_put_from_with_optional_config(
                    batch_put_from,
                    [chunk_key],
                    [lease.ptr],
                    [size],
                    config,
                    before_write=(
                        None
                        if on_chunk_attempt is None
                        else lambda key=chunk_key: on_chunk_attempt(key)
                    ),
                )
                self._check_batch_put_results(results, [chunk_key], "batch_put_from")
            finally:
                lease.release()

    @staticmethod
    def _check_batch_put_results(
        results: Sequence[int], chunk_keys: Sequence[str], operation: str
    ) -> None:
        if len(results) != len(chunk_keys):
            raise RuntimeError(
                f"{operation} returned {len(results)} results for {len(chunk_keys)} chunks"
            )
        for chunk_key, status in zip(chunk_keys, results):
            _check_status(status, operation, chunk_key)

    def _put_chunks_direct(
        self,
        chunk_keys: Sequence[str],
        chunks: Iterable[memoryview],
        config: Any = None,
        *,
        on_chunk_attempt: Callable[[str], None] | None = None,
        cleanup_on_error: bool = True,
    ) -> list[str]:
        written_keys: list[str] = []

        def record_attempt(chunk_key: str) -> None:
            written_keys.append(chunk_key)
            if on_chunk_attempt is not None:
                on_chunk_attempt(chunk_key)

        try:
            for chunk_key, chunk in zip(chunk_keys, chunks):
                _check_status(
                    _put_with_optional_config(
                        self._store,
                        chunk_key,
                        chunk,
                        config,
                        before_write=lambda key=chunk_key: record_attempt(key),
                    ),
                    "put",
                    chunk_key,
                )
        except BaseException:
            if cleanup_on_error:
                _cleanup_keys(self._store, written_keys, strict=False)
            raise
        return list(chunk_keys)

    def _put_buffer_groups_parallel(
        self,
        chunk_keys: list[str],
        chunk_groups: list[Sequence[memoryview]],
        max_inflight_put: int,
        config: Any = None,
        pre_registered: bool = False,
    ) -> list[str]:
        groups = self._group_buffer_group_ranges(
            chunk_keys, chunk_groups, max_inflight_put
        )
        if not groups:
            return []
        futures: list[Future[None]] = []
        stop_event = threading.Event()
        cleanup_started = threading.Event()
        attempted_keys: set[str] = set()
        attempted_lock = threading.Lock()

        def run_group(
            group_keys: list[str],
            group_chunks: list[Sequence[memoryview]],
        ) -> None:
            local_attempted: list[str] = []

            def record_attempted_key(chunk_key: str) -> None:
                local_attempted.append(chunk_key)
                with attempted_lock:
                    attempted_keys.add(chunk_key)

            try:
                self._put_buffer_groups_from_pool(
                    group_keys,
                    group_chunks,
                    config,
                    pre_registered,
                    on_chunk_attempt=record_attempted_key,
                    stop_event=stop_event,
                )
            except BaseException:
                stop_event.set()
                raise
            finally:
                if cleanup_started.is_set() and local_attempted:
                    _cleanup_keys(self._store, local_attempted, strict=False)

        try:
            with ThreadPoolExecutor(
                max_workers=min(max_inflight_put, len(groups))
            ) as executor:
                try:
                    for group_keys, group_chunks in groups:
                        futures.append(
                            executor.submit(run_group, group_keys, group_chunks)
                        )
                    for future in as_completed(futures):
                        future.result()
                except BaseException:
                    stop_event.set()
                    for future in futures:
                        future.cancel()
                    raise
        except BaseException:
            stop_event.set()
            for future in futures:
                future.cancel()
            try:
                for future in futures:
                    if not future.cancelled():
                        try:
                            future.exception()
                        except CancelledError:
                            pass
            finally:
                cleanup_started.set()
                with attempted_lock:
                    keys_to_cleanup = [
                        chunk_key
                        for chunk_key in chunk_keys
                        if chunk_key in attempted_keys
                    ]
                _cleanup_keys(self._store, keys_to_cleanup, strict=False)
            raise
        return chunk_keys

    def _group_buffer_group_ranges(
        self,
        chunk_keys: Sequence[str],
        chunk_groups: Sequence[Sequence[memoryview]],
        max_inflight_put: int,
    ) -> list[tuple[list[str], list[Sequence[memoryview]]]]:
        if not chunk_keys:
            return []
        group_count = max(1, min(max_inflight_put, len(chunk_groups)))
        group_size = (len(chunk_groups) + group_count - 1) // group_count
        return [
            (
                list(chunk_keys[start : start + group_size]),
                list(chunk_groups[start : start + group_size]),
            )
            for start in range(0, len(chunk_groups), group_size)
        ]

    def _read_chunks_with_batch_get_into(
        self,
        chunks: Sequence[Mapping[str, Any]],
        offsets: Sequence[int],
        destination: bytearray | np.ndarray,
    ) -> bool:
        batch_get_into = self._batch_get_into
        if not callable(batch_get_into) or not self._has_buffer_registration_support():
            return False
        with self._registered_buffer(destination, "bundle payload") as base_ptr:
            keys = [chunk["key"] for chunk in chunks]
            ptrs = [base_ptr + offset for offset in offsets]
            sizes = [int(chunk["bytes"]) for chunk in chunks]
            read_sizes = batch_get_into(keys, ptrs, sizes)
            if len(read_sizes) != len(keys):
                raise RuntimeError(
                    f"batch_get_into returned {len(read_sizes)} results for {len(keys)} chunks"
                )
            for key, expected_size, actual_size in zip(keys, sizes, read_sizes):
                if actual_size != expected_size:
                    raise RuntimeError(
                        f"batch_get_into failed for {key}: expected {expected_size}, got {actual_size}"
                    )
        return True

    def _read_chunk_with_get(
        self,
        chunk: Mapping[str, Any],
        destination: bytearray | np.ndarray,
        offset: int,
    ) -> None:
        chunk_bytes = int(chunk["bytes"])
        if chunk_bytes == 0:
            return
        data = self._store.get(chunk["key"])
        if len(data) != chunk_bytes:
            raise RuntimeError(
                f"get failed for {chunk['key']}: expected {chunk_bytes} bytes, got {len(data)}"
            )
        destination[offset : offset + chunk_bytes] = data

    def _read_payload_range_into_registered_destination(
        self,
        chunks: Sequence[Mapping[str, Any]],
        destination: np.ndarray,
        byte_offset: int,
        byte_length: int,
        destination_pre_registered: bool,
    ) -> bool:
        if not self._has_buffer_registration_support():
            return False
        with self._registered_buffer(
            destination,
            "structured ndarray payload",
            pre_registered=destination_pre_registered,
        ) as base_ptr:
            return self._read_payload_range_into_raw_destination(
                chunks, base_ptr, byte_offset, byte_length
            )

    def _read_payload_ranges_into_registered_destination(
        self,
        chunks: Sequence[Mapping[str, Any]],
        destination: bytearray | np.ndarray,
        ranges: Sequence[tuple[int, int, int]],
    ) -> bool:
        if not self._has_buffer_registration_support():
            return False
        with self._registered_buffer(
            destination, "structured ranged payload"
        ) as base_ptr:
            return self._read_payload_ranges_into_raw_destination(
                chunks, base_ptr, ranges
            )

    def _read_payload_ranges_into_raw_destination(
        self,
        chunks: Sequence[Mapping[str, Any]],
        base_ptr: int,
        ranges: Sequence[tuple[int, int, int]],
        *,
        require_direct: bool = False,
    ) -> bool:
        get_into_ranges = self._get_into_ranges
        if not callable(get_into_ranges):
            return False
        fragments = []
        for source_offset, destination_offset, byte_length in ranges:
            fragments.extend(
                _payload_range_fragments(
                    chunks, source_offset, byte_length, destination_offset
                )
            )
        if not fragments:
            return True
        keys = [
            key
            for key, _chunk_size, _destination_offset, _source_offset, _size in fragments
        ]
        dst_offsets = [
            [destination_offset]
            for _key, _chunk_size, destination_offset, _source_offset, _size in fragments
        ]
        src_offsets = [
            [source_offset]
            for _key, _chunk_size, _destination_offset, source_offset, _size in fragments
        ]
        sizes = [
            [size]
            for _key, _chunk_size, _destination_offset, _source_offset, size in fragments
        ]
        arguments = ([base_ptr], [keys], [dst_offsets], [src_offsets], [sizes])
        results = (
            get_into_ranges(*arguments, require_direct=True)
            if require_direct
            else get_into_ranges(*arguments)
        )
        if len(results) != 1 or len(results[0]) != len(keys):
            raise RuntimeError(
                f"get_into_ranges returned invalid ranged result shape for {len(keys)} chunks"
            )
        for key, expected_sizes, actual_sizes in zip(keys, sizes, results[0]):
            if len(actual_sizes) != len(expected_sizes):
                raise RuntimeError(
                    f"get_into_ranges returned invalid ranged fragment count for {key}"
                )
            for expected_size, actual_size in zip(expected_sizes, actual_sizes):
                if actual_size != expected_size:
                    raise RuntimeError(
                        f"get_into_ranges failed for {key}: expected {expected_size}, got {actual_size}"
                    )
        return True

    def read_payload_range_into_pool_array(
        self,
        payload_spec: Mapping[str, Any],
        dtype: np.dtype[Any],
        shape: tuple[int, ...],
        byte_offset: int,
    ) -> np.ndarray | None:
        nbytes = (
            int(np.prod(shape, dtype=np.int64)) * dtype.itemsize
            if shape
            else dtype.itemsize
        )
        if nbytes == 0:
            return np.empty(shape, dtype=dtype)
        pool = self._ensure_buffer_pool()
        if pool is None:
            return None
        lease = self._try_acquire_pool_lease(pool, nbytes)
        if lease is None:
            return None
        owner = _PoolLeaseOwner(lease)
        try:
            if not self._read_payload_range_into_raw_destination(
                payload_spec["chunks"],
                lease.ptr,
                byte_offset,
                nbytes,
                allow_get_into=False,
            ):
                owner.release()
                return None
            return _PoolBackedNdarray(owner, dtype, shape)
        except Exception:
            owner.release()
            raise

    def _read_payload_range_into_raw_destination(
        self,
        chunks: Sequence[Mapping[str, Any]],
        base_ptr: int,
        byte_offset: int,
        byte_length: int,
        allow_get_into: bool = True,
        destination_offset: int = 0,
    ) -> bool:
        get_into = self._get_into
        if (
            allow_get_into
            and len(chunks) == 1
            and byte_offset == 0
            and callable(get_into)
        ):
            expected_size = int(chunks[0]["bytes"])
            if expected_size == byte_length:
                read_size = get_into(
                    chunks[0]["key"], base_ptr + destination_offset, expected_size
                )
                if read_size != expected_size:
                    raise RuntimeError(
                        f"get_into failed for {chunks[0]['key']}: expected {expected_size}, got {read_size}"
                    )
                return True
        get_into_ranges = self._get_into_ranges
        if not callable(get_into_ranges):
            return False
        fragments = _payload_range_fragments(
            chunks, byte_offset, byte_length, destination_offset
        )
        if not fragments:
            return True
        keys = [
            key
            for key, _chunk_size, _destination_offset, _source_offset, _size in fragments
        ]
        dst_offsets = [
            [fragment_destination_offset]
            for _key, _chunk_size, fragment_destination_offset, _source_offset, _size in fragments
        ]
        src_offsets = [
            [source_offset]
            for _key, _chunk_size, _destination_offset, source_offset, _size in fragments
        ]
        sizes = [
            [size]
            for _key, _chunk_size, _destination_offset, _source_offset, size in fragments
        ]
        results = get_into_ranges(
            [base_ptr], [keys], [dst_offsets], [src_offsets], [sizes]
        )
        if len(results) != 1 or len(results[0]) != len(keys):
            raise RuntimeError(
                f"get_into_ranges returned invalid ranged result shape for {len(keys)} chunks"
            )
        for key, expected_sizes, actual_sizes in zip(keys, sizes, results[0]):
            if len(actual_sizes) != len(expected_sizes):
                raise RuntimeError(
                    f"get_into_ranges returned invalid ranged fragment count for {key}"
                )
            for expected_size, actual_size in zip(expected_sizes, actual_sizes):
                if actual_size != expected_size:
                    raise RuntimeError(
                        f"get_into_ranges failed for {key}: expected {expected_size}, got {actual_size}"
                    )
        return True

    def _copy_payload_range_into_destination(
        self,
        chunks: Sequence[Mapping[str, Any]],
        destination: np.ndarray,
        byte_offset: int,
        byte_length: int,
    ) -> None:
        data = bytearray(byte_length)
        self._copy_payload_range_into_bytearray(chunks, data, byte_offset, byte_length)
        destination[:byte_length] = np.frombuffer(data, dtype=np.uint8)

    def _copy_payload_ranges_into_destination(
        self,
        chunks: Sequence[Mapping[str, Any]],
        destination: bytearray | np.ndarray,
        ranges: Sequence[tuple[int, int, int]],
    ) -> None:
        with (
            memoryview(destination) as destination_raw,
            destination_raw.cast("B") as destination_bytes,
        ):
            cached_key: str | None = None
            cached_view: memoryview | None = None
            try:
                for source_offset, destination_offset, byte_length in ranges:
                    for (
                        key,
                        chunk_size,
                        fragment_destination_offset,
                        fragment_source_offset,
                        size,
                    ) in _payload_range_fragments(
                        chunks, source_offset, byte_length, destination_offset
                    ):
                        if cached_view is None or key != cached_key:
                            data = self._store.get(key)
                            # cast("B") holds its own export of data's buffer, so
                            # releasing raw_view keeps data_view valid without
                            # retaining an extra export on data.
                            with memoryview(data) as raw_view:
                                data_view = raw_view.cast("B")
                            actual_size = len(data_view)
                            if actual_size != chunk_size:
                                data_view.release()
                                raise RuntimeError(
                                    f"get failed for {key}: expected {chunk_size} bytes, got {actual_size}"
                                )
                            if cached_view is not None:
                                cached_view.release()
                            cached_key = key
                            cached_view = data_view
                        destination_bytes[
                            fragment_destination_offset : fragment_destination_offset
                            + size
                        ] = cached_view[
                            fragment_source_offset : fragment_source_offset + size
                        ]
            finally:
                if cached_view is not None:
                    cached_view.release()

    def _copy_payload_range_into_bytearray(
        self,
        chunks: Sequence[Mapping[str, Any]],
        destination: bytearray,
        byte_offset: int,
        byte_length: int,
    ) -> None:
        for (
            key,
            chunk_size,
            destination_offset,
            source_offset,
            size,
        ) in _payload_range_fragments(chunks, byte_offset, byte_length):
            data = self._store.get(key)
            if len(data) != chunk_size:
                raise RuntimeError(
                    f"get failed for {key}: expected {chunk_size} bytes, got {len(data)}"
                )
            destination[destination_offset : destination_offset + size] = data[
                source_offset : source_offset + size
            ]

    def _register_buffers(
        self,
        buffer_ptrs: Sequence[int],
        sizes: Sequence[int],
        pre_registered: bool,
        label: str,
    ) -> list[int]:
        register_buffer = self._register_buffer
        unregister_buffer = self._unregister_buffer
        if pre_registered:
            return []
        if not (callable(register_buffer) and callable(unregister_buffer)):
            raise RuntimeError(f"register_buffer APIs are unavailable for {label}")
        registered_ptrs: list[int] = []
        try:
            for ptr, size in zip(buffer_ptrs, sizes):
                if size == 0:
                    continue
                register_status = register_buffer(ptr, size)
                if register_status == 0:
                    registered_ptrs.append(ptr)
                    continue
                if not _is_duplicate_buffer_registration(register_status):
                    _check_status(register_status, "register_buffer", label)
        except BaseException:
            self._unregister_buffers(registered_ptrs, label)
            raise
        return registered_ptrs

    def _unregister_buffers(self, registered_ptrs: Sequence[int], label: str) -> None:
        unregister_buffer = self._unregister_buffer
        if not callable(unregister_buffer):
            raise RuntimeError(f"unregister_buffer APIs are unavailable for {label}")
        for ptr in reversed(registered_ptrs):
            _check_status(unregister_buffer(ptr), "unregister_buffer", label)

    @contextmanager
    def _registered_buffers(
        self,
        buffer_ptrs: Sequence[int],
        sizes: Sequence[int],
        label: str,
        pre_registered: bool = False,
    ) -> Iterator[None]:
        registered_ptrs = self._register_buffers(
            buffer_ptrs, sizes, pre_registered, label
        )
        if not registered_ptrs:
            yield
            return
        succeeded = False
        try:
            yield
            succeeded = True
        finally:
            try:
                self._unregister_buffers(registered_ptrs, label)
            except Exception:
                if succeeded:
                    raise

    @contextmanager
    def _registered_buffer(
        self,
        destination: bytearray | np.ndarray,
        label: str,
        pre_registered: bool = False,
    ) -> Iterator[int]:
        base_ptr = _buffer_ptr(destination)
        with self._registered_buffers(
            [base_ptr], [_buffer_nbytes(destination)], label, pre_registered
        ):
            yield base_ptr

    def _resolve_buffer_group_put_mode(
        self,
        chunk_groups: Sequence[Sequence[memoryview]],
        transfer_policy: BundleTransferPolicy,
    ) -> Literal["batch", "parallel"]:
        if transfer_policy.put_mode == "parallel":
            return "parallel"
        if transfer_policy.put_mode == "batch":
            return "batch"
        if transfer_policy.max_inflight_put <= 1:
            return "batch"
        if len(chunk_groups) < AUTO_PARALLEL_MIN_CHUNKS:
            return "batch"
        total_bytes = sum(_buffer_group_nbytes(group) for group in chunk_groups)
        if total_bytes < AUTO_PARALLEL_MIN_BYTES:
            return "batch"
        if min(transfer_policy.max_inflight_put, len(chunk_groups)) < 2:
            return "batch"
        return "parallel"

    def _has_buffer_registration_support(self) -> bool:
        return callable(self._register_buffer) and callable(self._unregister_buffer)


def _prepare_matrix_read(
    name: str,
    payload_spec: Mapping[str, Any],
    field_spec: Mapping[str, Any],
    rows: range | tuple[int, ...],
    columns: slice,
    destination: Any,
    backend: StructuredStoreBackend,
) -> _MatrixRead:
    encoding = field_spec.get("encoding")
    shape = tuple(int(value) for value in field_spec["shape"])
    dtype = np.dtype(field_spec["dtype"]) if encoding == "ndarray" else None
    itemsize = dtype.itemsize if dtype is not None else int(field_spec["element_size"])
    metadata_bytes = (
        0 if dtype is not None else int(payload_spec.get("metadata_bytes", -1))
    )
    if (
        itemsize <= 0
        or metadata_bytes < 0
        or (dtype is None and metadata_bytes < backend.tensor_metadata_size())
    ):
        raise ValueError(f"DataProto matrix field {name!r} is missing range metadata")
    plan = plan_matrix_read(shape, itemsize, rows, columns, MAX_MATRIX_RANGES)
    start, stop, _step = columns.indices(shape[1])
    expected_bytes = metadata_bytes + shape[0] * shape[1] * itemsize
    if (
        expected_bytes > sys.maxsize
        or int(payload_spec.get("bytes", -1)) != expected_bytes
    ):
        raise ValueError(f"DataProto matrix field {name!r} payload size is invalid")
    ranges = ((0, 0, metadata_bytes),) if metadata_bytes else ()
    ranges += tuple(
        (metadata_bytes + source, metadata_bytes + output, size)
        for source, output, size in (plan.ranges or ())
    )
    if dtype is not None and destination is not None:
        if isinstance(destination, _RawDestinationBuffer) and destination.ptr <= 0:
            raise ValueError(f"DataProto matrix field {name!r} destination is invalid")
        destination = _resolve_ndarray_destination(name, destination, dtype, plan.shape)
    elif destination is not None:
        if not isinstance(
            destination, (_TensorObjectBufferPayload, _RawDestinationBuffer)
        ):
            raise ValueError(
                f"structured tensor member {name} only supports "
                "tensor_object_buffer or raw_destination destinations"
            )
        if destination.ptr <= 0 or destination.size < metadata_bytes + plan.nbytes:
            raise ValueError(f"DataProto matrix field {name!r} destination is invalid")
    return _MatrixRead(
        name,
        payload_spec,
        field_spec,
        dtype,
        rows,
        slice(start, stop),
        plan,
        ranges,
        metadata_bytes,
        destination,
        backend.deserialize_tensor,
    )


def _resolve_ndarray_destination(
    name: str,
    destination: Any,
    dtype: np.dtype[Any],
    shape: tuple[int, ...],
) -> np.ndarray:
    if destination is None:
        return np.empty(shape, dtype=dtype)
    if isinstance(destination, _RawDestinationBuffer):
        nbytes = int(np.prod(shape, dtype=np.int64)) * dtype.itemsize
        if destination.size < nbytes:
            raise ValueError(
                f"raw destination has {destination.size} bytes, expected at least {nbytes}"
            )
        _ = destination.owner
        return (
            np.ctypeslib.as_array(
                (ctypes.c_uint8 * nbytes).from_address(destination.ptr)
            )
            .view(dtype)
            .reshape(shape)
        )
    if not isinstance(destination, np.ndarray):
        raise TypeError(
            f"structured ndarray field {name} destination must be a numpy.ndarray or raw_destination"
        )
    if destination.dtype != dtype:
        raise ValueError(
            f"structured ndarray field {name} destination dtype mismatch: expected {dtype.str}, got {destination.dtype.str}"
        )
    if tuple(destination.shape) != shape:
        raise ValueError(
            f"structured ndarray field {name} destination shape mismatch: expected {shape}, got {tuple(destination.shape)}"
        )
    if not destination.flags["C_CONTIGUOUS"]:
        raise ValueError(
            f"structured ndarray field {name} destination must be C-contiguous"
        )
    if not destination.flags["WRITEABLE"]:
        raise ValueError(
            f"structured ndarray field {name} destination must be writeable"
        )
    return destination


def _resolve_ndarray_read_plan(
    shape: tuple[int, ...],
    dtype: np.dtype[Any],
    member_slice: StructuredMemberSlice | None,
) -> _NdarrayReadPlan:
    if member_slice is None:
        return _NdarrayReadPlan(
            dtype=dtype,
            full_shape=shape,
            output_shape=shape,
            byte_offset=0,
            byte_length=int(np.prod(shape, dtype=np.int64)) * dtype.itemsize
            if shape
            else dtype.itemsize,
            step=1,
            cover_row_count=shape[0] if shape else 1,
        )
    if member_slice.axis != 0:
        raise ValueError("structured ndarray slicing currently supports axis=0 only")
    if not shape:
        raise ValueError("structured ndarray slicing requires at least one dimension")
    total_rows = shape[0]
    start, end, step = _normalized_member_slice(member_slice, total_rows)
    row_width = dtype.itemsize * int(np.prod(shape[1:], dtype=np.int64))
    if start >= end:
        return _NdarrayReadPlan(
            dtype=dtype,
            full_shape=shape,
            output_shape=(0, *shape[1:]),
            byte_offset=start * row_width,
            byte_length=0,
            step=step,
            cover_row_count=0,
        )
    selected_count = 1 + (end - 1 - start) // step
    cover_start = start
    cover_end = start + (selected_count - 1) * step + 1
    return _NdarrayReadPlan(
        dtype=dtype,
        full_shape=shape,
        output_shape=(selected_count, *shape[1:]),
        byte_offset=cover_start * row_width,
        byte_length=(cover_end - cover_start) * row_width,
        step=step,
        cover_row_count=cover_end - cover_start,
    )


def _normalized_member_slice(
    member_slice: StructuredMemberSlice, total_rows: int
) -> tuple[int, int, int]:
    if member_slice.step <= 0:
        raise ValueError("structured ndarray slicing step must be positive")
    return slice(member_slice.start, member_slice.end, member_slice.step).indices(
        total_rows
    )


def _select_nested_tensor_rows(value: Any, indices: Sequence[int]) -> Any:
    rows = value.unbind()
    selected = [rows[int(index)] for index in indices]
    if selected:
        result = _torch.nested.as_nested_tensor(selected, layout=value.layout)
    else:
        offsets = _torch.zeros(
            1,
            dtype=value.offsets().dtype,
            device=value.offsets().device,
        )
        result = _torch.nested.nested_tensor_from_jagged(
            value.values()[:0], offsets=offsets
        )
    if hasattr(value, "_ragged_idx"):
        result._ragged_idx = value._ragged_idx
    return result


def _bytes_view(value: Any, name: str) -> memoryview:
    try:
        view = memoryview(value)
    except TypeError as error:
        raise TypeError(
            f"{name} must be bytes-like, got {type(value).__name__}"
        ) from error
    if not view.contiguous:
        view = memoryview(bytes(view))
    return view.cast("B")


def _prepare_chunk_source_buffer(chunk: memoryview) -> tuple[Any, int, int]:
    if len(chunk) == 0:
        copied = ctypes.create_string_buffer(0)
        return copied, ctypes.addressof(copied), 0
    if chunk.c_contiguous and not chunk.readonly:
        return chunk, ctypes.addressof(ctypes.c_char.from_buffer(chunk)), len(chunk)
    copied = ctypes.create_string_buffer(bytes(chunk))
    return copied, ctypes.addressof(copied), len(chunk)


def _buffer_ptr(value: bytearray | np.ndarray) -> int:
    return ctypes.addressof(ctypes.c_char.from_buffer(value))


def _buffer_nbytes(value: bytearray | np.ndarray) -> int:
    if isinstance(value, np.ndarray):
        return int(value.nbytes)
    return len(value)


def _split_view(view: memoryview, chunk_bytes: int) -> list[memoryview]:
    if len(view) == 0:
        return [view]
    return [
        view[start : start + chunk_bytes] for start in range(0, len(view), chunk_bytes)
    ]


def _split_multi_buffer_payload(
    buffers: Sequence[memoryview], chunk_bytes: int
) -> list[list[memoryview]]:
    if len(buffers) == 1:
        return [[chunk] for chunk in _split_view(buffers[0], chunk_bytes)]
    groups: list[list[memoryview]] = []
    current: list[memoryview] = []
    current_bytes = 0
    for buffer in buffers:
        offset = 0
        while offset < len(buffer):
            remaining = chunk_bytes - current_bytes
            part = buffer[offset : offset + remaining]
            current.append(part)
            current_bytes += len(part)
            offset += len(part)
            if current_bytes == chunk_bytes:
                groups.append(current)
                current = []
                current_bytes = 0
    if current:
        groups.append(current)
    return groups


def _buffer_group_nbytes(buffers: Sequence[memoryview]) -> int:
    return sum(len(buffer) for buffer in buffers)


def _flatten_buffer_group(buffers: Sequence[memoryview]) -> memoryview:
    return buffers[0] if len(buffers) == 1 else memoryview(b"".join(buffers))


def _copy_memoryviews(buffers: Sequence[memoryview], destination: memoryview) -> None:
    destination_bytes = destination.cast("B")
    offset = 0
    for buffer in buffers:
        source_bytes = buffer.cast("B")
        n = len(source_bytes)
        if n == 0:
            continue
        destination_bytes[offset : offset + n] = source_bytes
        offset += n


def _copy_memoryviews_to_lease(buffers: Sequence[memoryview], lease: Any) -> None:
    copy_from_buffers = getattr(lease, "copy_from_buffers", None)
    if callable(copy_from_buffers):
        copy_from_buffers(buffers)
        return
    view = lease.buffer
    try:
        _copy_memoryviews(buffers, view)
    finally:
        view.release()


def _chunk_offsets(chunks: Sequence[Mapping[str, Any]]) -> list[int]:
    offsets = [0]
    for chunk in chunks[:-1]:
        offsets.append(offsets[-1] + int(chunk["bytes"]))
    return offsets


def _payload_range_fragments(
    chunks: Sequence[Mapping[str, Any]],
    byte_offset: int,
    byte_length: int,
    destination_offset: int = 0,
    max_fragments: int | None = None,
    chunk_starts: Sequence[int] | None = None,
) -> list[tuple[str, int, int, int, int]]:
    fragments: list[tuple[str, int, int, int, int]] = []
    read_end = byte_offset + byte_length
    first = max(0, bisect_right(chunk_starts, byte_offset) - 1) if chunk_starts else 0
    chunk_offset = chunk_starts[first] if chunk_starts else 0
    for index in range(first, len(chunks)):
        if chunk_offset >= read_end:
            break
        chunk = chunks[index]
        chunk_size = int(chunk["bytes"])
        chunk_end = chunk_offset + chunk_size
        overlap_start = max(byte_offset, chunk_offset)
        overlap_end = min(read_end, chunk_end)
        if overlap_start < overlap_end:
            fragments.append(
                (
                    chunk["key"],
                    chunk_size,
                    destination_offset + overlap_start - byte_offset,
                    overlap_start - chunk_offset,
                    overlap_end - overlap_start,
                )
            )
            if max_fragments is not None and len(fragments) >= max_fragments:
                break
        chunk_offset = chunk_end
    return fragments


def _validate_chunk_bytes(chunk_bytes: int) -> int:
    if chunk_bytes <= 0:
        raise ValueError("chunk_bytes must be positive")
    return chunk_bytes


def _normalize_key_prefix(key_prefix: str) -> str:
    prefix = key_prefix.strip("/")
    if not prefix or any(ord(char) < 32 for char in prefix):
        raise ValueError("key_prefix must be a non-empty key prefix")
    return prefix


def _validate_key_segment(value: str, name: str) -> None:
    if (
        not isinstance(value, str)
        or not value
        or "/" in value
        or any(ord(char) < 32 for char in value)
    ):
        raise ValueError(f"invalid bundle {name}: {value!r}")


def _encode_manifest(manifest: Mapping[str, Any]) -> bytes:
    return _encode_json_dict(manifest, "bundle manifest")


def _decode_manifest(payload: bytes) -> dict[str, Any]:
    return _decode_json_dict(payload, "bundle manifest")


def _normalize_structured_metadata(metadata: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(metadata, Mapping):
        raise TypeError("structured metadata must be a mapping")
    normalized = dict(metadata)
    if STRUCTURED_FIELD_SPECS_KEY in normalized:
        raise ValueError(
            f"structured metadata key {STRUCTURED_FIELD_SPECS_KEY!r} is reserved"
        )
    if not isinstance(normalized.get("layout", "structured"), str):
        raise ValueError("structured metadata layout must be a string")
    normalized.setdefault("layout", "structured")
    return normalized


def _encode_structured_fields(
    metadata: Mapping[str, Any],
    fields: Mapping[str, Any],
    field_schemas: Optional[Mapping[str, FieldSchema]] = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    normalized_metadata = _normalize_structured_metadata(metadata)
    field_specs: dict[str, Any] = {}
    encoded_fields: dict[str, Any] = {}
    schemas = field_schemas or {}
    if unknown := set(schemas) - set(fields):
        raise ValueError(
            f"schemas reference unknown structured members: {sorted(unknown)}"
        )
    for name, value in fields.items():
        _validate_key_segment(name, "buffer name")
        spec, encoded_value = _encode_structured_field(value)
        schema = schemas.get(name)
        if schema is not None and schema.direct_alignment is not None:
            if spec.get("encoding") != "torch_tensor" or spec.get("nested"):
                raise ValueError(
                    "direct_alignment requires a dense torch tensor member"
                )
            if isinstance(encoded_value, _TensorPayload):
                tensor = encoded_value.tensor
                if (
                    tensor.layout != _torch.strided
                    or tensor.is_neg()
                    or tensor.is_conj()
                ):
                    raise ValueError(
                        "direct_alignment requires a strided tensor without unresolved view flags"
                    )
                if tensor.dim() == 0 or not _has_tensor_codec_helpers():
                    raise ValueError(
                        "direct_alignment requires the native tensor payload codec; torch_save fallback is unsupported"
                    )
                encoded_value = _TensorPayload(
                    tensor=tensor, direct_alignment=schema.direct_alignment
                )
            spec["direct_alignment"] = schema.direct_alignment
        field_specs[name] = spec
        encoded_fields[name] = encoded_value
    if field_specs:
        normalized_metadata[STRUCTURED_FIELD_SPECS_KEY] = field_specs
    return normalized_metadata, encoded_fields


def tensor_object_buffer(
    ptr: int, size: int, owner: Any = None, batch_size: int | None = None
) -> _TensorObjectBufferPayload:
    return _TensorObjectBufferPayload(
        ptr=int(ptr), size=int(size), owner=owner, batch_size=batch_size
    )


def raw_destination(
    ptr: int, size: int, owner: Any = None, *, pre_registered: bool = False
) -> _RawDestinationBuffer:
    return _RawDestinationBuffer(
        ptr=int(ptr), size=int(size), owner=owner, pre_registered=pre_registered
    )


def _encode_structured_field(value: Any) -> tuple[dict[str, Any], Any]:
    if isinstance(value, _TensorObjectBufferPayload):
        return {"encoding": "torch_tensor"}, value
    if isinstance(value, _TensorPayload):
        return _encode_torch_tensor_field(value.tensor)
    if isinstance(value, (_DirectCopyPayload, _MultiBufferPayload)):
        if value.dtype is not None and value.shape is not None:
            return {
                "encoding": "ndarray",
                "dtype": value.dtype,
                "shape": list(value.shape),
            }, value
        return {"encoding": "bytes"}, value
    if _torch is not None and isinstance(value, _torch.Tensor):
        return _encode_torch_tensor_field(value)
    if isinstance(value, np.ndarray):
        # np.ascontiguousarray promotes 0-D inputs to shape (1,).
        # Keep the original shape in metadata and use array for payload bytes.
        array = np.ascontiguousarray(value)
        return {
            "encoding": "ndarray",
            "dtype": array.dtype.str,
            "shape": list(value.shape),
        }, array.view(np.uint8).reshape(-1)
    return {"encoding": "bytes"}, value


def _encode_torch_tensor_field(value: Any) -> tuple[dict[str, Any], Any]:
    if value.is_nested:
        if value.layout != _torch.jagged:
            raise ValueError(
                "structured nested tensor fields require torch.jagged layout"
            )
        return _encode_nested_tensor_field(value)
    return {
        "encoding": "torch_tensor",
        "dtype": str(value.dtype),
        "shape": list(value.shape),
        "element_size": int(value.element_size()),
    }, _TensorPayload(tensor=value)


def _host_tensor_payload_parts(value: _TensorPayload) -> tuple[bytes, int, int, Any]:
    # Host memcpy/string_at cannot dereference a device pointer. Native PUT
    # keeps the original tensor and bypasses this snapshot.
    if value.tensor.device.type != "cpu":
        value = _TensorPayload(value.tensor.cpu(), value.direct_alignment)
    return _tensor_payload_parts(value)


def _tensor_payload_parts(value: _TensorPayload) -> tuple[bytes, int, int, Any]:
    metadata, data_ptr, tensor_nbytes, owner = _tensor_codec_helper(
        "_serialize_tensor"
    )(value.tensor)
    return bytes(metadata), int(data_ptr), int(tensor_nbytes), owner


def _encode_recursive_if_structured(
    path: str, values: list[Any]
) -> "_EncodedStructuredLeaf | None":
    leaves: list[_InferredLeaf] = []
    nodes: list[_InferredNode] = []
    infer_structure(path, values, leaves, nodes)
    if not nodes or not any(
        (
            leaf.decision.codec == "typed_ragged"
            and leaf.decision.metadata.get("recursive_source") == "ndarray"
        )
        or leaf.decision.codec
        in {"ragged_tensor", "bytes_ragged", "media_bytes", "media_list_ragged"}
        for leaf in leaves
    ):
        return None
    payload: dict[str, Any] = {}
    node_specs: list[dict[str, Any]] = []
    for node_id, node in enumerate(nodes):
        spec: dict[str, Any] = {
            "id": node_id,
            "path": node.path,
            "node_type": node.node_type,
            "children": list(node.children),
        }
        missing_payload_name = f"node.{node_id}.missing"
        payload[missing_payload_name] = np.asarray(
            [
                _lookup_structured_path(value, path, node.path) is MISSING
                for value in values
            ],
            dtype=np.bool_,
        )
        spec["missing_payload"] = missing_payload_name
        if node.row_mask is not None:
            payload_name = f"node.{node_id}.row_mask"
            payload[payload_name] = np.asarray(node.row_mask, dtype=np.bool_)
            spec["row_mask_payload"] = payload_name
        if node.lengths is not None:
            payload_name = f"node.{node_id}.lengths"
            payload[payload_name] = np.asarray(node.lengths, dtype=np.int64)
            spec["lengths_payload"] = payload_name
        node_specs.append(spec)

    leaf_specs: list[dict[str, Any]] = []
    for leaf_id, leaf in enumerate(leaves):
        missing = np.asarray(
            [isinstance(value, _Missing) for value in leaf.values], dtype=np.bool_
        )
        codec_values = [
            None if is_missing else value
            for is_missing, value in zip(missing, leaf.values)
        ]
        decision = leaf.decision
        if not decision.accepted and all(
            value is None or isinstance(value, _Missing) for value in leaf.values
        ):
            decision = _CodecDecision(
                True, "json_ragged", "all rows are null or missing", "json"
            )
        encoded = _encode_with_schema(
            leaf.path,
            np.asarray(
                _normalize_values_for_fallback_codec(codec_values, decision.codec),
                dtype=object,
            ),
            FieldSchema(codec=decision.codec, metadata=decision.metadata),
        )
        leaf_payload_members: dict[str, str] = {}
        for payload_name, payload_value in encoded.payload.items():
            recursive_payload_name = f"leaf.{leaf_id}.{payload_name}"
            payload[recursive_payload_name] = payload_value
            leaf_payload_members[payload_name] = recursive_payload_name
        missing_payload_name = f"leaf.{leaf_id}.missing"
        payload[missing_payload_name] = missing
        leaf_payload_members["missing"] = missing_payload_name
        leaf_specs.append(
            {
                "id": leaf_id,
                "path": leaf.path,
                "codec": encoded.codec,
                "rows": encoded.rows,
                "metadata": encoded.metadata,
                "payload_members": leaf_payload_members,
            }
        )
    return _EncodedStructuredLeaf(
        codec="structured_recursive",
        rows=len(values),
        payload=payload,
        metadata={
            "schema_source": "inferred_from_runtime_values",
            "structure_version": 1,
            "root_path": path,
            "nodes": node_specs,
            "leaves": leaf_specs,
        },
    )


def _encode_with_fallback(path: str, value: np.ndarray) -> "_EncodedStructuredLeaf":
    """Encode using safe type-based fallbacks, with recursive expansion for structured rows."""
    values = list(value)
    errors: list[str] = []
    try:
        recursive = _encode_recursive_if_structured(path, values)
        if recursive is not None:
            return recursive
    except _ENCODING_FALLBACK_ERRORS as error:
        errors.append(f"structured_recursive: {error}")
    decision = _choose_leaf_codec(values)
    codecs = [decision.codec]
    for codec in ("msgpack_ragged", "json_ragged"):
        if codec not in codecs:
            codecs.append(codec)
    for codec in codecs:
        metadata = dict(decision.metadata or {}) if codec == decision.codec else {}
        codec_values = _normalize_values_for_fallback_codec(values, codec)
        codec_array = np.asarray(codec_values, dtype=object)
        try:
            return _encode_with_schema(
                path, codec_array, FieldSchema(codec=codec, metadata=metadata)
            )
        except _ENCODING_FALLBACK_ERRORS as error:
            errors.append(f"{codec}: {error}")
    raise ValueError(
        f"unable to infer a safe codec for structured non-tensor field {path!r}; "
        f"tried {errors}"
    )


def _normalize_values_for_fallback_codec(values: list[Any], codec: str) -> list[Any]:
    if codec in {"msgpack_ragged", "json_ragged"}:
        return [_normalize_structured_scalar(value) for value in values]
    return values


def _normalize_structured_scalar(value: Any) -> Any:
    if isinstance(value, np.ndarray):
        if value.dtype == object:
            # Object ndarrays do not have a stable contiguous typed representation.
            # For generic fallbacks, materialize their Python shape once so msgpack/json
            # can preserve the logical nested values instead of treating the object array
            # as a numeric ragged buffer.
            return _normalize_structured_scalar(value.tolist())
        return value.tolist()
    if isinstance(value, np.generic):
        return value.item()
    if isinstance(value, Mapping):
        return {key: _normalize_structured_scalar(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_normalize_structured_scalar(item) for item in value]
    return value


def _encode_typed_ragged_regular_ndarray_rows(
    values: list[Any], dtype: np.dtype[Any]
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    row_count = len(values)
    if row_count < 2:
        return None
    first = values[0]
    if (
        not isinstance(first, np.ndarray)
        or first.dtype != dtype
        or not first.flags.c_contiguous
    ):
        return None
    shape = first.shape
    for value in values[1:]:
        if (
            not isinstance(value, np.ndarray)
            or value.dtype != dtype
            or not value.flags.c_contiguous
            or value.shape != shape
        ):
            return None

    row_elems = int(first.size)
    total_elems = row_count * row_elems
    if row_elems:
        flat_arrays = [value.reshape(-1) for value in values]
        if _concat_arrays_into is not None:
            data = _DirectCopyPayload.from_flat_arrays(flat_arrays, dtype, total_elems)
        else:
            data = _MultiBufferPayload(
                buffers=tuple(memoryview(flat.data).cast("B") for flat in flat_arrays),
                owners=tuple(flat_arrays),
                dtype=np.dtype(dtype).str,
                shape=(total_elems,),
            )
    else:
        data = np.asarray(values, dtype=dtype).reshape(-1)
    offsets = np.arange(row_count + 1, dtype=np.int64) * row_elems
    nulls = np.zeros(row_count, dtype=np.bool_)
    max_ndim = int(first.ndim)
    if max_ndim == 0:
        shapes = np.zeros((row_count, 1), dtype=np.int64)
        ndims = np.zeros(row_count, dtype=np.int16)
    else:
        shapes = np.empty((row_count, max_ndim), dtype=np.int64)
        shapes[:] = shape
        ndims = np.full(row_count, max_ndim, dtype=np.int16)
    return (
        {
            "data": data,
            "offsets": offsets,
            "shapes": shapes,
            "ndims": ndims,
            "nulls": nulls,
        },
        {
            "dtype": str(dtype),
            "max_ndim": max_ndim,
            "shape_policy": "ragged",
            "row_format": "ndarray",
            "ndarray_rows": None,
            "physical_layout": "contiguous_flat",
        },
    )


def _encode_typed_ragged_ndarray_rows(
    values: list[Any], dtype: np.dtype[Any]
) -> tuple[dict[str, Any], dict[str, Any]] | None:
    regular_encoded = _encode_typed_ragged_regular_ndarray_rows(values, dtype)
    if regular_encoded is not None:
        return regular_encoded

    row_count = len(values)
    if row_count == 0:
        return None

    nulls = np.empty(row_count, dtype=np.bool_)
    lengths = np.empty(row_count, dtype=np.int64)
    arrays: list[np.ndarray] = []
    tail_shape: tuple[int, ...] | None = None
    row_ndim: int | None = None
    tail_compatible = True
    saw_scalar = False
    saw_non_scalar = False

    for row, value in enumerate(values):
        if value is None:
            nulls[row] = True
            lengths[row] = 0
            continue
        if not isinstance(value, np.ndarray):
            return None

        array = _as_contiguous_array_preserve_ndim(value, dtype)
        arrays.append(array)
        nulls[row] = False
        lengths[row] = array.size
        if array.ndim == 0:
            saw_scalar = True
            if saw_non_scalar:
                tail_compatible = False
            continue

        saw_non_scalar = True
        if saw_scalar:
            tail_compatible = False
        current_tail = array.shape[1:]
        if tail_shape is None:
            tail_shape = current_tail
            row_ndim = array.ndim
        elif array.ndim != row_ndim or current_tail != tail_shape:
            tail_compatible = False

    if (
        tail_compatible
        and tail_shape is not None
        and any(dim == 0 for dim in tail_shape)
    ):
        tail_compatible = False

    offsets = np.empty(row_count + 1, dtype=np.int64)
    offsets[0] = 0
    np.cumsum(lengths, out=offsets[1:])
    total_elems = int(offsets[-1])
    if len(arrays) == 1:
        flat = arrays[0].reshape(-1)
        data = _MultiBufferPayload(
            buffers=(memoryview(flat.data).cast("B"),),
            owners=(flat,),
            dtype=np.dtype(dtype).str,
            shape=(total_elems,),
        )
    elif total_elems:
        flat_arrays = [arr.reshape(-1) for arr in arrays]
        if _concat_arrays_into is not None:
            data = _DirectCopyPayload.from_flat_arrays(flat_arrays, dtype, total_elems)
        else:
            buffers = tuple(memoryview(flat.data).cast("B") for flat in flat_arrays)
            data = _MultiBufferPayload(
                buffers=buffers,
                owners=tuple(flat_arrays),
                dtype=np.dtype(dtype).str,
                shape=(total_elems,),
            )
    else:
        empty = np.empty(0, dtype=dtype)
        data = _MultiBufferPayload(
            buffers=(memoryview(empty.data).cast("B"),),
            owners=(empty,),
            dtype=np.dtype(dtype).str,
            shape=(0,),
        )

    if not arrays or saw_scalar and not saw_non_scalar:
        max_ndim = 0
    elif tail_compatible:
        max_ndim = int(row_ndim or 1)
    else:
        max_ndim = max(array.ndim for array in arrays)

    ndims = np.zeros(row_count, dtype=np.int16)
    if max_ndim == 0:
        shapes = np.zeros((row_count, 1), dtype=np.int64)
    elif tail_compatible:
        shapes = np.zeros((row_count, max_ndim), dtype=np.int64)
        tail = tail_shape or ()
        tail_elems = int(np.prod(tail, dtype=np.int64)) if tail else 1
        shapes[:, 0] = lengths // tail_elems
        if max_ndim > 1:
            shapes[:, 1:] = tail
        ndims[~nulls] = max_ndim
    else:
        shapes = np.zeros((row_count, max(max_ndim, 1)), dtype=np.int64)
        array_index = 0
        for row, is_null in enumerate(nulls):
            if bool(is_null):
                continue
            array = arrays[array_index]
            array_index += 1
            ndims[row] = array.ndim
            if array.ndim > 0:
                shapes[row, : array.ndim] = array.shape

    return (
        {
            "data": data,
            "offsets": offsets,
            "shapes": shapes,
            "ndims": ndims,
            "nulls": nulls,
        },
        {
            "dtype": str(dtype),
            "max_ndim": int(max_ndim),
            "shape_policy": "ragged",
            "row_format": "ndarray",
            "ndarray_rows": None,
            "physical_layout": "contiguous_flat",
        },
    )


def _as_contiguous_array_preserve_ndim(value: Any, dtype: np.dtype[Any]) -> np.ndarray:
    if (
        isinstance(value, np.ndarray)
        and value.dtype == dtype
        and value.flags.c_contiguous
    ):
        return value
    array = np.asarray(value, dtype=dtype)
    if array.flags.c_contiguous:
        return array
    return np.array(array, dtype=dtype, order="C", copy=True)


def _decode_typed_ragged_ndarray_rows_fast(
    data: np.ndarray,
    offsets: np.ndarray,
    shapes: np.ndarray,
    ndims: np.ndarray,
    nulls: np.ndarray,
    rows: int,
    metadata: Mapping[str, Any],
) -> list[Any] | None:
    # Returned ndarray rows are views into data; _OwnerBackedList preserves any
    # pool owner attached to that data for the lifetime of the row list.
    max_ndim = int(metadata.get("max_ndim", 0))
    owner = getattr(data, "_mooncake_pool_owner", None)
    source = data.view(np.ndarray) if isinstance(data, np.ndarray) else data
    has_nulls = bool(nulls.any())

    def attach_owner(values: list[Any]) -> list[Any]:
        if owner is None:
            return values
        return _OwnerBackedList(values, owner)

    if max_ndim == 1:
        if not has_nulls:
            row_width = _regular_offsets_width(offsets, rows)
            if row_width is not None:
                return attach_owner(list(source.reshape((rows, row_width))))
            begins = offsets[:-1].tolist()
            ends = offsets[1:].tolist()
            return attach_owner([source[b:e] for b, e in zip(begins, ends)])
        values: list[Any] = []
        for row, is_null in enumerate(nulls):
            if bool(is_null):
                values.append(None)
            else:
                begin = int(offsets[row])
                end = int(offsets[row + 1])
                values.append(source[begin:end])
        return attach_owner(values)

    if max_ndim <= 1 or rows == 0:
        return None

    non_null_rows = np.flatnonzero(~nulls)
    if non_null_rows.size == 0:
        return [None] * rows
    first_row = int(non_null_rows[0])
    if int(ndims[first_row]) != max_ndim:
        return None
    tail = tuple(int(v) for v in shapes[first_row, 1:max_ndim])
    if any(dim == 0 for dim in tail):
        return None
    for row in non_null_rows:
        row_index = int(row)
        if int(ndims[row_index]) != max_ndim:
            return None
        if tuple(int(v) for v in shapes[row_index, 1:max_ndim]) != tail:
            return None

    tail_elems = int(np.prod(tail, dtype=np.int64)) if tail else 1
    if tail_elems <= 0:
        return None
    if int(offsets[-1]) % tail_elems != 0:
        return None
    flat_rows = source.reshape((-1, *tail))
    first_axis_offsets = offsets // tail_elems

    if not has_nulls:
        row_width = _regular_offsets_width(first_axis_offsets, rows)
        if row_width is not None:
            return attach_owner(list(flat_rows.reshape((rows, row_width, *tail))))
        fa_begins = first_axis_offsets[:-1].tolist()
        fa_ends = first_axis_offsets[1:].tolist()
        return attach_owner([flat_rows[b:e] for b, e in zip(fa_begins, fa_ends)])
    values = []
    for row, is_null in enumerate(nulls):
        if bool(is_null):
            values.append(None)
        else:
            begin = int(first_axis_offsets[row])
            end = int(first_axis_offsets[row + 1])
            values.append(flat_rows[begin:end])
    return attach_owner(values)


def _regular_offsets_width(offsets: np.ndarray, rows: int) -> int | None:
    if rows <= 0 or int(offsets[0]) != 0:
        return None
    total = int(offsets[-1])
    if total < 0 or total % rows != 0:
        return None
    row_width = total // rows
    if not bool(np.all(offsets[1:] - offsets[:-1] == row_width)):
        return None
    return row_width


def _encode_msgpack_ragged_values(
    path: str, values: list[Any]
) -> tuple[dict[str, Any], dict[str, Any]]:
    row_count = len(values)
    offsets = np.empty(row_count + 1, dtype=np.int64)
    nulls = np.empty(row_count, dtype=np.bool_)
    offsets[0] = 0
    packer = _msgpack.Packer(use_bin_type=True, strict_types=True)
    buf = bytearray()
    try:
        for i, value in enumerate(values):
            if value is None:
                nulls[i] = True
                offsets[i + 1] = offsets[i]
            else:
                buf.extend(packer.pack(value))
                nulls[i] = False
                offsets[i + 1] = len(buf)
    except TypeError as exc:
        raise ValueError(
            f"unsupported structured non-tensor field {path}: "
            "msgpack codec cannot encode value"
        ) from exc
    return (
        {"data": buf, "offsets": offsets, "nulls": nulls},
        {},
    )


def _decode_msgpack_ragged_values(payload: dict[str, Any], rows: int) -> list[Any]:
    data = payload["data"]
    offsets = payload["offsets"]
    nulls = payload["nulls"]
    if len(offsets) != rows + 1:
        raise ValueError(
            f"msgpack_ragged offsets length {len(offsets)} does not match rows {rows}"
        )
    if len(nulls) != rows:
        raise ValueError(
            f"msgpack_ragged nulls length {len(nulls)} does not match rows {rows}"
        )
    raw_data = bytes(data) if not isinstance(data, bytes) else data
    if rows == 0 or not bool(nulls.any()):
        unpacker = _msgpack.Unpacker(raw=False, strict_map_key=False)
        unpacker.feed(raw_data)
        values = list(unpacker)
        if len(values) != rows:
            raise ValueError(
                f"msgpack_ragged decoded {len(values)} rows, expected {rows}"
            )
        return values
    unpacker = _msgpack.Unpacker(raw=False, strict_map_key=False)
    unpacker.feed(raw_data)
    non_null_iter = iter(unpacker)
    values = []
    for is_null in nulls:
        if bool(is_null):
            values.append(None)
        else:
            values.append(next(non_null_iter))
    return values


class _OwnerBackedList(list):
    def __init__(self, values: Sequence[Any], owner: Any) -> None:
        super().__init__(values)
        self._mooncake_pool_owner = owner


class _OwnerBackedObjectArray(np.ndarray):
    def __array_finalize__(self, obj: Any) -> None:
        if obj is not None:
            self._mooncake_pool_owner = getattr(obj, "_mooncake_pool_owner", None)

    def tolist(self) -> list[Any]:
        values = super().tolist()
        owner = getattr(self, "_mooncake_pool_owner", None)
        if owner is None:
            return values
        return _OwnerBackedList(values, owner)


def _object_array_from_decoded_values(values: list[Any]) -> np.ndarray:
    array = np.empty(len(values), dtype=object)
    array[:] = values
    owner = getattr(values, "_mooncake_pool_owner", None) or next(
        (getattr(v, "_mooncake_pool_owner", None) for v in values if v is not None),
        None,
    )
    if owner is None:
        return array
    result = array.view(_OwnerBackedObjectArray)
    result._mooncake_pool_owner = owner
    return result


def _has_tensor_codec_helpers() -> bool:
    module = _cpp_tensor_codec_module()
    return module is not None and all(
        callable(getattr(module, name, None))
        for name in ("_serialize_tensor", "_deserialize_tensor")
    )


def _torch_save_payload_bytes(value: Any) -> bytes:
    buffer = io.BytesIO()
    _torch.save(value, buffer)
    return buffer.getvalue()


def _deserialize_torch_save_payload(payload: bytes) -> Any:
    return _torch.load(io.BytesIO(payload), weights_only=True)


def _encode_nested_tensor_field(value: Any) -> tuple[dict[str, Any], Any]:
    field_spec = {
        "encoding": "torch_tensor",
        "dtype": str(value.dtype),
        "nested": True,
        "format": "torch_save",
    }
    values = value.values()
    offsets = value.offsets()
    lengths = value.lengths()
    tensors = [values, offsets]
    if lengths is not None:
        tensors.append(lengths)

    if _has_tensor_codec_helpers() and all(
        tensor.device.type == "cpu" for tensor in tensors
    ):
        parts = [
            _tensor_payload_bytes(_TensorPayload(tensor=tensor))[0]
            for tensor in tensors
        ]
        field_spec.update(
            {
                "format": "tensor_parts",
                "part_bytes": [len(part) for part in parts],
                "has_lengths": lengths is not None,
                "ragged_idx": int(getattr(value, "_ragged_idx", 1)),
            }
        )
        return field_spec, _MultiBufferPayload(
            buffers=tuple(memoryview(part) for part in parts)
        )

    return field_spec, memoryview(_torch_save_payload_bytes(value))


def _deserialize_nested_tensor_payload(
    payload: bytes, field_spec: Mapping[str, Any]
) -> Any:
    payload_format = field_spec.get("format", "torch_save")
    if payload_format == "torch_save":
        value = _deserialize_torch_save_payload(payload)
        return _nested_tensor_from_parts(
            value.values(),
            value.offsets(),
            value.lengths(),
            int(getattr(value, "_ragged_idx", 1)),
        )
    if payload_format != "tensor_parts":
        raise ValueError(f"unsupported nested tensor payload format: {payload_format}")

    part_bytes = field_spec.get("part_bytes")
    expected_parts = 3 if field_spec.get("has_lengths") else 2
    if not isinstance(part_bytes, list) or len(part_bytes) != expected_parts:
        raise ValueError("nested tensor payload has invalid part metadata")

    tensors = []
    offset = 0
    for part_size in part_bytes:
        if (
            not isinstance(part_size, int)
            or isinstance(part_size, bool)
            or part_size <= 0
        ):
            raise ValueError("nested tensor payload has invalid part size")
        end = offset + int(part_size)
        if end > len(payload):
            raise ValueError("nested tensor payload is truncated")
        tensors.append(_deserialize_tensor_payload(payload[offset:end]))
        offset = end
    if offset != len(payload):
        raise ValueError("nested tensor payload has trailing bytes")

    return _nested_tensor_from_parts(
        tensors[0],
        tensors[1],
        tensors[2] if expected_parts == 3 else None,
        int(field_spec.get("ragged_idx", 1)),
    )


def _nested_tensor_from_parts(
    values: Any, offsets: Any, lengths: Any, ragged_idx: int
) -> Any:
    sequence_lengths = lengths if lengths is not None else offsets.diff()
    if sequence_lengths.numel():
        min_seqlen = int(sequence_lengths.min().item())
        max_seqlen = int(sequence_lengths.max().item())
    else:
        min_seqlen = max_seqlen = 0
    return _torch.nested.nested_tensor_from_jagged(
        values,
        offsets=offsets,
        lengths=lengths,
        jagged_dim=ragged_idx,
        min_seqlen=min_seqlen,
        max_seqlen=max_seqlen,
    )


def _plan_tensor_rows(shape, element_size, metadata_bytes, rows):
    """Plan payload ranges; encoded destinations add their header offset later."""
    output_shape = tuple(shape) if rows is None else (len(rows), *shape[1:])
    nbytes = math.prod(output_shape) * element_size
    row_bytes = math.prod(shape[1:]) * element_size
    if not nbytes:
        ranges = []
    elif rows is None:
        ranges = [(metadata_bytes, 0, nbytes)]
    elif isinstance(rows, range) and rows.step == 1:
        ranges = [(metadata_bytes + rows.start * row_bytes, 0, nbytes)]
    else:
        ranges = [
            (metadata_bytes + row * row_bytes, out * row_bytes, row_bytes)
            for out, row in enumerate(rows)
        ]
    return output_shape, nbytes, ranges


def _tensor_payload_bytes(value: _TensorPayload) -> tuple[bytes, int]:
    metadata, data_ptr, tensor_nbytes, _owner = _host_tensor_payload_parts(value)
    if tensor_nbytes == 0:
        return metadata, len(metadata)
    return metadata + ctypes.string_at(data_ptr, tensor_nbytes), len(metadata)


def _structured_field_specs(metadata: Mapping[str, Any]) -> dict[str, Any]:
    field_specs = metadata.get(STRUCTURED_FIELD_SPECS_KEY, {})
    if not isinstance(field_specs, dict):
        raise ValueError("structured field specs must be a dict")
    return field_specs


def _merge_structured_stage_metadata(
    old_metadata: Mapping[str, Any], new_metadata: Mapping[str, Any]
) -> dict[str, Any]:
    old_dataproto = old_metadata.get("dataproto")
    new_dataproto = new_metadata.get("dataproto")
    if old_dataproto != new_dataproto:
        raise ValueError("DataProto stage metadata mismatch during manifest merge")
    merged = dict(old_metadata)
    old_specs = dict(_structured_field_specs(old_metadata))
    new_specs = dict(_structured_field_specs(new_metadata))
    collisions = sorted(set(old_specs) & set(new_specs))
    if collisions:
        raise ValueError(f"structured members already exist: {collisions}")
    old_specs.update(new_specs)
    if old_specs:
        merged[STRUCTURED_FIELD_SPECS_KEY] = old_specs
    return merged


def _encode_structured_metadata(metadata: Mapping[str, Any]) -> bytes:
    return _encode_json_dict(metadata, "structured metadata")


def _decode_structured_metadata(payload: bytes) -> dict[str, Any]:
    return _decode_json_dict(payload, "structured metadata")


def _encode_json_dict(value: Mapping[str, Any], label: str) -> bytes:
    try:
        return json.dumps(value, separators=(",", ":")).encode("utf-8")
    except TypeError as error:
        raise TypeError(f"{label} must be JSON-serializable") from error


def _decode_json_dict(payload: bytes, label: str) -> dict[str, Any]:
    value = json.loads(payload.decode("utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"{label} must decode to a dict")
    return value


def _call_write_with_optional_config(fn: Any, *args: Any, config: Any = None) -> Any:
    if config is None:
        return fn(*args)
    return fn(*args, config=config)


_WRITE_CONFIG_COPY_FIELDS = (
    "data_type",
    "kv_cache_kinds",
    "dfs_replica_num",
    "shared_nvme_kv_replica_num",
    "group_ids",
    "session_ids",
    "residency_affinity_ids",
    "requester_self_id",
    "fabric_domain",
    "requester_placement",
    "preferred_hca_names",
    "per_key_preferred_hca_names",
    "nof_replica_num",
    "prefer_alloc_in_same_node",
    "preferred_nof_segments",
    "preferred_segment",
    "preferred_segments",
    "replica_num",
    "with_hard_pin",
    "soft_pin_action",
    "soft_pin_ttl_ms",
)


def _config_for_grouped_keys(config: Any, key_count: int) -> Any:
    """Expand logical per-key write metadata across physical Mooncake keys."""
    if config is None or key_count <= 0:
        return config
    kinds = getattr(config, "kv_cache_kinds", None)
    if kinds is not None:
        if len(kinds) != 1:
            raise ValueError(
                "config.kv_cache_kinds must contain exactly one logical kind"
            )
        if key_count != 1:
            config = _copy_write_config(config)
            config.kv_cache_kinds = [kinds[0]] * key_count
    for field_name in ("session_ids", "residency_affinity_ids"):
        ids = getattr(config, field_name, None)
        if ids is None:
            continue
        single_string = isinstance(ids, str)
        ids = [ids] if single_string else list(ids)
        if len(ids) != 1:
            raise ValueError(f"config.{field_name} must contain exactly one logical id")
        if key_count != 1 or single_string:
            config = _copy_write_config(config)
            setattr(config, field_name, ids * key_count)
    hca_hints = getattr(config, "per_key_preferred_hca_names", None)
    if hca_hints is not None:
        if len(hca_hints) != 1:
            raise ValueError(
                "config.per_key_preferred_hca_names must contain exactly one logical hint"
            )
        if key_count != 1:
            config = _copy_write_config(config)
            config.per_key_preferred_hca_names = [
                list(hca_hints[0]) for _ in range(key_count)
            ]
    group_ids = getattr(config, "group_ids", None)
    if group_ids is None:
        return config
    normalize_to_list = isinstance(group_ids, str)
    if normalize_to_list:
        group_ids = [group_ids]
    else:
        group_ids = list(group_ids)
    if not group_ids:
        ungrouped_config = _copy_write_config(config)
        ungrouped_config.group_ids = None
        return ungrouped_config
    if len(group_ids) != 1:
        raise ValueError(
            "structured object store config.group_ids must contain exactly one "
            "logical group id; it is expanded across internal Mooncake keys"
        )
    if key_count == 1 and not normalize_to_list:
        return config
    grouped_config = _copy_write_config(config)
    grouped_config.group_ids = [group_ids[0]] * key_count
    return grouped_config


def _copy_write_config(config: Any) -> Any:
    try:
        return copy.copy(config)
    except TypeError:
        pass
    try:
        copied = type(config)()
    except Exception as error:
        raise TypeError(
            "structured object store config must be copyable or default-constructible"
        ) from error
    for name in _WRITE_CONFIG_COPY_FIELDS:
        if not hasattr(config, name):
            continue
        try:
            value = getattr(config, name)
        except Exception:
            continue
        if isinstance(value, list):
            value = list(value)
        elif isinstance(value, tuple):
            value = tuple(value)
        try:
            setattr(copied, name, value)
        except Exception as error:
            raise TypeError(
                f"structured object store config field {name!r} is not writable"
            ) from error
    return copied


def _config_with_group_id(config: Any, group_id: str) -> Any:
    # Imported lazily at the sole call site so the planning and raw-read
    # helpers stay importable without a native store build, matching the
    # CPU contracts CI lane.
    from mooncake.store import ReplicateConfig

    configured_ids = getattr(_config_for_grouped_keys(config, 1), "group_ids", None)
    if configured_ids and configured_ids[0] and configured_ids[0] != group_id:
        raise ValueError("config.group_ids conflicts with the DataProto storage group")
    grouped_config = ReplicateConfig() if config is None else _copy_write_config(config)
    if not hasattr(grouped_config, "group_ids"):
        raise NotImplementedError(
            "structured DataProto groups require ReplicateConfig.group_ids; "
            "select the C++ Store backend"
        )
    grouped_config.group_ids = [group_id]
    return grouped_config


def _put_with_optional_config(
    store: BundleStore,
    key: str,
    value: Any,
    config: Any = None,
    *,
    before_write: Callable[[], None] | None = None,
) -> int:
    write_config = _config_for_grouped_keys(config, 1)
    if before_write is not None:
        before_write()
    return _call_write_with_optional_config(store.put, key, value, config=write_config)


def _put_from_with_optional_config(
    backend: StructuredStoreBackend,
    key: str,
    ptr: int,
    size: int,
    config: Any = None,
    *,
    before_write: Callable[[], None] | None = None,
) -> int:
    write_config = _config_for_grouped_keys(config, 1)
    put_from = backend.pointer_put(write_config)
    if callable(put_from):
        if before_write is not None:
            before_write()
        return _call_write_with_optional_config(
            put_from, key, ptr, size, config=write_config
        )
    raise RuntimeError("put_from is unavailable")


def _batch_put_from_with_optional_config(
    batch_put_from: Any,
    keys: Sequence[str],
    ptrs: Sequence[int],
    sizes: Sequence[int],
    config: Any = None,
    *,
    before_write: Callable[[], None] | None = None,
) -> Sequence[int]:
    key_list = list(keys)
    ptr_list = list(ptrs)
    size_list = list(sizes)
    write_config = _config_for_grouped_keys(config, len(key_list))
    if before_write is not None:
        before_write()
    return _call_write_with_optional_config(
        batch_put_from,
        key_list,
        ptr_list,
        size_list,
        config=write_config,
    )


def _check_status(status: Any, operation: str, key: str) -> None:
    if status not in (None, 0):
        raise RuntimeError(f"{operation} failed for {key}: {status}")


def _is_duplicate_buffer_registration(status: Any) -> bool:
    # Mooncake returns -600 when a caller-owned buffer is already registered.
    return status == -600


def _cleanup_keys(store: BundleStore, keys: Sequence[str], strict: bool) -> None:
    pending_keys = list(dict.fromkeys(keys))
    batch_remove = getattr(store, "batch_remove", None)
    if callable(batch_remove) and pending_keys:
        try:
            try:
                results = batch_remove(pending_keys, force=True)
            except TypeError:
                results = batch_remove(pending_keys)
            if len(results) != len(pending_keys):
                raise RuntimeError(
                    f"batch_remove returned {len(results)} results for {len(pending_keys)} keys"
                )
            failed_results = [
                (key, status)
                for key, status in zip(pending_keys, results)
                if status not in (None, 0, MISSING_OBJECT_ERROR)
            ]
            if not failed_results:
                return
            pending_keys = [key for key, _status in failed_results]
        except Exception:
            if strict:
                raise

    retry_errors = []
    for key in pending_keys:
        try:
            status = store.remove(key, force=True)
        except KeyError:
            continue
        except Exception:
            if strict:
                raise
            continue
        if status not in (None, 0, MISSING_OBJECT_ERROR):
            retry_errors.append((key, status))
    if retry_errors and strict:
        raise RuntimeError(
            f"failed to remove {len(retry_errors)} Mooncake keys: {retry_errors[:3]}"
        )


# ---------------------------------------------------------------------------
# Codec inference and recursive structure expansion
# ---------------------------------------------------------------------------

_INFER_MAX_STRUCT_KEYS = 64
_INFER_MAX_LIST_LEN = 8
_INFER_MAX_SAMPLE_ROWS = 128
_INFER_MAX_JSON_BYTES = 1 << 20
_INFER_MAX_DEPTH = 32

try:
    import torch as _torch
except Exception:  # pragma: no cover
    _torch = None  # type: ignore[assignment]


def _parse_torch_dtype(dtype_str: str) -> Any:
    """Parse torch dtype string (e.g. 'torch.float32') to torch.dtype object."""
    name = dtype_str.removeprefix("torch.")
    dtype = getattr(_torch, name, None)
    if dtype is None or not isinstance(dtype, _torch.dtype):
        raise ValueError(f"unknown torch dtype: {dtype_str}")
    return dtype


def _torch_dtype_to_numpy(dtype_str: str) -> np.dtype:
    """Convert value-preserving torch dtypes to numpy dtypes."""
    torch_dtype = _parse_torch_dtype(dtype_str)
    if torch_dtype == _torch.bfloat16:
        raise ValueError("torch.bfloat16 has no value-preserving numpy dtype")
    return _torch.empty(0, dtype=torch_dtype).numpy().dtype


@dataclass
class _CodecDecision:
    accepted: bool
    codec: str
    reason: str
    normalized_type: str
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class _InferredLeaf:
    path: str
    values: list[Any]
    decision: _CodecDecision


@dataclass
class _EncodedStructuredLeaf:
    codec: str
    rows: int
    payload: dict[str, Any]
    metadata: dict[str, Any]


class _Missing:
    """Sentinel for dict keys absent from a row (distinct from value-is-None)."""

    __slots__ = ()

    def __repr__(self) -> str:
        return "<MISSING>"


MISSING = _Missing()


@dataclass
class _InferredNode:
    path: str
    node_type: str
    children: list[Any]
    lengths: list[int] | None = None
    row_mask: list[bool] | None = None


def _non_null(values: list[Any]) -> list[Any]:
    return [v for v in values if v is not None and not isinstance(v, _Missing)]


def _is_pil_image(value: Any) -> bool:
    module = getattr(value.__class__, "__module__", None) or ""
    return module.startswith("PIL.") and hasattr(value, "save")


def _is_bytes_like(value: Any) -> bool:
    return isinstance(value, (bytes, bytearray, memoryview))


def _is_media_list(value: Any) -> bool:
    return isinstance(value, (list, tuple)) and all(
        _is_pil_image(item) or _is_bytes_like(item) for item in value
    )


def _can_media_list(values: list[Any]) -> _CodecDecision:
    nn = _non_null(values)
    if not nn:
        return _CodecDecision(
            False, "media_list_ragged", "all rows are null", "media list"
        )
    if not all(_is_media_list(v) for v in nn):
        return _CodecDecision(
            False, "media_list_ragged", "not all rows are media list", "media list"
        )
    if not any(len(v) > 0 for v in nn):
        return _CodecDecision(
            False, "media_list_ragged", "all media lists are empty", "media list"
        )
    return _CodecDecision(
        True, "media_list_ragged", "all non-null rows are media list", "media list"
    )


def _check_all(
    values: list[Any],
    predicate: Any,
    codec: str,
    normalized_type: str,
) -> _CodecDecision:
    nn = _non_null(values)
    if not nn:
        return _CodecDecision(False, codec, "all rows are null", normalized_type)
    if not all(predicate(v) for v in nn):
        return _CodecDecision(
            False, codec, f"not all rows are {normalized_type}", normalized_type
        )
    return _CodecDecision(
        True, codec, f"all non-null rows are {normalized_type}", normalized_type
    )


def _can_tensor(values: list[Any]) -> _CodecDecision:
    if _torch is None:
        return _CodecDecision(
            False, "ragged_tensor", "torch is not available", "torch.Tensor"
        )
    nn = _non_null(values)
    if not nn:
        return _CodecDecision(
            False, "ragged_tensor", "all rows are null", "torch.Tensor"
        )
    if not all(isinstance(v, _torch.Tensor) for v in nn):
        return _CodecDecision(
            False, "ragged_tensor", "not all rows are Tensor", "torch.Tensor"
        )
    dtypes = sorted({str(v.dtype) for v in nn})
    if len(dtypes) != 1:
        return _CodecDecision(
            False, "ragged_tensor", f"mixed dtypes: {dtypes}", "torch.Tensor"
        )
    ndims = {v.ndim for v in nn}
    if len(ndims) != 1:
        return _CodecDecision(
            False, "ragged_tensor", f"mixed dimensions: {ndims}", "torch.Tensor"
        )
    return _CodecDecision(
        True,
        "ragged_tensor",
        "all non-null rows are Tensor",
        "torch.Tensor",
        {"dtype": dtypes[0]},
    )


def _can_numeric_sequence(values: list[Any]) -> _CodecDecision:
    nn = _non_null(values)
    if not nn:
        return _CodecDecision(
            False, "typed_ragged", "all rows are null", "numeric sequence"
        )
    dtypes = []
    for v in nn:
        if isinstance(v, np.ndarray):
            arr = v
        elif isinstance(v, (list, tuple)):
            try:
                arr = np.asarray(v)
            except (ValueError, TypeError):
                return _CodecDecision(
                    False,
                    "typed_ragged",
                    "row cannot be converted to ndarray",
                    "numeric sequence",
                )
        else:
            return _CodecDecision(
                False, "typed_ragged", "row is not array-like", "numeric sequence"
            )
        if arr.dtype == object or not np.issubdtype(arr.dtype, np.number):
            return _CodecDecision(
                False,
                "typed_ragged",
                f"non-numeric dtype: {arr.dtype}",
                "numeric sequence",
            )
        dtypes.append(arr.dtype)
    try:
        dtype = np.result_type(*dtypes)
    except (TypeError, ValueError, OverflowError):
        return _CodecDecision(
            False, "typed_ragged", "cannot determine common dtype", "numeric sequence"
        )
    return _CodecDecision(
        True,
        "typed_ragged",
        "all rows promote to common numeric dtype",
        "numeric sequence",
        {"dtype": str(dtype)},
    )


def _can_numeric_scalar(values: list[Any]) -> _CodecDecision:
    nn = _non_null(values)
    if not nn:
        return _CodecDecision(False, "ndarray", "all rows are null", "numeric scalar")
    if not all(isinstance(v, (bool, int, float, np.number)) for v in nn):
        return _CodecDecision(
            False, "ndarray", "not all rows are numeric scalar", "numeric scalar"
        )
    try:
        dtype = np.result_type(*nn)
    except (TypeError, ValueError, OverflowError):
        return _CodecDecision(
            False, "ndarray", "cannot determine common dtype", "numeric scalar"
        )
    if not np.issubdtype(dtype, np.number) and not np.issubdtype(dtype, np.bool_):
        return _CodecDecision(
            False, "ndarray", f"non-numeric dtype: {dtype}", "numeric scalar"
        )
    return _CodecDecision(
        True,
        "ndarray",
        "all rows are numeric scalar",
        "numeric scalar",
        {"dtype": str(dtype)},
    )


def _can_msgpack(values: list[Any]) -> _CodecDecision:
    nn = _non_null(values)
    if not nn:
        return _CodecDecision(False, "msgpack_ragged", "all rows are null", "msgpack")
    if not all(isinstance(v, (dict, list, tuple)) for v in nn):
        return _CodecDecision(
            False, "msgpack_ragged", "not all rows are structured objects", "msgpack"
        )
    sampled_bytes = 0
    for i, v in enumerate(nn):
        try:
            encoded = _msgpack.packb(v, use_bin_type=True, strict_types=True)
        except (TypeError, ValueError, OverflowError):
            return _CodecDecision(
                False, "msgpack_ragged", "serialization failed", "msgpack"
            )
        if i < _INFER_MAX_SAMPLE_ROWS:
            sampled_bytes += len(encoded)
    if sampled_bytes > _INFER_MAX_JSON_BYTES:
        return _CodecDecision(
            False, "msgpack_ragged", "sampled payload too large", "msgpack"
        )
    return _CodecDecision(
        True, "msgpack_ragged", "all rows pass msgpack serialization", "msgpack"
    )


def _can_json(values: list[Any]) -> _CodecDecision:
    nn = _non_null(values)
    if not nn:
        return _CodecDecision(False, "json_ragged", "all rows are null", "json")
    sampled_bytes = 0
    for i, v in enumerate(nn):
        try:
            encoded = json.dumps(v, ensure_ascii=False, separators=(",", ":")).encode(
                "utf-8"
            )
        except (TypeError, ValueError, OverflowError, RecursionError):
            return _CodecDecision(False, "json_ragged", "serialization failed", "json")
        if i < _INFER_MAX_SAMPLE_ROWS:
            sampled_bytes += len(encoded)
    if sampled_bytes > _INFER_MAX_JSON_BYTES:
        return _CodecDecision(False, "json_ragged", "sampled payload too large", "json")
    return _CodecDecision(
        True, "json_ragged", "all rows pass JSON serialization", "json"
    )


def _choose_leaf_codec(values: list[Any]) -> _CodecDecision:
    nn = _non_null(values)
    if not nn:
        return _CodecDecision(False, "msgpack_ragged", "all rows are null", "msgpack")
    if _torch is not None and all(isinstance(value, _torch.Tensor) for value in nn):
        dtypes = {value.dtype for value in nn}
        if len(dtypes) != 1:
            return _CodecDecision(
                False,
                "ragged_tensor",
                f"mixed tensor dtype: {sorted(str(dtype) for dtype in dtypes)}",
                "torch.Tensor",
            )
        dtype = str(nn[0].dtype)
        return _CodecDecision(
            True,
            "ragged_tensor",
            "all non-null rows are Tensor",
            "torch.Tensor",
            {"dtype": dtype},
        )
    if all(_is_media_list(value) for value in nn):
        return _CodecDecision(
            True, "media_list_ragged", "all rows are media lists", "media list"
        )
    if all(isinstance(value, np.ndarray) for value in nn):
        if all(np.issubdtype(value.dtype, np.number) for value in nn):
            return _CodecDecision(
                True,
                "typed_ragged",
                "all rows are numeric ndarray",
                "numeric sequence",
                {"recursive_source": "ndarray"},
            )
        return _CodecDecision(
            False, "msgpack_ragged", "object ndarray rows", "python object"
        )
    if all(isinstance(value, (list, tuple)) for value in nn):
        try:
            arrays = [np.asarray(value) for value in nn]
            dtype = np.result_type(*_typed_ragged_row_dtypes(nn, arrays))
        except (TypeError, ValueError, OverflowError):
            dtype = None
        if dtype is not None and np.issubdtype(dtype, np.number):
            return _CodecDecision(
                True,
                "typed_ragged",
                "all rows are numeric sequences",
                "numeric sequence",
                {"dtype": str(dtype)},
            )
    if all(isinstance(value, (bool, int, float, np.number)) for value in nn):
        dtype = np.result_type(*nn)
        return _CodecDecision(
            True,
            "ndarray",
            "all rows are numeric scalar",
            "numeric scalar",
            {"dtype": str(dtype)},
        )
    if all(_is_bytes_like(value) for value in nn):
        return _CodecDecision(
            True, "bytes_ragged", "all rows are bytes-like", "bytes-like"
        )
    if all(_is_pil_image(value) for value in nn):
        return _CodecDecision(True, "media_bytes", "all rows are media", "media")
    if all(isinstance(value, str) for value in nn):
        return _CodecDecision(True, "utf8_ragged", "all rows are str", "str")
    if all(isinstance(value, (dict, list, tuple)) for value in nn):
        return _CodecDecision(
            True, "msgpack_ragged", "all rows are msgpack-like", "msgpack"
        )
    return _CodecDecision(False, "msgpack_ragged", "no codec matched", "python object")


def _try_expand_dict(values: list[Any]) -> list[str] | None:
    nn = _non_null(values)
    if not nn or not all(isinstance(v, dict) for v in nn):
        return None
    keys = {k for v in nn for k in v.keys()}
    if not all(isinstance(k, str) for k in keys) or len(keys) > _INFER_MAX_STRUCT_KEYS:
        return None
    return sorted(keys)


def _try_expand_list(values: list[Any]) -> tuple[int, list[int]] | None:
    nn = _non_null(values)
    if not nn or not all(isinstance(v, (list, tuple)) for v in nn):
        return None
    max_len = max(len(v) for v in nn)
    if max_len > _INFER_MAX_LIST_LEN:
        return None
    if not all(
        item is None or isinstance(item, (dict, list, tuple)) for v in nn for item in v
    ):
        return None
    lengths = [len(v) if isinstance(v, (list, tuple)) else 0 for v in values]
    return max_len, lengths


def _escape_key(key: str) -> str:
    return key.replace("\\", "\\\\").replace(".", "\\.").replace("[", "\\[")


def infer_structure(
    path: str,
    values: list[Any],
    leaves: list[_InferredLeaf],
    nodes: list[_InferredNode],
    *,
    _depth: int = 0,
) -> None:
    """Recursively expand *values* into leaves and interior nodes.

    *leaves* and *nodes* are output accumulators populated during recursion.
    Absent dict keys are represented as ``MISSING`` in child columns
    (distinct from ``None`` values).  Each interior node carries a
    ``row_mask`` that records which rows had a real parent container.
    """
    if _depth > _INFER_MAX_DEPTH:
        raise ValueError(
            f"infer_structure exceeded max depth {_INFER_MAX_DEPTH} at {path!r}"
        )
    dict_keys = _try_expand_dict(values)
    if dict_keys is not None:
        row_mask = [isinstance(v, dict) for v in values]
        nodes.append(_InferredNode(path, "dict", dict_keys, row_mask=row_mask))
        for key in dict_keys:
            child = [
                v.get(key, MISSING) if isinstance(v, dict) else None for v in values
            ]
            infer_structure(
                f"{path}.{_escape_key(key)}", child, leaves, nodes, _depth=_depth + 1
            )
        return
    list_result = _try_expand_list(values)
    if list_result is not None:
        max_len, lengths = list_result
        row_mask = [isinstance(v, (list, tuple)) for v in values]
        nodes.append(
            _InferredNode(
                path, "list", list(range(max_len)), lengths, row_mask=row_mask
            )
        )
        for index in range(max_len):
            child = [
                v[index]
                if isinstance(v, (list, tuple)) and index < len(v)
                else (MISSING if isinstance(v, (list, tuple)) else None)
                for v in values
            ]
            infer_structure(f"{path}[{index}]", child, leaves, nodes, _depth=_depth + 1)
        return
    leaves.append(_InferredLeaf(path, values, _choose_leaf_codec(values)))
