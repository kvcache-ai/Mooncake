"""Optional lazy external GPU/composite provider adapter for KVServe."""

from __future__ import annotations

from typing import Any

from ..contracts import (
    BufferSpan,
    CodecCapabilities,
    CompressedChunkResult,
    ExecutionRole,
    ResourceRequirements,
    validate_execution_role,
)
from ..errors import FormatMismatchError, UnsupportedCapabilityError
from ..formats import KV_CODEC_FORMAT_ID, StoreManifest, normalize_component


def _import_kvserve() -> Any:
    try:
        import kvserve_v1  # type: ignore[import-not-found]
    except ModuleNotFoundError as exc:
        raise UnsupportedCapabilityError(
            "Optional provider 'kvserve_v1' is not installed"
        ) from exc
    return kvserve_v1


def _span(buf: Any) -> BufferSpan:
    if buf is None:
        return (0, 0)
    return (int(buf.data_ptr()), int(buf.numel()) * int(buf.element_size()))


class KVServePagedProvider:
    """Lazy adapter presenting a KVServe runtime as ``PagedKVCodecProvider``."""

    capabilities = CodecCapabilities(
        format_id=KV_CODEC_FORMAT_ID,
        supported_paths=frozenset({"pd", "store"}),
        memory_domain="device",
        layout_mode="kv_paged",
        wire_framing="manifest_split",
        supports_decode_into=True,
        requires_registered_slots=True,
        requires_layout_metadata=True,
    )

    def __init__(self, runtime: Any) -> None:
        self.runtime = runtime

    @property
    def wire_profile(self) -> str:
        profile = getattr(self.runtime, "wire_profile", None)
        if not isinstance(profile, str) or not profile:
            raise RuntimeError("Bound runtime did not expose wire_profile")
        return profile

    @property
    def alternatives(self) -> tuple[str, ...]:
        alt = getattr(self.runtime, "standard_wire_profile", None)
        return (alt,) if isinstance(alt, str) and alt else ()

    def resource_requirements(
        self, cache_spec: Any, profile: Any, limits: Any = None
    ) -> ResourceRequirements:
        rt_mod = _import_kvserve().compression.runtime
        cfg = profile
        if isinstance(profile, dict):
            if "compression" not in profile and "raw_aggregate" not in profile:
                profile = {"compression": profile}
            cfg = rt_mod.CompressionConfig.from_extra_config(profile)
        plan = rt_mod.resource_requirements(cfg, cache_spec, **dict(limits or {}))
        return ResourceRequirements(
            int(getattr(plan, "reserved_bytes", 0)),
            int(getattr(plan, "workspace_bytes", 0)),
            int(getattr(plan, "slot_count", 0)),
            True,
        )

    def bind_kv_caches(
        self,
        kv_caches: Any,
        group_indices: dict[str, int],
        *,
        execution: ExecutionRole = "both",
    ) -> KVServePagedProvider:
        validate_execution_role(execution)
        self.runtime.bind_kv_caches(kv_caches, group_indices)
        return self

    def registered_memory(self) -> list[BufferSpan]:
        addrs, lengths = self.runtime.registered_memory()
        return [(int(a), int(n)) for a, n in zip(addrs, lengths, strict=True)]

    def slot_count(self) -> int:
        return len(self.runtime.slots)

    def slot_buffers(self, slot_id: int) -> tuple[BufferSpan, ...]:
        slot = self.runtime.slots[slot_id]
        return tuple(
            _span(b) for b in (slot.arena_a, slot.aux, getattr(slot, "raw_tail", None))
        )

    def plan_chunk(
        self,
        slot_id: int,
        blocks: list[list[int]],
        component: int | str,
        valid_tokens: dict[int, int],
    ) -> tuple[int, list[list[int]], int, dict[int, int]]:
        comp_id, _ = normalize_component(component)
        if comp_id not in (0, 1):
            raise ValueError(f"Expected K (0) or V (1), got {component!r}")
        return (slot_id, blocks, comp_id, valid_tokens)

    def requires_in_place_encode(self, plan: Any) -> bool:
        """Return True when a terminal raw tail needs its leased codec slot."""
        slot_id, _, kv_part, valid_tokens = plan
        tail_fn = getattr(getattr(self.runtime, "layout", None), "raw_tail_bytes", None)
        if callable(tail_fn):
            return int(tail_fn(kv_part, valid_tokens)) != 0
        return self.slot_buffers(slot_id)[2][1] != 0

    def compress(
        self, plan: Any, *, output_bank: Any = None, synchronize: bool = True
    ) -> CompressedChunkResult:
        slot_id, blocks, kv_part, valid_tokens = plan
        if output_bank is not None:
            if self.requires_in_place_encode(plan):
                raise UnsupportedCapabilityError(
                    "Raw-tail chunks require a retained codec slot"
                )
            out_buf, aux_buf = output_bank[0], output_bank[1]
            fn = getattr(self.runtime, "compress_into", None) or getattr(
                self.runtime, "encode_into", None
            )
            if not callable(fn):
                raise UnsupportedCapabilityError(
                    "Runtime lacks compress_into/encode_into"
                )
            enc = fn(
                slot_id,
                blocks,
                kv_part,
                valid_tokens_by_group=valid_tokens,
                output=out_buf,
                auxiliary=aux_buf,
            )
            base_spans = (_span(out_buf), _span(aux_buf), (0, 0))
        else:
            enc = self.runtime.compress(
                slot_id, blocks, kv_part, valid_tokens_by_group=valid_tokens
            )
            base_spans = self.slot_buffers(slot_id)
        if synchronize and getattr(enc, "event", None) is not None:
            enc.event.synchronize()
        aux_bytes = int(self.runtime.aux_bytes(kv_part, valid_tokens))
        raw_tail = int(getattr(enc, "raw_tail_bytes", 0))
        if raw_tail and (not base_spans[2][0] or raw_tail > base_spans[2][1]):
            raise FormatMismatchError("Compressed raw_tail exceeds the output span")
        manifest = StoreManifest(
            kv_part,
            int(enc.codec_bytes),
            int(enc.u8_bytes),
            aux_bytes,
            raw_tail,
            bytes.fromhex(self.wire_profile),
        )
        spans = tuple(
            (a, n) for (a, _), n in zip(base_spans, manifest.lengths, strict=True)
        )
        return CompressedChunkResult(
            spans, manifest.to_bytes(), int(enc.u8_bytes), enc.event
        )

    def decompress(
        self,
        plan: Any,
        lengths: tuple[int, ...],
        descriptor: bytes,
        *,
        synchronize: bool = False,
    ) -> Any:
        slot_id, blocks, kv_part, valid_tokens = plan
        manifest = StoreManifest.from_bytes(descriptor)
        primary = bytes.fromhex(self.wire_profile)
        accepted = (primary, *(bytes.fromhex(a) for a in self.alternatives))
        if manifest.component_id != kv_part or manifest.profile not in accepted:
            raise FormatMismatchError("Incompatible compressed chunk profile or part")
        if tuple(lengths) != manifest.lengths:
            raise FormatMismatchError("Compressed buffer lengths do not match manifest")
        if manifest.aux_bytes != int(self.runtime.aux_bytes(kv_part, valid_tokens)):
            raise FormatMismatchError("Compressed auxiliary bytes mismatch geometry")
        layout = getattr(self.runtime, "layout", None)
        if (
            getattr(self.runtime.slots[slot_id], "raw_tail", None) is not None
            and hasattr(layout, "raw_tail_bytes")
            and manifest.raw_tail_bytes
            != int(layout.raw_tail_bytes(kv_part, valid_tokens))
        ):
            raise FormatMismatchError("Compressed raw_tail bytes mismatch geometry")
        kw: dict[str, Any] = {"valid_tokens_by_group": valid_tokens}
        if manifest.profile != primary:
            kw["wire_profile"] = manifest.profile.hex()
        ev = self.runtime.decompress(
            slot_id, blocks, kv_part, manifest.codec_bytes, manifest.decoded_bytes, **kw
        )
        if synchronize and ev is not None and hasattr(ev, "synchronize"):
            ev.synchronize()
        return ev

    def synchronize_slot(self, slot_id: int) -> None:
        streams = getattr(self.runtime, "streams", None)
        if streams is not None and 0 <= slot_id < len(streams):
            streams[slot_id].synchronize()

    def shutdown(self) -> None:
        if self.runtime is not None and hasattr(self.runtime, "shutdown"):
            self.runtime.shutdown()


def create_kvserve_provider(**config: Any) -> KVServePagedProvider:
    _import_kvserve()
    return KVServePagedProvider(runtime=config.get("runtime"))
