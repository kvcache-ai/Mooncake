"""Canonical Store key namespacing and 76-byte MCKVHDR1 manifest header."""

from __future__ import annotations

from dataclasses import dataclass
import struct

from .errors import FormatMismatchError

MC_CODEC_PREFIX = "__mc_codec__"
DEFLATE_RAW_FORMAT_ID = "deflate-raw-v1"
KV_CODEC_FORMAT_ID = "kv-codec-v1"
CPU_INT4_G64_FORMAT_ID = "cpu-int4-g64-v1"

COMPONENT_K = 0
COMPONENT_V = 1
_MANIFEST_MAGIC = b"MCKVHDR1"
_MANIFEST_VERSION = 1
_MANIFEST_STRUCT = struct.Struct(">8sBBHQQQQ32s")
MANIFEST_HEADER_BYTES = _MANIFEST_STRUCT.size


def _token(value: str, label: str, *, no_colon: bool = False) -> str:
    if (
        not isinstance(value, str)
        or not value
        or "/" in value
        or (no_colon and ":" in value)
        or any(ch.isspace() for ch in value)
    ):
        raise ValueError(f"Invalid {label}: {value!r}")
    return value


def normalize_component(part: int | str) -> tuple[int, str]:
    """Normalize a K/V or future hybrid component id/label to ``(id, label)``."""
    if part in (0, "0", "k", "K"):
        return COMPONENT_K, "k"
    if part in (1, "1", "v", "V"):
        return COMPONENT_V, "v"
    if isinstance(part, int) and not isinstance(part, bool):
        if not 0 <= part <= 255:
            raise ValueError(f"Component id out of uint8 range: {part!r}")
        return part, str(part)
    label = part.strip().lower() if isinstance(part, str) else part
    return -1, _token(label, "component label", no_colon=True)


def format_storage_key(format_id: str, logical_key: str, *, suffix: str = "") -> str:
    return format_partition_key(format_id, logical_key) + suffix


def parse_storage_key(physical_key: str) -> tuple[str, str] | None:
    prefix = f"{MC_CODEC_PREFIX}/"
    if not physical_key.startswith(prefix):
        return None
    fmt, sep, rest = physical_key[len(prefix) :].partition("/")
    if not sep or not fmt or not rest:
        raise FormatMismatchError(f"Malformed codec storage key: {physical_key!r}")
    return fmt, rest


def format_partition_key(
    format_id: str,
    logical_key: str,
    *,
    profile_tag: str = "",
    part: int | str | None = None,
    manifest: bool = False,
) -> str:
    """Build ``__mc_codec__/<format_id>[/<profile>]/<key>[:<component>][:manifest]``."""
    fmt = _token(format_id, "format_id")
    if not isinstance(logical_key, str) or not logical_key:
        raise ValueError("Compressed logical key must be a non-empty string")
    scoped = f"{MC_CODEC_PREFIX}/{fmt}" + (
        f"/{_token(profile_tag, 'profile_tag')}" if profile_tag else ""
    )
    key = f"{scoped}/{logical_key}" + (
        f":{normalize_component(part)[1]}" if part is not None else ""
    )
    return f"{key}:manifest" if manifest else key


@dataclass(frozen=True)
class StoreManifest:
    """Versioned ``MCKVHDR1`` header for manifest-split payloads (0=K, 1=V, 2..255 reserved)."""

    component_id: int
    codec_bytes: int
    decoded_bytes: int
    aux_bytes: int
    raw_tail_bytes: int
    profile: bytes

    def __post_init__(self) -> None:
        if isinstance(self.component_id, bool) or not 0 <= self.component_id <= 255:
            raise FormatMismatchError("component_id must be in uint8 range [0, 255]")
        if any(
            not 0 <= n < (1 << 64)
            for n in (
                self.codec_bytes,
                self.decoded_bytes,
                self.aux_bytes,
                self.raw_tail_bytes,
            )
        ):
            raise FormatMismatchError("Manifest length out of uint64 range")
        if len(self.profile) != 32:
            raise FormatMismatchError("profile must be a 32-byte SHA-256 digest")

    @property
    def lengths(self) -> tuple[int, int, int]:
        return self.codec_bytes, self.aux_bytes, self.raw_tail_bytes

    def to_bytes(self) -> bytes:
        return _MANIFEST_STRUCT.pack(
            _MANIFEST_MAGIC,
            _MANIFEST_VERSION,
            self.component_id,
            0,
            self.codec_bytes,
            self.decoded_bytes,
            self.aux_bytes,
            self.raw_tail_bytes,
            self.profile,
        )

    @classmethod
    def from_bytes(cls, value: bytes | bytearray | memoryview) -> StoreManifest:
        raw = memoryview(value)
        if len(raw) != MANIFEST_HEADER_BYTES:
            raise FormatMismatchError(f"Invalid manifest header length: {len(raw)}")
        magic, ver, comp_id, flags, codec, decoded, aux, tail, profile = (
            _MANIFEST_STRUCT.unpack(raw)
        )
        if magic != _MANIFEST_MAGIC or ver != _MANIFEST_VERSION or flags != 0:
            raise FormatMismatchError("Corrupt or unsupported Store manifest header")
        return cls(comp_id, codec, decoded, aux, tail, profile)
