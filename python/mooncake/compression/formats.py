"""Canonical Store key namespacing and 64-byte inline paged header."""

from __future__ import annotations

from dataclasses import dataclass
import struct
from zlib import crc32

from .errors import FormatMismatchError

MC_CODEC_PREFIX = "__mc_codec__"
DEFLATE_RAW_FORMAT_ID = "deflate-raw-v1"
KV_CODEC_FORMAT_ID = "kv-codec-v2"
CPU_INT4_G64_FORMAT_ID = "cpu-int4-g64-v1"

COMPONENT_K = 0
COMPONENT_V = 1
_MANIFEST_MAGIC = b"MCSG"
_MANIFEST_VERSION = 1
_MANIFEST_STRUCT = struct.Struct("<4sBBBBI4II32s")
_HEADER_CRC = 1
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
) -> str:
    """Build ``__mc_codec__/<format_id>[/<profile>]/<key>[:<component>]``."""
    fmt = _token(format_id, "format_id")
    if not isinstance(logical_key, str) or not logical_key:
        raise ValueError("Compressed logical key must be a non-empty string")
    scoped = f"{MC_CODEC_PREFIX}/{fmt}" + (
        f"/{_token(profile_tag, 'profile_tag')}" if profile_tag else ""
    )
    return f"{scoped}/{logical_key}" + (
        f":{normalize_component(part)[1]}" if part is not None else ""
    )


@dataclass(frozen=True)
class StoreManifest:
    """Little-endian client header. Only the provider interprets segment order."""

    component_id: int
    lengths: tuple[int, ...]
    decoded_bytes: int
    profile: bytes

    def __post_init__(self) -> None:
        if type(self.component_id) is not int or not 0 <= self.component_id <= 255:
            raise FormatMismatchError("Invalid component id")
        if not 1 <= len(self.lengths) <= 4 or any(
            type(n) is not int or not 0 <= n < 1 << 32
            for n in (*self.lengths, self.decoded_bytes)
        ):
            raise FormatMismatchError("Expected 1–4 segments and uint32 lengths")
        if not isinstance(self.profile, bytes) or len(self.profile) != 32:
            raise FormatMismatchError("Expected a 32-byte profile digest")

    def to_bytes(self, *, checksum: bool = True) -> bytes:
        count = len(self.lengths)
        raw = _MANIFEST_STRUCT.pack(
            _MANIFEST_MAGIC,
            _MANIFEST_VERSION,
            self.component_id,
            count,
            _HEADER_CRC if checksum else 0,
            self.decoded_bytes,
            *self.lengths,
            *([0] * (4 - count)),
            0,
            self.profile,
        )
        if not checksum:
            return raw
        # Cover the header, including the profile, with a zeroed CRC field.
        return raw[:28] + struct.pack("<I", crc32(raw)) + raw[32:]

    @classmethod
    def from_bytes(cls, value: bytes | bytearray | memoryview) -> StoreManifest:
        raw = bytes(value)
        if len(raw) != MANIFEST_HEADER_BYTES:
            raise FormatMismatchError("Invalid inline header length")
        magic, version, part, count, flags, decoded, *lengths, crc, profile = (
            _MANIFEST_STRUCT.unpack(raw)
        )
        if (
            magic != _MANIFEST_MAGIC
            or version != _MANIFEST_VERSION
            or flags & ~_HEADER_CRC
            or not 1 <= count <= 4
            or any(lengths[count:])
        ):
            raise FormatMismatchError("Invalid inline header")
        expected = crc32(raw[:28] + bytes(4) + raw[32:]) if flags & _HEADER_CRC else 0
        if crc != expected:
            raise FormatMismatchError("Header checksum mismatch")
        return cls(part, tuple(lengths[:count]), decoded, profile)
