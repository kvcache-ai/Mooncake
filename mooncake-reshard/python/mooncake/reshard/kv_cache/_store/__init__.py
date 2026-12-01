"""Byte reshard for Store objects. Axis conventions and object identity belong to callers."""

from .gather import (
    GATHER_HEADER_BYTES,
    GatherPageReader,
    StoreReadTarget,
    encode_gather_object_header,
)
from .manifest import ByteSlice, ObjectGeometry
from .planner import ByteRange, plan_byte_ranges
from .serde import decode_geometry, encode_geometry

__all__ = [
    "GATHER_HEADER_BYTES",
    "ByteRange",
    "ByteSlice",
    "GatherPageReader",
    "ObjectGeometry",
    "StoreReadTarget",
    "decode_geometry",
    "encode_gather_object_header",
    "encode_geometry",
    "plan_byte_ranges",
]
