"""Reject tensor objects whose metadata does not describe their payload."""

from __future__ import annotations

import importlib.util
import struct
from pathlib import Path

_MODULE_PATH = (
    Path(__file__).resolve().parents[3] / "mooncake/store/rs/tensor_metadata.py"
)
_SPEC = importlib.util.spec_from_file_location(
    "tensor_metadata_under_test", _MODULE_PATH
)
assert _SPEC is not None and _SPEC.loader is not None
_METADATA = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_METADATA)


def _build_object(shape, payload, dtype=6):
    raw = bytearray(_METADATA.TENSOR_METADATA_WIRE_SIZE + len(payload))
    struct.pack_into(
        "<IHH",
        raw,
        0,
        _METADATA.TENSOR_OBJECT_MAGIC,
        _METADATA.TENSOR_OBJECT_VERSION,
        _METADATA.TENSOR_METADATA_WIRE_SIZE,
    )
    struct.pack_into("<ii", raw, 8, dtype, len(shape))
    struct.pack_into("<II", raw, 16, _METADATA.LAYOUT_FULL, 0)
    struct.pack_into(
        "<QQ",
        raw,
        24,
        _METADATA.TENSOR_METADATA_WIRE_SIZE,
        len(payload),
    )
    for index, dim in enumerate(shape):
        struct.pack_into("<q", raw, 40 + index * 8, dim)
        struct.pack_into("<q", raw, 104 + index * 8, dim)
    raw[_METADATA.TENSOR_METADATA_WIRE_SIZE :] = payload
    return raw


def test_valid_tensor_returns_payload_not_header():
    payload = struct.pack("<6i", 0, 1, 2, 3, 4, 5)
    raw = _build_object((2, 3), payload)
    data, shape, dtype = _METADATA.parse_tensor_payload(raw)
    assert dtype == "int32"
    assert shape == [2, 3]
    assert bytes(data) == payload


def test_corrupt_metadata_is_rejected():
    payload = struct.pack("<6i", 0, 1, 2, 3, 4, 5)
    raw = _build_object((2, 3), payload)

    bad_offset = bytearray(raw)
    struct.pack_into("<Q", bad_offset, 24, 0)
    try:
        _METADATA.parse_tensor_payload(bad_offset)
    except ValueError as exc:
        assert "data_offset" in str(exc)
    else:
        raise AssertionError("data_offset 0 was accepted")

    bad_version = bytearray(raw)
    struct.pack_into("<H", bad_version, 4, 65535)
    try:
        _METADATA.parse_tensor_payload(bad_version)
    except ValueError as exc:
        assert "version" in str(exc)
    else:
        raise AssertionError("version 65535 was accepted")

    bad_header = bytearray(raw)
    struct.pack_into("<H", bad_header, 6, 0)
    try:
        _METADATA.parse_tensor_payload(bad_header)
    except ValueError as exc:
        assert "header_size" in str(exc)
    else:
        raise AssertionError("header_size 0 was accepted")

    bad_length = bytearray(raw)
    struct.pack_into("<Q", bad_length, 32, 25)
    try:
        _METADATA.parse_tensor_payload(bad_length)
    except ValueError as exc:
        assert "length" in str(exc) or "past" in str(exc)
    else:
        raise AssertionError("data_bytes 25 was accepted")

    bad_dim = bytearray(raw)
    struct.pack_into("<q", bad_dim, 104, -1)
    try:
        _METADATA.parse_tensor_payload(bad_dim)
    except ValueError as exc:
        assert "negative" in str(exc)
    else:
        raise AssertionError("negative local dimension was accepted")

    trailing = bytearray(raw)
    trailing.append(0)
    try:
        _METADATA.parse_tensor_payload(trailing)
    except ValueError as exc:
        assert "object size" in str(exc)
    else:
        raise AssertionError("trailing byte was accepted")
