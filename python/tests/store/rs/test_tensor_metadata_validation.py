from __future__ import annotations

import struct

import pytest

pytest.importorskip("mooncake._store_rs")
pytest.importorskip("torch")

from mooncake.store.rs.store import _tensor_from_raw_bytes  # noqa: E402

MAGIC = 0x4D4F4F4E
VERSION = 1
HEADER_SIZE = 304
DTYPE_INT32 = 6
ELEM_SIZE = 4


def _make_object(
    *,
    shape=(2, 3),
    data_offset=304,
    data_bytes=None,
    magic=MAGIC,
    version=VERSION,
    header_size=HEADER_SIZE,
    ndim=None,
    local_shape=None,
    payload=None,
):
    ndim = len(shape) if ndim is None else ndim
    dims = list(shape) if local_shape is None else list(local_shape)
    if data_bytes is None:
        data_bytes = 1
        for d in dims:
            data_bytes *= d
        data_bytes *= ELEM_SIZE
    gshape = list(shape) + [0] * (8 - len(shape))
    lshape = dims + [0] * (8 - len(dims))
    header = struct.pack("<IHHii", magic, version, header_size, DTYPE_INT32, ndim)
    header += struct.pack("<IIQQ", 0, 0, data_offset, data_bytes)
    layout = struct.pack("<8q", *gshape) + struct.pack("<8q", *lshape)
    layout += struct.pack("<II", 0, 0)  # axis_count, reserved0
    layout += struct.pack("<" + "iiiiiiq" * 4, *([0] * 28))  # 4 zero LayoutAxis
    if payload is None:
        payload = b"\x00" * data_bytes
    return header + layout + payload


def test_valid_tensor_roundtrip():
    import torch

    payload = struct.pack("<6i", *range(6))
    raw = _make_object(payload=payload)
    tensor = _tensor_from_raw_bytes(raw)
    assert torch.equal(tensor, torch.arange(6, dtype=torch.int32).view(2, 3))


def test_rejects_bad_magic():
    with pytest.raises(ValueError):
        _tensor_from_raw_bytes(_make_object(magic=0xDEADBEEF))


def test_rejects_bad_version():
    with pytest.raises(ValueError):
        _tensor_from_raw_bytes(_make_object(version=65535))


def test_rejects_bad_header_size():
    with pytest.raises(ValueError):
        _tensor_from_raw_bytes(_make_object(header_size=0))


def test_rejects_bad_ndim():
    with pytest.raises(ValueError):
        _tensor_from_raw_bytes(_make_object(shape=(2, 3), ndim=-1))


def test_rejects_data_offset_below_header():
    with pytest.raises(ValueError):
        _tensor_from_raw_bytes(_make_object(data_offset=0))


def test_rejects_data_bytes_mismatch():
    with pytest.raises(ValueError):
        _tensor_from_raw_bytes(_make_object(data_bytes=25))


def test_rejects_data_range_exceeds_size():
    with pytest.raises(ValueError):
        _tensor_from_raw_bytes(_make_object()[:-1])


def test_rejects_negative_dim():
    with pytest.raises(ValueError):
        _tensor_from_raw_bytes(_make_object(local_shape=[-1, 3], data_bytes=24))
