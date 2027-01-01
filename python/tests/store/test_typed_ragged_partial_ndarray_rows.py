import json
from types import SimpleNamespace

import numpy as np
from mooncake import structured_object_store as sos


def test_typed_ragged_partial_reads_slice_and_reindex_ndarray_rows(monkeypatch):
    rows = [np.array([1, 2], dtype=np.int64), [3, 4, 5], np.array([6], dtype=np.int64)]
    payload, metadata = sos._encode_typed_ragged_values(rows, np.dtype(np.int64))
    assert metadata["ndarray_rows"] == [True, False, True]

    member_data = {
        "m_data": np.array([1, 2, 3, 4, 5, 6], dtype=np.int64),
        "m_offsets": payload["offsets"],
        "m_shapes": payload["shapes"],
        "m_ndims": payload["ndims"],
        "m_nulls": payload["nulls"],
    }
    monkeypatch.setattr(
        sos,
        "_structured_field_specs",
        lambda _meta: {
            name: {"dtype": str(arr.dtype), "shape": list(arr.shape)}
            for name, arr in member_data.items()
        },
    )
    encoded = {
        "codec": "typed_ragged",
        "metadata": dict(metadata),
        "payload_members": {
            "data": "m_data",
            "offsets": "m_offsets",
            "shapes": "m_shapes",
            "ndims": "m_ndims",
            "nulls": "m_nulls",
        },
    }

    meta_bytes = json.dumps(
        {
            "fields": {
                name: {"dtype": str(arr.dtype), "shape": list(arr.shape)}
                for name, arr in member_data.items()
            }
        }
    ).encode("utf-8")

    def _read_ranges_into_array(payload_spec, dst_u8, ranges):
        src_u8 = member_data[payload_spec].view(np.uint8).reshape(-1)
        for src_off, dst_off, length in ranges:
            dst_u8[dst_off : dst_off + length] = src_u8[src_off : src_off + length]

    transfer = object.__new__(sos.MooncakeBundleTransfer)
    transfer._bundle_store = SimpleNamespace(
        resolve_manifest=lambda ref: {
            "meta": "meta_buf",
            "buffers": {name: name for name in member_data},
        },
        read_payload=lambda spec: meta_bytes,
        read_payload_ranges_into_array=_read_ranges_into_array,
    )

    class _FakeReadSpec:
        def __init__(self):
            self.member = None
            self.start = None
            self.end = None

        def select_members(self, members):
            self.member = members[0]
            return self

        def slice_member(self, member, axis=0, start=0, end=0):
            self.member = member
            self.start = start
            self.end = end
            return self

    transfer.read_spec = lambda ref: _FakeReadSpec()
    transfer.materialize = lambda spec: SimpleNamespace(
        objects={spec.member: member_data[spec.member][spec.start : spec.end].copy()}
    )
    transfer._read_dataproto_member_indices = lambda ref, member, indices, _=None: (
        member_data[member][list(indices)].copy()
    )

    # 1. Slice [1:3] -> [list, ndarray]
    pl_slice, md_slice = transfer._read_structured_non_tensor_payload_slice(
        None,
        {**encoded, "metadata": dict(metadata)},
        sos.StructuredMemberSlice(axis=0, start=1, end=3),
        total_rows=3,
    )
    dec_slice = sos._decode_typed_ragged_values(pl_slice, 2, md_slice)
    assert [type(x) for x in dec_slice] == [list, np.ndarray]

    # 2. Reordered indices [1, 0] -> [list, ndarray]
    pl_idx, md_idx = transfer._read_structured_non_tensor_payload_indices(
        None, {**encoded, "metadata": dict(metadata)}, [1, 0]
    )
    dec_idx = sos._decode_typed_ragged_values(pl_idx, 2, md_idx)
    assert [type(x) for x in dec_idx] == [list, np.ndarray]

    # 3. Repeated indices [0, 1, 2, 0] (len > total_rows) -> must not crash with IndexError.
    pl_rep, md_rep = transfer._read_structured_non_tensor_payload_indices(
        None, {**encoded, "metadata": dict(metadata)}, [0, 1, 2, 0]
    )
    dec_rep = sos._decode_typed_ragged_values(pl_rep, 4, md_rep)
    assert [type(x) for x in dec_rep] == [np.ndarray, list, np.ndarray, np.ndarray]
