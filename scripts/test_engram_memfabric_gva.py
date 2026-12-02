"""Opt-in A3/A5 smoke test against a live Mooncake Master and MemFabric SDK."""

import os
import uuid

import numpy as np
import pytest


@pytest.mark.skipif(
    not os.environ.get("MOONCAKE_TEST_ENGRAM_GVA"),
    reason="Set MOONCAKE_TEST_ENGRAM_GVA on an A3/A5 node",
)
def test_memfabric_gva_byte_rows_and_mask():
    import torch
    import torch_npu  # noqa: F401

    from mooncake.engram import EngramStore, EngramStoreConfig

    assert os.environ.get("MOONCAKE_MASTER")
    store_url = os.environ["MOONCAKE_TEST_ENGRAM_GVA_STORE_URL"]
    architecture = os.environ["MOONCAKE_TEST_ENGRAM_GVA_ARCH"]
    torch.npu.set_device(0)
    rows = np.arange(3 * 264, dtype=np.uint8).reshape(3, 264)
    config = EngramStoreConfig(
        backend="memfabric_gva",
        assignment="manual",
        group_size=1,
        group_id="engram-gva-smoke",
        shard_id=0,
        node_id=f"smoke-{os.getpid()}",
        model_key=uuid.uuid4().hex,
        caller_id=0,
        num_callers=1,
        max_lookup_rows=3,
        memfabric_store_url=store_url,
        memfabric_shm_id=int(os.environ.get("MOONCAKE_TEST_ENGRAM_GVA_SHM_ID", "0")),
        memfabric_arch=architecture,
        memfabric_start_store=os.environ.get("MOONCAKE_TEST_ENGRAM_GVA_START_STORE")
        == "1",
    )
    with EngramStore(
        tables={"table": {"num_rows": 3, "row_bytes": 264}},
        namespace=uuid.uuid4().hex,
        config=config,
    ) as store:
        store.populate_and_sync({"table": rows}, table_owners={"table": 0})
        ids = torch.tensor([[7], [5], [-1]], dtype=torch.int64, device="npu")
        output = torch.full((3, 1, 264), 99, dtype=torch.uint8, device="npu")
        stream = torch.npu.current_stream()
        store.lookup(["table"], ids, output, offsets=[5], stream=stream.npu_stream)
        stream.synchronize()
        result = output.cpu().numpy()
        np.testing.assert_array_equal(result[0, 0], rows[2])
        np.testing.assert_array_equal(result[1, 0], rows[0])
        assert np.all(result[2, 0] == 99)
