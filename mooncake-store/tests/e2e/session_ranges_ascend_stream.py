"""Real Ascend Store range GET. Run with MC_USE_TENT=1 and a local Master."""

import os
import uuid

import torch
import torch_npu  # noqa: F401
from mooncake import store


def main():
    torch.npu.set_device(0)
    consumer = torch.npu.SyncLaunchStream()
    client = store.MooncakeDistributedStore()
    assert (
        client.setup(
            "127.0.0.1",
            "P2PHANDSHAKE",
            512 << 20,
            0,
            "ascend",
            "",
            os.environ["MOONCAKE_MASTER"],
        )
        == 0
    )
    n, size = 64, 256 << 10
    src = torch.randint(0, 255, (n, size), device="npu", dtype=torch.uint8)
    dst = torch.empty_like(src)
    expected = src.flip(0)
    torch.npu.synchronize()
    for tensor in (src, dst):
        assert client.register_buffer(tensor.data_ptr(), n * size) == 0
    prefix = uuid.uuid4().hex
    keys = [f"{prefix}-{i}" for i in range(n)]
    sizes, offsets = [[size]] * n, [[0]] * n
    put = [[src.data_ptr() + i * size] for i in range(n)]
    get = [[dst.data_ptr() + i * size] for i in reversed(range(n))]
    assert client.batch_put_session_start(keys, [size] * n) == [0] * n
    assert (
        client.batch_put_from_multi_buffer_ranges(keys, put, sizes, offsets)
        == [size] * n
    )
    assert client.batch_put_session_end(keys) == [0] * n
    assert client.batch_get_session_start(keys) == [0] * n
    read = client.batch_get_into_multi_buffer_ranges_on_stream
    try:
        read(keys, get, sizes, offsets, 0)
    except ValueError:
        pass
    else:
        raise AssertionError("accepted a null consumer stream")
    for step in range(5):
        dst.zero_()
        torch.npu.synchronize()
        rows, fence = read(keys, get, sizes, offsets, consumer.npu_stream)
        print("GET", step, rows[:3], "stream", fence.enqueued, flush=True)
        with torch.npu.stream(consumer):
            observed = dst.clone()
        consumer.synchronize()
        assert fence.wait() and fence.enqueued
        assert rows == [size] * n
        assert torch.equal(observed, expected)
    assert client.batch_get_session_end(keys) == 0
    for tensor in (src, dst):
        client.unregister_buffer(tensor.data_ptr())
    client.close()
    print("PASS 5 x 16 MiB", flush=True)


if __name__ == "__main__":
    main()
