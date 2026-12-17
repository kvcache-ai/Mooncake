"""Check overlapping TENT range reads from a second local NPU process."""

import os
import subprocess
import sys
import uuid

import torch
import torch_npu  # noqa: F401
from mooncake import store


def main():
    reader = len(sys.argv) == 2
    torch.npu.set_device(1 if reader else 0)
    client = store.MooncakeDistributedStore()
    assert (
        client.setup(
            "127.0.0.1",
            "P2PHANDSHAKE",
            0 if reader else 512 << 20,
            0,
            "ascend",
            "",
            os.environ["MOONCAKE_MASTER"],
        )
        == 0
    )
    key = sys.argv[1] if reader else uuid.uuid4().hex
    size = 4 << 20
    data = torch.full((2, size), 0 if reader else 53, device="npu", dtype=torch.uint8)
    torch.npu.synchronize()
    assert client.register_buffer(data.data_ptr(), 2 * size) == 0
    if reader:
        assert client.batch_get_session_start([key]) == [0]
        stream = torch.npu.SyncLaunchStream()
        tickets = []
        for dst in data:
            rows, fence = client.batch_get_into_multi_buffer_ranges_on_stream(
                [key], [[dst.data_ptr()]], [[size]], [[0]], stream.npu_stream
            )
            assert rows == [size] and fence.enqueued
            tickets.append(fence)
        with torch.npu.stream(stream):
            observed = data.clone()
        stream.synchronize()
        retired = [fence.wait() for fence in reversed(tickets)]
        equal = torch.equal(observed, torch.full_like(data, 53))
        print("retirement", retired, "bytes_equal", equal, flush=True)
        assert equal and all(retired)
        assert client.batch_get_session_end([key]) == 0
    else:
        assert client.batch_put_session_start([key], [size]) == [0]
        assert client.batch_put_from_multi_buffer_ranges(
            [key], [[data.data_ptr()]], [[size]], [[0]]
        ) == [size]
        assert client.batch_put_session_end([key]) == [0]
        subprocess.run([sys.executable, __file__, key], check=True, timeout=80)
    client.unregister_buffer(data.data_ptr())
    client.close()


if __name__ == "__main__":
    main()
