"""Exercise readiness submission through the compiled Python binding."""

import os
import subprocess
import sys
import unittest

ROUND_TRIP = r"""
import ctypes
from mooncake.engine import TransferEngine, TransferOpcode

source = TransferEngine()
target = TransferEngine()
assert source.initialize("127.0.0.1:0", "P2PHANDSHAKE", "tcp", "") == 0
assert target.initialize("127.0.0.1:0", "P2PHANDSHAKE", "tcp", "") == 0
local = ctypes.create_string_buffer(64)
remote = ctypes.create_string_buffer(64)
src = ctypes.addressof(local)
dst = ctypes.addressof(remote)
assert source.register_memory(src, 64) == 0
assert target.register_memory(dst, 64) == 0
peer = "127.0.0.1:" + str(target.get_rpc_port())
try:
    for ready in [None, False, True]:
        local.raw = bytes([31 if ready else 17]) * 64
        remote.raw = bytes(64)
        kwargs = {} if ready is None else {"source_ready": ready}
        assert source.batch_transfer_sync_write(
            peer, [src, src + 32], [dst, dst + 32], [32, 32], **kwargs
        ) == 0
        assert remote.raw == local.raw
    assert source.batch_transfer_sync(
        peer, [src], [dst], [64], TransferOpcode.Write, source_ready=True
    ) == 0
    assert source.batch_transfer_sync(
        peer, [src], [dst], [64], TransferOpcode.Read, source_ready=True
    ) == -1
finally:
    source.unregister_memory(src)
    target.unregister_memory(dst)
"""


class SourceReadyBindingTests(unittest.TestCase):
    def test_old_and_ready_calls_transfer_bytes_with_classic_and_tent(self):
        for tent in ("0", "1"):
            for threads in ("0", "2"):
                with self.subTest(tent=tent, submit_threads=threads):
                    env = dict(
                        os.environ,
                        MC_USE_TENT=tent,
                        MC_USE_TEV1="0",
                        MC_FORCE_TCP="1",
                        MOONCAKE_LOCAL_HOSTNAME="127.0.0.1",
                        MC_BATCH_SUBMIT_THREADS=threads,
                        MC_BATCH_SUBMIT_MIN_SIZE="1",
                    )
                    result = subprocess.run(
                        [sys.executable, "-c", ROUND_TRIP],
                        env=env,
                        text=True,
                        capture_output=True,
                        timeout=30,
                    )
                    self.assertEqual(
                        result.returncode, 0, result.stdout + result.stderr
                    )


if __name__ == "__main__":
    unittest.main()
