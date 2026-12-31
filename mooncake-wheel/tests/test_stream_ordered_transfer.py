"""Dual-GPU PyTorch tests for stream-ordered TENT transfers (RFC #6354 PR 2).

Run with ``MC_USE_TENT=1 pytest mooncake-wheel/tests/test_stream_ordered_transfer.py``.
"""

from __future__ import annotations

import array
import contextlib
import ctypes
import json
import multiprocessing as mp
import os
import subprocess
import sys
import time
import unittest

import torch

ERR_INVALID_ARGUMENT = -1
ERR_NOT_IMPLEMENTED = -303
CUDA_STREAM_LEGACY = 1
CUDA_STREAM_PER_THREAD = 2
NUM_BYTES = 16 * 1024 * 1024


def _tent_env_enabled() -> bool:
    return bool(os.environ.get("MC_USE_TENT") or os.environ.get("MC_USE_TEV1"))


def _poll_batch_until_done(engine, batch_id: int, timeout_s: float = 30.0) -> int:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        rc = engine.transfer_check_status(batch_id)
        if rc != 0:
            return rc
        time.sleep(0.0005)
    raise TimeoutError(f"timed out waiting for batch {batch_id}")


def _tent_conf(use_mnnvl: bool) -> str:
    transports: dict[str, dict[str, object]] = {
        "rdma": {"enable": False},
        "tcp": {"enable": False},
        "shm": {"enable": False},
        "gds": {"enable": False},
    }
    if use_mnnvl:
        transports["nvlink"] = {"handle_type": "posix_fd"}
        transports["mnnvl"] = {"enable": True}
    else:
        transports["nvlink"] = {"enable": True}
    return json.dumps({"transports": transports})


class _CudaVmmBuffer:
    """POSIX-FD CUDA VMM buffer exposed to PyTorch via __cuda_array_interface__."""

    class _Prop(ctypes.Structure):
        _fields_ = [
            ("type", ctypes.c_int),
            ("requestedHandleTypes", ctypes.c_int),
            ("location", ctypes.c_int * 2),
            ("win32HandleMetaData", ctypes.c_void_p),
            ("allocFlags", ctypes.c_ubyte * 16),
        ]

    class _Access(ctypes.Structure):
        _fields_ = [("location", ctypes.c_int * 2), ("flags", ctypes.c_int)]

    def __init__(self, device_id: int, size_bytes: int, peers: list[int]) -> None:
        self.lib = ctypes.CDLL("libcuda.so.1")
        self.ptr, self.handle, self.size, self._mapped = (
            ctypes.c_uint64(0),
            ctypes.c_uint64(0),
            0,
            False,
        )
        prop = self._Prop(type=1, requestedHandleTypes=1, location=(1, device_id))
        gran = ctypes.c_size_t(0)
        if (
            self.lib.cuMemGetAllocationGranularity(
                ctypes.byref(gran), ctypes.byref(prop), ctypes.c_int(0)
            )
            != 0
            or gran.value == 0
        ):
            raise RuntimeError("cuMemGetAllocationGranularity failed")
        self.size = ((size_bytes + gran.value - 1) // gran.value) * gran.value
        sz = ctypes.c_size_t(self.size)
        try:
            if (
                self.lib.cuMemCreate(
                    ctypes.byref(self.handle),
                    sz,
                    ctypes.byref(prop),
                    ctypes.c_uint64(0),
                )
                != 0
            ):
                raise RuntimeError("cuMemCreate failed")
            if (
                self.lib.cuMemAddressReserve(
                    ctypes.byref(self.ptr),
                    sz,
                    ctypes.c_size_t(gran.value),
                    ctypes.c_uint64(0),
                    ctypes.c_uint64(0),
                )
                != 0
            ):
                raise RuntimeError("cuMemAddressReserve failed")
            if (
                self.lib.cuMemMap(
                    self.ptr, sz, ctypes.c_size_t(0), self.handle, ctypes.c_uint64(0)
                )
                != 0
            ):
                raise RuntimeError("cuMemMap failed")
            self._mapped = True
            descs = (self._Access * len(peers))(
                *(self._Access(location=(1, d), flags=3) for d in peers)
            )
            if (
                self.lib.cuMemSetAccess(
                    self.ptr, sz, descs, ctypes.c_size_t(len(peers))
                )
                != 0
            ):
                raise RuntimeError("cuMemSetAccess failed")
        except Exception:
            self.close()
            raise
        self.__cuda_array_interface__ = {
            "shape": (self.size,),
            "typestr": "|u1",
            "data": (self.ptr.value, False),
            "version": 3,
        }
        self.tensor = torch.as_tensor(self, device=f"cuda:{device_id}")

    def close(self) -> None:
        if self.ptr.value:
            if self._mapped:
                self.lib.cuMemUnmap(self.ptr, ctypes.c_size_t(self.size))
                self._mapped = False
            self.lib.cuMemAddressFree(self.ptr, ctypes.c_size_t(self.size))
            self.ptr = ctypes.c_uint64(0)
        if self.handle.value:
            self.lib.cuMemRelease(self.handle)
            self.handle = ctypes.c_uint64(0)


def _target_worker(
    host: str, num_bytes: int, use_mnnvl: bool, tent_conf: str, conn
) -> None:
    """Spawned target process owning the cuda:1 destination buffer."""
    os.environ["MC_USE_TENT"] = "1"
    os.environ["MC_TENT_CONF"] = tent_conf
    if use_mnnvl:
        os.environ["MC_ENABLE_MNNVL"] = "1"
    else:
        os.environ.pop("MC_ENABLE_MNNVL", None)

    import torch as _torch
    from mooncake.engine import TransferEngine

    _torch.cuda.set_device(1)
    vmm = None
    if use_mnnvl:
        _ = _torch.empty(1, device="cuda:1")
        vmm = _CudaVmmBuffer(1, num_bytes, [0, 1])
        dst = vmm.tensor
        dst.zero_()
    else:
        dst = _torch.zeros(num_bytes, dtype=_torch.uint8, device="cuda:1")
    _torch.cuda.synchronize(1)

    target = TransferEngine()
    registered = False
    try:
        if target.initialize(f"{host}:0", "P2PHANDSHAKE", "nvlink", "") != 0:
            conn.send(("error", "target initialize failed"))
            return
        if target.register_memory(dst.data_ptr(), dst.nbytes) != 0:
            conn.send(("error", "target register_memory failed"))
            return
        registered = True
        conn.send(("ready", f"{host}:{target.get_rpc_port()}", dst.data_ptr()))
        while True:
            cmd = conn.recv()
            if cmd[0] == "stop":
                break
            if cmd[0] == "fill":
                dst.fill_(cmd[1])
                _torch.cuda.synchronize(1)
                conn.send(("ok",))
            elif cmd[0] == "verify_all":
                _torch.cuda.synchronize(1)
                ok = bool(_torch.all(dst == cmd[1]))
                conn.send(("verified", ok, int(dst[0].item()), int(dst[-1].item())))
    finally:
        if registered:
            target.unregister_memory(dst.data_ptr())
        if vmm is not None:
            vmm.close()
        conn.close()


class _TargetSession:
    def __init__(self, host: str, num_bytes: int, use_mnnvl: bool) -> None:
        self.host, self.num_bytes, self.use_mnnvl = host, num_bytes, use_mnnvl
        self.tent_conf = _tent_conf(use_mnnvl)
        self.peer, self.dst_ptr = "", 0

    def __enter__(self) -> _TargetSession:
        ctx = mp.get_context("spawn")
        self.conn, child_conn = ctx.Pipe()
        self.proc = ctx.Process(
            target=_target_worker,
            args=(
                self.host,
                self.num_bytes,
                self.use_mnnvl,
                self.tent_conf,
                child_conn,
            ),
        )
        self.proc.start()
        child_conn.close()
        msg = self.conn.recv()
        if msg[0] != "ready":
            self.close(check_exit=False)
            raise RuntimeError(f"target worker failed: {msg}")
        _, self.peer, self.dst_ptr = msg
        return self

    def fill(self, value: int) -> None:
        self.conn.send(("fill", value))
        assert self.conn.recv() == ("ok",)

    def verify_all(self, expected: int) -> tuple[bool, int, int]:
        self.conn.send(("verify_all", expected))
        _, ok, first_b, last_b = self.conn.recv()
        return ok, first_b, last_b

    def close(self, check_exit: bool = True) -> None:
        with contextlib.suppress(BrokenPipeError, EOFError, OSError):
            self.conn.send(("stop",))
        self.conn.close()
        self.proc.join(timeout=15)
        if self.proc.is_alive():
            self.proc.terminate()
            self.proc.join(timeout=5)
        if check_exit:
            assert (
                self.proc.exitcode == 0
            ), f"target worker exited with {self.proc.exitcode}"

    def __exit__(self, *_) -> None:
        self.close(check_exit=True)


def _run_mnnvl_child() -> None:
    """Isolated subprocess verifying two-edge ordering on MNNVL POSIX-FD."""
    os.environ["MC_USE_TENT"] = "1"
    os.environ["MC_ENABLE_MNNVL"] = "1"
    os.environ["MC_TENT_CONF"] = _tent_conf(use_mnnvl=True)
    from mooncake.engine import TransferEngine

    host = os.environ.get("MC_TEST_LOCAL_IP") or "127.0.0.1"
    with _TargetSession(host, NUM_BYTES, use_mnnvl=True) as target:
        torch.cuda.set_device(0)
        _ = torch.empty(1, device="cuda:0")
        vmm = _CudaVmmBuffer(0, NUM_BYTES, [0, 1])
        src = vmm.tensor
        initiator = TransferEngine()
        assert initiator.initialize(f"{host}:0", "P2PHANDSHAKE", "nvlink", "") == 0
        assert initiator.register_memory(src.data_ptr(), src.nbytes) == 0
        try:
            stream = torch.cuda.Stream(device=0)
            a = torch.randn((2048, 2048), dtype=torch.float16, device="cuda:0")
            b = torch.randn((2048, 2048), dtype=torch.float16, device="cuda:0")
            torch.cuda.synchronize(0)

            chunk = NUM_BYTES // 4
            src_ptrs = [src.data_ptr() + i * chunk for i in range(4)]
            dst_ptrs = [target.dst_ptr + i * chunk for i in range(4)]
            lengths = [chunk] * 4
            src_arr, dst_arr, len_arr = (
                array.array("Q", src_ptrs),
                array.array("Q", dst_ptrs),
                array.array("Q", lengths),
            )

            write_submitters = [
                (
                    "list",
                    0x5A,
                    lambda ev: initiator.batch_transfer_async_write(
                        target.peer, src_ptrs, dst_ptrs, lengths, producer_event_ptr=ev
                    ),
                ),
                (
                    "arrays",
                    0x6B,
                    lambda ev: initiator.batch_transfer_async_write_arrays(
                        target.peer, src_arr, dst_arr, len_arr, producer_event_ptr=ev
                    ),
                ),
                (
                    "single",
                    0x7C,
                    lambda ev: initiator.transfer_submit_write(
                        target.peer,
                        src.data_ptr(),
                        target.dst_ptr,
                        NUM_BYTES,
                        producer_event_ptr=ev,
                    ),
                ),
            ]
            for mode, expected, submit in write_submitters:
                poison = expected ^ 0xFF
                target.fill(0)
                src.zero_()
                torch.cuda.synchronize(0)

                ev = torch.cuda.Event(enable_timing=False)
                with torch.cuda.stream(stream):
                    for _ in range(6):
                        _ = torch.matmul(a, b)
                    src.fill_(expected)
                    ev.record(stream)
                bid = submit(ev.cuda_event)
                assert bid != 0, f"MNNVL {mode} write failed"
                assert initiator.wait_batch_on_stream(bid, stream.cuda_stream) == 0
                with torch.cuda.stream(stream):
                    src.fill_(poison)
                assert _poll_batch_until_done(initiator, bid) == 1
                stream.synchronize()
                ok, first_b, last_b = target.verify_all(expected)
                assert ok, f"MNNVL {mode} dst mismatch: {(first_b, last_b)}"
                assert bool(torch.all(src == poison))

            read_submitters = [
                (
                    "list",
                    0x33,
                    lambda ev: initiator.batch_transfer_async_read(
                        target.peer, src_ptrs, dst_ptrs, lengths, producer_event_ptr=ev
                    ),
                ),
                (
                    "arrays",
                    0x44,
                    lambda ev: initiator.batch_transfer_async_read_arrays(
                        target.peer, src_arr, dst_arr, len_arr, producer_event_ptr=ev
                    ),
                ),
            ]
            out = torch.empty_like(src)
            for mode, expected, submit in read_submitters:
                target.fill(expected)
                src.zero_()
                torch.cuda.synchronize(0)

                ev = torch.cuda.Event(enable_timing=False)
                with torch.cuda.stream(stream):
                    for _ in range(4):
                        _ = torch.matmul(a, b)
                    src.fill_(0x11)
                    ev.record(stream)
                bid = submit(ev.cuda_event)
                assert bid != 0, f"MNNVL {mode} read failed"
                assert initiator.wait_batch_on_stream(bid, stream.cuda_stream) == 0
                with torch.cuda.stream(stream):
                    out.copy_(src)
                assert _poll_batch_until_done(initiator, bid) == 1
                stream.synchronize()
                assert bool(torch.all(out == expected)), f"MNNVL {mode} read mismatch"
        finally:
            initiator.unregister_memory(src.data_ptr())
            vmm.close()


class TestNvlinkStreamOrderedTransfer(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        if not torch.cuda.is_available() or torch.cuda.device_count() < 2:
            raise unittest.SkipTest("requires at least 2 CUDA GPUs")
        if not _tent_env_enabled():
            raise unittest.SkipTest("requires MC_USE_TENT=1")
        from mooncake.engine import SUPPORT_CUDA, SUPPORT_TENT, TransferEngine

        if not (SUPPORT_TENT and SUPPORT_CUDA):
            raise unittest.SkipTest("requires TENT and CUDA support in mooncake.engine")

        prev_env = {k: os.environ.get(k) for k in ("MC_TENT_CONF", "MC_ENABLE_MNNVL")}

        def _restore_env() -> None:
            for k, v in prev_env.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

        cls.addClassCleanup(_restore_env)
        os.environ["MC_TENT_CONF"] = _tent_conf(use_mnnvl=False)
        os.environ.pop("MC_ENABLE_MNNVL", None)

        host = os.environ.get("MC_TEST_LOCAL_IP") or "127.0.0.1"
        cls.target = _TargetSession(host, NUM_BYTES, use_mnnvl=False).__enter__()
        cls.addClassCleanup(cls.target.close)
        torch.cuda.set_device(0)
        cls.src = torch.empty(NUM_BYTES, dtype=torch.uint8, device="cuda:0")
        cls.initiator = TransferEngine()
        if cls.initiator.initialize(f"{host}:0", "P2PHANDSHAKE", "nvlink", "") != 0:
            raise RuntimeError("initiator initialize failed")
        if cls.initiator.register_memory(cls.src.data_ptr(), cls.src.nbytes) != 0:
            raise RuntimeError("failed to register src tensor")
        cls.addClassCleanup(cls.initiator.unregister_memory, cls.src.data_ptr())
        cls.stream = torch.cuda.Stream(device=0)

    def test_wait_batch_on_stream_war_overwrite_protection(self) -> None:
        chunk = NUM_BYTES // 4
        src_ptrs = [self.src.data_ptr() + i * chunk for i in range(4)]
        dst_ptrs = [self.target.dst_ptr + i * chunk for i in range(4)]
        lengths = [chunk] * 4
        src_arr, dst_arr, len_arr = (
            array.array("Q", src_ptrs),
            array.array("Q", dst_ptrs),
            array.array("Q", lengths),
        )

        for step in range(8):
            expected = (step * 17 + 1) & 0xFF
            poison = expected ^ 0xA5
            with torch.cuda.stream(self.stream):
                self.src.fill_(expected)
            self.stream.synchronize()
            self.target.fill(0)

            if step % 2 == 0:
                bid = self.initiator.batch_transfer_async_write(
                    self.target.peer, src_ptrs, dst_ptrs, lengths
                )
            else:
                bid = self.initiator.batch_transfer_async_write_arrays(
                    self.target.peer, src_arr, dst_arr, len_arr
                )
            self.assertNotEqual(bid, 0)
            self.assertEqual(
                self.initiator.wait_batch_on_stream(bid, self.stream.cuda_stream), 0
            )
            with torch.cuda.stream(self.stream):
                self.src.fill_(poison)

            self.assertEqual(_poll_batch_until_done(self.initiator, bid), 1)
            self.stream.synchronize()
            ok, first_b, last_b = self.target.verify_all(expected)
            self.assertTrue(ok, f"step {step} corrupted: {(first_b, last_b)}")
            self.assertTrue(bool(torch.all(self.src == poison)))

    def test_wait_batch_on_stream_guards_and_seal(self) -> None:
        self.src.fill_(42)
        torch.cuda.synchronize(0)
        self.target.fill(0)

        bid = self.initiator.transfer_submit_write(
            self.target.peer, self.src.data_ptr(), self.target.dst_ptr, NUM_BYTES
        )
        self.assertNotEqual(bid, 0)
        self.assertEqual(
            self.initiator.wait_batch_on_stream(0, self.stream.cuda_stream),
            ERR_INVALID_ARGUMENT,
        )
        for bad_stream in (0, CUDA_STREAM_LEGACY, CUDA_STREAM_PER_THREAD):
            self.assertEqual(
                self.initiator.wait_batch_on_stream(bid, bad_stream),
                ERR_INVALID_ARGUMENT,
            )

        cap_stream = torch.cuda.Stream(device=0)
        scratch = torch.zeros(1024, dtype=torch.float32, device="cuda:0")
        with torch.cuda.graph(torch.cuda.CUDAGraph(), stream=cap_stream):
            scratch.add_(1.0)
            cap_rc = self.initiator.wait_batch_on_stream(bid, cap_stream.cuda_stream)
            scratch.add_(2.0)
        self.assertEqual(cap_rc, ERR_NOT_IMPLEMENTED)

        # Preflight failures must leave the batch unsealed; second wait must reject.
        self.assertEqual(
            self.initiator.wait_batch_on_stream(bid, self.stream.cuda_stream), 0
        )
        self.assertEqual(
            self.initiator.wait_batch_on_stream(bid, self.stream.cuda_stream),
            ERR_INVALID_ARGUMENT,
        )
        self.assertEqual(_poll_batch_until_done(self.initiator, bid), 1)
        self.stream.synchronize()
        ok, first_b, last_b = self.target.verify_all(42)
        self.assertTrue(ok, f"dst mismatch: {(first_b, last_b)}")

    def test_nvlink_producer_event_fails_closed(self) -> None:
        ev = torch.cuda.Event(enable_timing=False)
        ev.record(self.stream)
        self.assertNotEqual(ev.cuda_event, 0)
        self.assertEqual(
            self.initiator.batch_transfer_async_write(
                self.target.peer,
                [self.src.data_ptr()],
                [self.target.dst_ptr],
                [NUM_BYTES],
                producer_event_ptr=ev.cuda_event,
            ),
            0,
        )
        self.stream.synchronize()


class TestMnnvlStreamOrderedTransfer(unittest.TestCase):
    def test_two_edge_producer_event_and_wait_batch_on_stream(self) -> None:
        if not torch.cuda.is_available() or torch.cuda.device_count() < 2:
            self.skipTest("requires at least 2 CUDA GPUs")
        if not _tent_env_enabled():
            self.skipTest("requires MC_USE_TENT=1")
        from mooncake.engine import SUPPORT_CUDA, SUPPORT_MNNVL, SUPPORT_TENT

        if not (SUPPORT_TENT and SUPPORT_CUDA and SUPPORT_MNNVL):
            self.skipTest("requires TENT, CUDA, and MNNVL support")

        completed = subprocess.run(
            [sys.executable, __file__, "--mnnvl-child"],
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)


if __name__ == "__main__":
    if "--mnnvl-child" in sys.argv:
        _run_mnnvl_child()
    else:
        unittest.main()
