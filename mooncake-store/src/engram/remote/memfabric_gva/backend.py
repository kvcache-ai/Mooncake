"""A3/A5 Engram lookup from MemFabric SHM global HBM addresses."""

import contextlib
import ctypes

import numpy as np

from .layout import ShmLayout
from .runtime import acquire, release


class MemFabricGvaBackend:
    def __init__(
        self,
        *,
        tables,
        namespace,
        local_tables,
        owners,
        shard_id,
        num_shards,
        caller_id,
        num_callers,
        max_lookup_rows,
        timeout,
        assignment,
        config,
        **_unused,
    ):
        import torch
        import torch_npu  # noqa: F401 - registers PyTorch's NPU device

        self.assignment = assignment
        self.device = torch.npu.current_device()
        self.layout = ShmLayout(tables, owners, num_shards, num_callers)
        self.rank = shard_id * num_callers + caller_id
        self.capacity = max_lookup_rows
        self.metadata = {}
        self.closed = False
        self.shm = self.handle = self.kernel = None
        self._runtime_owned = False
        self.shm_id = config.memfabric_shm_id
        if torch.npu.is_current_stream_capturing():
            raise RuntimeError("Initialize MemFabric GVA before graph capture")
        if set(local_tables) != set(self.layout.local_names(shard_id)):
            raise ValueError("local_tables must contain this node's assigned tables")
        if self.layout.world < 1 or self.capacity < 1:
            raise ValueError("Invalid MemFabric GVA group or lookup capacity")
        if config.memfabric_start_store and self.rank != 0:
            raise ValueError("Only MemFabric rank 0 may start the config store")
        try:
            self._initialize(local_tables, config, namespace, timeout)
        except BaseException:
            with contextlib.suppress(Exception):
                self.close(force=True)
            raise

    def _initialize(self, local_tables, config, namespace, timeout):
        import torch

        from .jit import detect_architecture, load_kernel

        architecture = detect_architecture()
        self.kernel = load_kernel(architecture)
        rendezvous = self.assignment.rendezvous(namespace, "memfabric_gva", timeout)
        identity = [
            self.layout.identity,
            config.memfabric_shm_id,
            architecture,
        ]
        rendezvous.publish(f"layout/{self.rank}", identity)
        for rank in range(self.layout.world):
            if rendezvous.wait(f"layout/{rank}") != identity:
                raise ValueError("MemFabric GVA group layout mismatch")
        self.assignment.check()
        self.shm = acquire(
            config.memfabric_store_url,
            self.layout.world,
            self.rank,
            self.device,
            self.shm_id,
            config.memfabric_start_store,
            timeout,
        )
        self._runtime_owned = True
        self.handle = self.shm.create(
            self.shm_id,
            self.layout.world,
            self.rank,
            self.layout.local_size,
            self.shm.ShmDataOpType.MTE,
            0,
        )
        if not self.handle.gva:
            raise RuntimeError("MemFabric SHM returned an empty GVA")
        if not self.handle.query_support_data_operation() & int(
            self.shm.ShmDataOpType.MTE
        ):
            raise RuntimeError("MemFabric SHM MTE is unavailable")
        self.gva = int(self.handle.gva)
        acl = ctypes.CDLL("libascendcl.so")
        acl.aclrtMemcpy.argtypes = (
            ctypes.c_void_p,
            ctypes.c_size_t,
            ctypes.c_void_p,
            ctypes.c_size_t,
            ctypes.c_int,
        )
        acl.aclrtMemcpy.restype = ctypes.c_int
        for name in self.layout.local_names(self.rank // config.num_callers):
            if self.layout.rank[name] != self.rank:
                continue
            spec = self.layout.tables[name]
            rows = local_tables[name]
            if isinstance(rows, torch.Tensor):
                if rows.device.type != "cpu":
                    raise ValueError("MemFabric population requires CPU byte rows")
                rows = rows.detach().numpy()
            if (
                not isinstance(rows, np.ndarray)
                or rows.dtype != np.uint8
                or rows.shape != (spec["num_rows"], spec["row_bytes"])
                or not rows.flags.c_contiguous
            ):
                raise ValueError(f"Invalid local table {name}")
            if rows.nbytes:
                destination = (
                    self.gva + self.rank * self.layout.stride + self.layout.offset[name]
                )
                if (
                    acl.aclrtMemcpy(
                        ctypes.c_void_p(destination),
                        rows.nbytes,
                        ctypes.c_void_p(rows.ctypes.data),
                        rows.nbytes,
                        1,  # ACL_MEMCPY_HOST_TO_DEVICE
                    )
                    != 0
                ):
                    raise RuntimeError(f"MemFabric table copy failed: {name}")
        if self.handle.barrier() != 0:
            raise RuntimeError("MemFabric SHM population barrier failed")
        self.assignment.check()

    def lookup(self, names, ids, output, stream, offsets):
        import torch

        if self.closed:
            raise RuntimeError("MemFabric GVA store is closed")
        self.assignment.check()
        if stream is None:
            raise NotImplementedError("MemFabric GVA lookup requires an NPU stream")
        if (
            ids.dtype not in (torch.int32, torch.int64)
            or ids.device.type != "npu"
            or ids.device.index != self.device
            or output.device != ids.device
            or output.dtype != torch.uint8
            or ids.ndim != 2
            or ids.shape[1] != len(names)
            or output.shape != (*ids.shape, self.layout.width)
        ):
            raise ValueError("Expected NPU int IDs [T,K] and uint8 output [T,K,R]")
        if ids.numel() > self.capacity:
            raise ValueError("Lookup exceeds max_lookup_rows")
        if any(s < 0 for s in ids.stride()) or output.stride(-1) != 1:
            raise ValueError("Invalid MemFabric GVA tensor strides")
        span = self.layout.width
        for stride, count in sorted(zip(output.stride()[:2], output.shape[:2])):
            if count > 1:
                if stride < span:
                    raise ValueError("Output rows overlap")
                span += (count - 1) * stride
        if ids.untyped_storage().data_ptr() == output.untyped_storage().data_ptr():
            raise ValueError("IDs and output must not alias")
        if not ids.numel():
            return
        key = (tuple(names), tuple(offsets))
        if key not in self.metadata:
            if torch.npu.is_current_stream_capturing():
                raise RuntimeError(
                    "Warm up MemFabric table combinations before capture"
                )
            values = [
                [
                    self.gva
                    + self.layout.rank[n] * self.layout.stride
                    + self.layout.offset[n]
                    for n in names
                ],
                [self.layout.tables[n]["num_rows"] for n in names],
                list(offsets),
            ]
            self.metadata[key] = torch.tensor(
                values, dtype=torch.int64, device=ids.device
            )
            torch.npu.synchronize(self.device)
        metadata = self.metadata[key]
        self.kernel.lookup(
            ids.data_ptr(),
            metadata.data_ptr(),
            output.data_ptr(),
            ids.numel(),
            len(names),
            self.layout.width,
            *ids.stride(),
            *output.stride()[:2],
            ids.dtype == torch.int64,
            stream,
        )

    def close(self, force=False):
        if self.closed:
            return
        if self.handle is not None:
            import torch

            torch.npu.synchronize(self.device)
            if not force and self.handle.barrier() != 0:
                raise RuntimeError("MemFabric peers did not finish using GVA")
            if self.handle.destroy() != 0:
                raise RuntimeError("MemFabric SHM object destruction failed")
            self.handle = None
        if self._runtime_owned:
            release(self.shm_id)
            self._runtime_owned = False
        self.metadata.clear()
        self.closed = True
