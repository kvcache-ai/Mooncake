"""MemFabric Engram backend with SHARED Host rows or explicit BM placement."""

import contextlib
import ctypes
import hashlib

import numpy as np

from . import BmOptions, HostOptions, validate_options
from .layout import BmLayout
from .runtime import acquire, release


class MemFabricBackend:
    """Join Master at construction, defer collective allocation until loading."""

    retry_close = True

    def __init__(self, config, tables, namespace):
        from ..control import Assignment

        self.options = validate_options(config.backend, config.backend_options)
        self.config = config
        self.tables = tables
        self.namespace = namespace
        self.pool = None
        if len({spec["row_bytes"] for spec in tables.values()}) != 1:
            raise ValueError("MemFabric requires equal byte-row widths")
        if isinstance(self.options, BmOptions) and len(tables) < config.group_size:
            raise ValueError("More storage nodes than Engram tables")
        # Readers and contributors join the same group. Distinct native
        # pools must not share a Master assignment.
        suffix = (
            (self.options.store_url,) if isinstance(self.options, HostOptions) else ()
        )
        self.assignment = Assignment(config, pool_suffix=suffix)

    def _host_pool(self):
        from .host import HostBackend

        self.assignment.check()
        if self.pool is None:
            self.pool = HostBackend(
                self.config, self.tables, self.assignment, self.namespace, self.options
            )
        return self.pool

    def local_row_range(self, name):
        if not isinstance(self.options, HostOptions):
            raise NotImplementedError("BM uses whole-table placement")
        return self._host_pool().local_range(name)

    def mapped_rows(self, name):
        if not isinstance(self.options, HostOptions):
            return None
        if self.pool is None or not self.pool.ready:
            raise RuntimeError("Publish Host tables before borrowing mappings")
        self.assignment.check()
        return self.pool.views.get(name)

    def populate_and_sync(self, local_tables, *, table_owners):
        if isinstance(self.options, HostOptions):
            if table_owners is not None:
                raise ValueError("Host offload assigns rows through contribute")
            self._host_pool().populate(local_tables)
            return

        if table_owners is None:
            raise ValueError("BM requires table_owners")
        if self.pool is not None:
            raise RuntimeError("BM tables already published")
        self.assignment.check()
        config = self.config
        self.pool = MemFabricGvaBackend(
            tables=self.tables,
            namespace=self.namespace,
            local_tables=local_tables,
            owners=table_owners,
            shard_id=self.assignment.shard_id,
            num_shards=self.assignment.group_size,
            caller_id=config.caller_id,
            num_callers=config.num_callers,
            max_lookup_rows=config.max_lookup_rows,
            timeout=config.timeout,
            assignment=self.assignment,
            config=self.options,
        )

    def lookup(self, names, ids, output, stream, offsets):
        if self.pool is None:
            raise RuntimeError("Call populate_and_sync before remote lookup")
        self.pool.lookup(names, ids, output, stream, offsets)

    def close(self):
        if self.pool is not None:
            self.pool.close()
            self.pool = None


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
        self.layout = BmLayout(tables, owners, num_shards, num_callers)
        self.namespace = namespace
        self.timeout = timeout
        self.rank = shard_id * num_callers + caller_id
        self.capacity = max_lookup_rows
        self.metadata = {}
        self.closed = False
        self.bm = self.handle = self.kernel = None
        self.rank_gvas = {}
        self._runtime_owned = False
        self.bm_id = config.bm_id
        if torch.npu.is_current_stream_capturing():
            raise RuntimeError("Initialize MemFabric GVA before graph capture")
        if set(local_tables) != set(self.layout.local_names(shard_id)):
            raise ValueError("local_tables must contain this node's assigned tables")
        if self.layout.world < 1 or self.capacity < 1:
            raise ValueError("Invalid MemFabric GVA group or lookup capacity")
        if config.start_store and self.rank != 0:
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
            config.bm_id,
            architecture,
        ]
        rendezvous.publish(f"layout/{self.rank}", identity)
        for rank in range(self.layout.world):
            if rendezvous.wait(f"layout/{rank}") != identity:
                raise ValueError("MemFabric GVA group layout mismatch")
        self.assignment.check()
        self.bm = acquire(
            config.store_url,
            self.layout.world,
            self.rank,
            self.device,
            self.bm_id,
            config.start_store,
            timeout,
        )
        self._runtime_owned = True
        self.handle = self.bm.create2(
            self.bm_id,
            local_dram_size=0,
            max_dram_size=0,
            local_hbm_size=self.layout.local_sizes[self.rank],
            max_hbm_size=self.layout.stride,
            data_op_type=self.bm.BmDataOpType.SDMA,
            enable_56bits_gva=self.layout.enable_56bits_gva,
        )
        if self.handle.join() != 0:
            raise RuntimeError("MemFabric BM join failed")
        if self.handle.local_mem_size() < self.layout.local_sizes[self.rank]:
            raise RuntimeError("MemFabric BM contributed less HBM than requested")
        for rank in range(self.layout.world):
            address = self.handle.peer_rank_ptr(rank)
            if not address:
                raise RuntimeError(f"MemFabric BM has no HBM GVA for rank {rank}")
            self.rank_gvas[rank] = int(address)
        addresses = [self.rank_gvas[rank] for rank in range(self.layout.world)]
        rendezvous.publish(f"addresses/{self.rank}", addresses)
        for rank in range(self.layout.world):
            if rendezvous.wait(f"addresses/{rank}") != addresses:
                raise RuntimeError("MemFabric BM peers disagree on GVA layout")
        local_va = self.handle.gva_to_va(
            self.rank_gvas[self.rank], self.bm.BmMemType.LOCAL_DEVICE
        )
        if not local_va:
            raise RuntimeError("MemFabric BM local HBM GVA has no device VA")
        acl = ctypes.CDLL("libascendcl.so")
        acl.aclrtMemcpy.argtypes = (
            ctypes.c_void_p,
            ctypes.c_size_t,
            ctypes.c_void_p,
            ctypes.c_size_t,
            ctypes.c_int,
        )
        acl.aclrtMemcpy.restype = ctypes.c_int
        probes = {}
        for name in self.layout.local_names(self.rank // self.layout.num_callers):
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
                destination = local_va + self.layout.offset[name]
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
                probes[name] = hashlib.sha256(rows[0].tobytes()).hexdigest()
        # A BM join publishes addresses, not populated table contents.
        rendezvous.publish(f"ready/{self.rank}", probes)
        expected = {}
        for rank in range(self.layout.world):
            expected.update(rendezvous.wait(f"ready/{rank}"))
        self._probe_direct_access(expected)
        rendezvous.publish(f"validated/{self.rank}", True)
        for rank in range(self.layout.world):
            if rendezvous.wait(f"validated/{rank}") is not True:
                raise RuntimeError("MemFabric BM direct access validation failed")
        self.assignment.check()

    def _probe_direct_access(self, expected):
        """Read one real row per nonempty table before enabling lookup."""
        import torch

        stream = torch.npu.current_stream()
        for name, spec in self.layout.tables.items():
            if not spec["num_rows"]:
                continue
            if name not in expected:
                raise RuntimeError(f"Missing MemFabric BM probe digest: {name}")
            ids = torch.zeros((1, 1), dtype=torch.int64, device="npu")
            output = torch.empty(
                (1, 1, self.layout.width), dtype=torch.uint8, device="npu"
            )
            self.lookup([name], ids, output, stream.npu_stream, (0,))
            stream.synchronize()
            digest = hashlib.sha256(output.cpu().numpy()[0, 0].tobytes()).hexdigest()
            if digest != expected[name]:
                raise RuntimeError(f"MemFabric BM direct read mismatch: {name}")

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
                    self.rank_gvas[self.layout.rank[n]] + self.layout.offset[n]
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

            if force:
                with contextlib.suppress(Exception):
                    torch.npu.synchronize(self.device)
                with contextlib.suppress(Exception):
                    self.handle.leave()
                with contextlib.suppress(Exception):
                    self.handle.destroy()
                self.handle = None
            else:
                torch.npu.synchronize(self.device)
                rendezvous = self.assignment.rendezvous(
                    self.namespace, "memfabric_gva", self.timeout
                )
                rendezvous.publish(f"closed/{self.rank}", True)
                for rank in range(self.layout.world):
                    if rendezvous.wait(f"closed/{rank}") is not True:
                        raise RuntimeError(
                            "MemFabric BM peers did not finish using GVA"
                        )
                if self.handle.leave() != 0:
                    raise RuntimeError("MemFabric BM leave failed")
                self.handle.destroy()
                self.handle = None
        if self._runtime_owned:
            release(self.bm_id)
            self._runtime_owned = False
        self.metadata.clear()
        self.closed = True
