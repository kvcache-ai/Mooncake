"""MemFabric SHARED pool. Only contributors allocate table storage."""

import ctypes
from dataclasses import dataclass

import numpy as np

from ..rendezvous import fingerprint
from .host_layout import HostLayout


@dataclass(frozen=True)
class MappedRows:
    """Borrowed device addresses, valid only until the Store is closed."""

    bases: object
    rows_per_owner: int
    num_rows: int
    row_bytes: int


def check(status, op):
    if status not in (None, 0):
        raise RuntimeError(f"MemFabric {op} failed: {status}")


class HostBackend:
    def __init__(self, config, tables, assignment, namespace, options):
        self.options = options
        import torch
        import torch_npu  # noqa: F401
        from memfabric_hybrid import offload

        if torch.npu.is_current_stream_capturing():
            raise RuntimeError("Join the Host pool before graph capture")
        self.device = torch.device("npu", torch.npu.current_device())
        self.assignment = assignment
        self.capacity = config.max_lookup_rows
        self.ready = False
        self.closed = False
        self.metadata = {}
        self.views = {}
        self.storage = None
        self.stream = None
        self.pool = offload.Offload()
        native = offload.OffloadConfig()
        native.device_id = self.device.index
        native.world_size = config.group_size * config.num_callers
        native.store_url = self.options.store_url
        native.scene = offload.Scene.SHARED
        soc = torch.npu.get_device_name(self.device)
        if soc.startswith(("Ascend910B", "Ascend950")):
            native.executor = offload.Executor.AICPU
        rank, owners = self.pool.join(
            native, self.options.contribute, max(1, int(config.timeout))
        )
        try:
            self._initialize(
                config, tables, assignment, namespace, native, rank, owners, soc
            )
        except BaseException:
            self.close()
            raise

    def _initialize(
        self, config, tables, assignment, namespace, native, rank, owners, soc
    ):
        self.layout = layout = HostLayout(tables, native.world_size, owners)
        self.index = owners.index(rank) if rank in owners else None
        # The SDK assigns ranks in join order. Cross-check membership against
        # Mooncake's independent group before publishing any weights.
        rendezvous = assignment.rendezvous(namespace, "offload", config.timeout)
        member = assignment.shard_id * config.num_callers + config.caller_id
        identity = fingerprint([tables, list(owners), self.options.store_url])
        rendezvous.publish(
            f"member/{member}", [identity, rank, self.options.contribute]
        )
        seen = set()
        for i in range(native.world_size):
            key, peer, contributes = rendezvous.wait(f"member/{i}")
            if (
                key != identity
                or peer in seen
                or not 0 <= peer < native.world_size
                or contributes != (peer in owners)
            ):
                raise ValueError("MemFabric group or contributor mismatch")
            seen.add(peer)
        native.reserve_size = layout.reserve
        native.alloc_size = layout.reserve if self.options.contribute else 0
        check(self.pool.initialize(native), "initialize")
        self._allocate(config, layout, owners, soc)

    def _allocate(self, config, layout, owners, soc):
        import torch

        try:
            if self.options.contribute:
                address = self.pool.malloc(layout.reserve, 0)
                if not address:
                    raise MemoryError("MemFabric Host allocation failed")
                raw = (ctypes.c_uint8 * (layout.slot * layout.width)).from_address(
                    address
                )
                self.storage = np.ctypeslib.as_array(raw).reshape(
                    layout.slot, layout.width
                )
                self.storage[0].fill(0)
            check(
                self.pool.register_entry_table(layout.width, layout.slot),
                "register_entry_table",
            )
            self.owners = torch.tensor(owners, dtype=torch.int64, device=self.device)
            # Keep one bounded registered workspace on a single native queue.
            self.stream = torch.npu.Stream(device=self.device)
            self.staging = torch.empty(
                (min(self.capacity, 65536), layout.width),
                dtype=torch.uint8,
                device=self.device,
            )
            check(
                self.pool.register_memory(
                    self.staging.data_ptr(), self.staging.numel()
                ),
                "register_memory",
            )
            get_mapping = getattr(self.pool, "get_mapped_pool", None)
            if get_mapping and soc.startswith(("Ascend910_93", "Ascend910C")):
                base, stride = get_mapping()
                if base and stride >= layout.slot * layout.width:
                    for name, shard in layout.shards.items():
                        if shard.rows:
                            bases = layout.mapped_bases(name, base, stride)
                            self.views[name] = MappedRows(
                                torch.tensor(
                                    bases, dtype=torch.int64, device=self.device
                                ),
                                shard.per_owner,
                                shard.rows,
                                layout.width,
                            )
            torch.npu.synchronize(self.device)
        except Exception as exc:
            self.pool.synchronize("allocate", str(exc) or type(exc).__name__)
            raise
        check(self.pool.synchronize("allocate", ""), "allocate")

    def local_range(self, name):
        return self.layout.shards[name].bounds(self.index)

    def populate(self, tables):
        if self.ready or self.closed:
            raise RuntimeError("Host table publication requires a fresh pool")
        try:
            ranges = {name: self.local_range(name) for name in self.layout.shards}
            expected = {name for name, (lo, hi) in ranges.items() if lo < hi}
            if set(tables) != expected:
                raise ValueError("Provide exactly the nonempty local row shards")
            for name in expected:
                rows = tables[name]
                if not isinstance(rows, np.ndarray):
                    rows = rows.detach().numpy()
                start, end = ranges[name]
                if (
                    rows.dtype != np.uint8
                    or not rows.flags.c_contiguous
                    or rows.shape != (end - start, self.layout.width)
                ):
                    raise ValueError(f"Invalid Host byte rows for {name}")
                offset = self.layout.shards[name].offset
                self.storage[offset : offset + end - start] = rows
        except Exception as exc:
            self.pool.synchronize("publish", str(exc) or type(exc).__name__)
            raise
        check(self.pool.synchronize("publish", ""), "publish")
        self.assignment.check()
        self.ready = True

    def lookup(self, names, ids, output, stream, offsets):
        import torch

        self.assignment.check()
        if not self.ready or self.closed:
            raise RuntimeError("Host pool is not ready")
        caller = torch.npu.current_stream(self.device)
        if stream != caller.npu_stream:
            raise ValueError("Supply the current NPU stream")
        if (
            ids.dtype not in (torch.int32, torch.int64)
            or ids.device != self.device
            or ids.ndim != 2
            or ids.shape[1] != len(names)
            or output.device != self.device
            or output.dtype != torch.uint8
            or output.shape != (*ids.shape, self.layout.width)
            or ids.numel() > self.capacity
            or output.stride(-1) != 1
        ):
            raise ValueError("Expected bounded NPU IDs [T,K] and uint8 output [T,K,R]")
        if not ids.numel():
            return
        if ids.untyped_storage().data_ptr() == output.untyped_storage().data_ptr():
            raise ValueError("IDs and output must not alias")
        span = self.layout.width
        for stride, count in sorted(zip(output.stride()[:2], output.shape[:2])):
            if count > 1:
                if stride < span:
                    raise ValueError("Output rows overlap")
                span += (count - 1) * stride
        key = (names, offsets)
        if key not in self.metadata:
            if torch.npu.is_current_stream_capturing():
                raise RuntimeError("Warm up each Host lookup before capture")
            self.metadata[key] = torch.tensor(
                self.layout.metadata(names, offsets),
                dtype=torch.int64,
                device=self.device,
            )
        self.stream.wait_stream(caller)
        try:
            with torch.npu.stream(self.stream):
                entries, mask = self.layout.encode(ids, self.metadata[key], self.owners)
                # Chunk on token boundaries, including head-major output views.
                batch = max(1, len(self.staging) // len(names))
                for start in range(0, len(ids), batch):
                    for col in range(0, len(names), len(self.staging)):
                        sl = (
                            slice(start, start + batch),
                            slice(col, col + len(self.staging)),
                        )
                        encoded = entries[sl].contiguous().view(-1)
                        count = torch.full(
                            (1,), encoded.numel(), dtype=torch.int32, device=self.device
                        )
                        chunk = self.staging[-encoded.numel() :]
                        check(
                            self.pool.entry_gather(chunk, encoded, count, self.device),
                            "entry_gather",
                        )
                        target = output[sl]
                        target.copy_(
                            torch.where(
                                mask[sl].unsqueeze(-1), target, chunk.view_as(target)
                            )
                        )
        finally:
            caller.wait_stream(self.stream)

    def close(self):
        import torch

        if not self.closed:
            torch.npu.synchronize(self.device)
            if self.ready:
                check(self.pool.synchronize("close", ""), "close")
            check(self.pool.uninitialize(), "uninitialize")
            self.closed = True
            self.storage = None
            self.staging = None
            self.views.clear()
            self.metadata.clear()
