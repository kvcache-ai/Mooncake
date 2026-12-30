"""Row-sharded Engram tables backed by MemFabric SHARED Host memory."""

import ctypes
from dataclasses import dataclass, replace
from types import MappingProxyType
from urllib.parse import urlsplit

import numpy as np

from ..rendezvous import fingerprint
from .layout import ShardLayout, row_width


@dataclass(frozen=True)
class MemFabricOptions:
    store_url: str
    contribute: bool

    def __post_init__(self):
        if not isinstance(self.store_url, str):
            raise ValueError("Expected a TCP store URL")
        endpoint = urlsplit(self.store_url)
        if endpoint.scheme != "tcp" or not endpoint.hostname or not endpoint.port:
            raise ValueError("Host offload requires tcp://host:port")
        if type(self.contribute) is not bool:
            raise ValueError("Host offload requires contribute=True or False")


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


class MemFabricBackend:
    """Join Master at construction, defer collective allocation until loading."""

    retry_close = True

    def __init__(self, config, tables, namespace):
        from ..control import Assignment

        try:
            self.options = MemFabricOptions(**config.backend_options)
        except TypeError as exc:
            raise ValueError(f"Invalid MemFabric backend_options: {exc}") from exc
        self.config = config
        self.tables = tables
        self.namespace = namespace
        self.capacity = config.max_lookup_rows
        self.pool = self.storage = self.stream = None
        self.ready = False
        self.metadata = {}
        self.views = {}

        row_width(tables)
        # Include the native endpoint in pool identity, but never the worker's
        # contributor flag. Readers and writers share the same assignment.
        key = fingerprint([config.model_key, self.options.store_url])
        self.assignment = Assignment(replace(config, model_key=key))

    def _offload_config(self, offload, soc):
        native = offload.OffloadConfig()
        native.device_id = self.device.index
        native.world_size = self.config.group_size * self.config.num_callers
        native.store_url = self.options.store_url
        native.scene = offload.Scene.SHARED
        if soc.startswith(("Ascend910B", "Ascend950")):
            native.executor = offload.Executor.AICPU
        return native

    def _ensure_initialized(self):
        self.assignment.check()
        if self.pool is not None:
            return

        import torch
        import torch_npu  # noqa: F401
        from memfabric_hybrid import offload

        if torch.npu.is_current_stream_capturing():
            raise RuntimeError("Join the Host pool before graph capture")
        self.device = torch.device("npu", torch.npu.current_device())
        soc = torch.npu.get_device_name(self.device)
        native = self._offload_config(offload, soc)
        pool = offload.Offload()
        rank, owners = pool.join(
            native, self.options.contribute, max(1, int(self.config.timeout))
        )
        self.pool = pool
        try:
            self.layout = ShardLayout(self.tables, owners, native.world_size)
            self.index = owners.index(rank) if rank in owners else None
            self._check_members(native.world_size, rank, owners)
            native.reserve_size = self.layout.reserve
            native.alloc_size = self.layout.reserve if self.options.contribute else 0
            check(pool.initialize(native), "initialize")
            self._allocate(soc)
        except BaseException:
            self.close()
            raise

    def _check_members(self, world_size, rank, owners):
        config = self.config
        assignment = self.assignment
        # The SDK assigns ranks in join order. Cross-check membership against
        # Mooncake's independent group before publishing any weights.
        rendezvous = assignment.rendezvous(self.namespace, "offload", config.timeout)
        member = assignment.shard_id * config.num_callers + config.caller_id
        identity = fingerprint([self.tables, list(owners), self.options.store_url])
        rendezvous.publish(
            f"member/{member}", [identity, rank, self.options.contribute]
        )
        seen = set()
        for i in range(world_size):
            key, peer, contributes = rendezvous.wait(f"member/{i}")
            if (
                key != identity
                or peer in seen
                or not 0 <= peer < world_size
                or contributes != (peer in owners)
            ):
                raise ValueError("MemFabric group or contributor mismatch")
            seen.add(peer)

    def _allocate(self, soc):
        import torch

        try:
            # Only contributors back the entry table with host memory.
            if self.options.contribute:
                address = self.pool.malloc(self.layout.reserve, 0)
                if not address:
                    raise MemoryError("MemFabric Host allocation failed")
                raw = (ctypes.c_uint8 * self.layout.nbytes).from_address(address)
                self.storage = np.ctypeslib.as_array(raw).reshape(self.layout.shape)
                self.storage[0].fill(0)

            # Readers and contributors must register the same entry layout.
            check(
                self.pool.register_entry_table(self.layout.width, self.layout.slot),
                "register_entry_table",
            )
            self.owners = torch.tensor(
                self.layout.owners, dtype=torch.int64, device=self.device
            )

            # Keep one bounded registered workspace on a single native queue.
            self.stream = torch.npu.Stream(device=self.device)
            self.staging = torch.empty(
                (min(self.capacity, 65536), self.layout.width),
                dtype=torch.uint8,
                device=self.device,
            )
            check(
                self.pool.register_memory(
                    self.staging.data_ptr(), self.staging.numel()
                ),
                "register_memory",
            )

            # Expose optional device views for fused lookup kernels.
            get_mapping = getattr(self.pool, "get_mapped_pool", None)
            if get_mapping and soc.startswith(("Ascend910_93", "Ascend910C")):
                base, stride = get_mapping()
                if base and stride >= self.layout.nbytes:
                    for name, shard in self.layout.shards.items():
                        if shard.rows:
                            bases = self.layout.mapped_bases(name, base, stride)
                            self.views[name] = MappedRows(
                                torch.tensor(
                                    bases, dtype=torch.int64, device=self.device
                                ),
                                shard.per_owner,
                                shard.rows,
                                self.layout.width,
                            )
            torch.npu.synchronize(self.device)
        except Exception as exc:
            self.pool.synchronize("allocate", str(exc) or type(exc).__name__)
            raise
        check(self.pool.synchronize("allocate", ""), "allocate")

    def local_row_range(self, name):
        self._ensure_initialized()
        return self.layout.shards[name].bounds(self.index)

    def populate_and_sync(self, local_tables, *, table_owners):
        if table_owners is not None:
            raise ValueError("Host offload assigns rows through contribute")
        self._ensure_initialized()
        if self.ready:
            raise RuntimeError("Host table publication requires a fresh pool")
        try:
            ranges = {
                name: shard.bounds(self.index)
                for name, shard in self.layout.shards.items()
            }
            expected = {name for name, (lo, hi) in ranges.items() if lo < hi}
            if set(local_tables) != expected:
                raise ValueError("Provide exactly the nonempty local row shards")
            for name in expected:
                rows = local_tables[name]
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
        # Borrowed mappings are invalidated when the shared pool closes.
        return MappingProxyType(self.views)

    def lookup(self, names, ids, output, stream, offsets):
        if not self.ready:
            raise RuntimeError("Call populate_and_sync before remote lookup")
        import torch

        self.assignment.check()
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
        if self.pool is None:
            return
        import torch

        torch.npu.synchronize(self.device)
        if self.ready:
            check(self.pool.synchronize("close", ""), "close")
        check(self.pool.uninitialize(), "uninitialize")
        self.pool = self.storage = self.stream = self.staging = None
        self.ready = False
        self.views.clear()
        self.metadata.clear()
