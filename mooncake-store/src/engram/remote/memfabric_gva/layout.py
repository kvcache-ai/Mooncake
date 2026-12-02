"""Deterministic placement in MemFabric's symmetric per-rank HBM windows."""

from ..rendezvous import fingerprint

_ALIGN = 2 << 20
_GVA_ALIGN = 1 << 30
_MAX_WINDOW = 4 << 30


class ShmLayout:
    def __init__(self, tables, owners, num_shards, num_callers):
        if set(tables) != set(owners):
            raise ValueError("Every table needs one storage owner")
        self.tables = tables
        self.owners = owners
        self.num_callers = num_callers
        self.world = num_shards * num_callers
        if self.world > 1024:
            raise ValueError("MemFabric SHM supports at most 1024 ranks")
        widths = {spec["row_bytes"] for spec in tables.values()}
        if len(widths) != 1:
            raise ValueError("MemFabric GVA requires equal byte-row widths")
        self.width = widths.pop()
        if self.width > 8192:
            raise ValueError(
                "MemFabric GVA row_bytes exceeds the 8192-byte kernel buffer"
            )
        self.rank = {}
        self.offset = {}
        used = [0] * self.world
        for name in sorted(tables):
            owner = owners[name]
            if type(owner) is not int or not 0 <= owner < num_shards:
                raise ValueError(f"Invalid storage owner for {name}")
            # Every rank pays for the largest allocation, so balance bytes.
            rank = min(
                range(owner * num_callers, (owner + 1) * num_callers),
                key=lambda candidate: (used[candidate], candidate),
            )
            self.rank[name] = rank
            self.offset[name] = used[rank]
            used[rank] += tables[name]["num_rows"] * self.width
        self.local_size = max(_ALIGN, (max(used) + _ALIGN - 1) // _ALIGN * _ALIGN)
        if self.local_size > _MAX_WINDOW:
            raise ValueError("MemFabric SHM requires at most 4 GiB per rank")
        # smem_shm_get_symmetric_size returns maxHBMSize, rounded to 1 GiB.
        self.stride = (self.local_size + _GVA_ALIGN - 1) // _GVA_ALIGN * _GVA_ALIGN
        self.identity = fingerprint(
            [tables, owners, num_shards, num_callers, self.local_size]
        )

    def local_names(self, shard):
        return [name for name in sorted(self.tables) if self.owners[name] == shard]
