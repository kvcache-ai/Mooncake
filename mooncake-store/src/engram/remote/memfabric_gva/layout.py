"""Deterministic placement in MemFabric BM's per-rank HBM windows."""

from ..rendezvous import fingerprint

_BM_LOCAL_ALIGN = 2 << 20
_BM_WINDOW_ALIGN = 1 << 30
_BM_48_BIT_LIMIT = 32 << 40


class BmLayout:
    def __init__(self, tables, owners, num_shards, num_callers):
        if set(tables) != set(owners):
            raise ValueError("Every table needs one storage owner")
        self.tables = tables
        self.owners = owners
        self.num_callers = num_callers
        self.world = num_shards * num_callers
        if self.world > 1024:
            raise ValueError("MemFabric BM supports at most 1024 ranks")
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
            # Keep each owner's physical HBM contribution balanced across callers.
            rank = min(
                range(owner * num_callers, (owner + 1) * num_callers),
                key=lambda candidate: (used[candidate], candidate),
            )
            self.rank[name] = rank
            self.offset[name] = used[rank]
            used[rank] += tables[name]["num_rows"] * self.width
        self.local_sizes = [
            max(
                _BM_LOCAL_ALIGN,
                (size + _BM_LOCAL_ALIGN - 1) // _BM_LOCAL_ALIGN * _BM_LOCAL_ALIGN,
            )
            for size in used
        ]
        self.stride = (
            (max(self.local_sizes) + _BM_WINDOW_ALIGN - 1)
            // _BM_WINDOW_ALIGN
            * _BM_WINDOW_ALIGN
        )
        self.enable_56bits_gva = self.stride * self.world > _BM_48_BIT_LIMIT
        self.identity = fingerprint(
            [tables, owners, num_shards, num_callers, self.local_sizes, self.stride]
        )

    def local_names(self, shard):
        return [name for name in sorted(self.tables) if self.owners[name] == shard]
