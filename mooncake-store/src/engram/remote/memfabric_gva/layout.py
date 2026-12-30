"""Row placement for MemFabric SHARED entry tables."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Shard:
    rows: int
    per_owner: int
    offset: int

    def bounds(self, index):
        if index is None:
            return 0, 0
        start = min(index * self.per_owner, self.rows)
        return start, min(start + self.per_owner, self.rows)


def row_width(tables):
    widths = {spec["row_bytes"] for spec in tables.values()}
    if len(widths) != 1 or not 0 < min(widths) <= 65536:
        raise ValueError("entry_gather requires a common row width in [1,65536]")
    return widths.pop()


class ShardLayout:
    def __init__(self, tables, owners, world_size):
        self.owners = tuple(owners)
        if (
            not owners
            or len(set(owners)) != len(owners)
            or any(not 0 <= rank < world_size for rank in owners)
        ):
            raise ValueError("Expected distinct contributing MemFabric ranks")
        self.width = row_width(tables)
        self.shards = {}
        # Reserve entry zero on each contributor for masked reads.
        slot = 1
        for name in sorted(tables):
            rows = tables[name]["num_rows"]
            size = (rows + len(owners) - 1) // len(owners)
            self.shards[name] = Shard(rows, size, slot)
            slot += size
        if slot * world_size > 1 << 32:
            raise ValueError("MemFabric entry ID exceeds uint32")
        self.slot = slot
        self.shape = (self.slot, self.width)
        self.nbytes = self.slot * self.width
        gib = 1 << 30
        self.reserve = (self.nbytes + gib - 1) // gib * gib

    def mapped_bases(self, name, base, stride):
        if not base or stride < self.nbytes:
            raise ValueError("Invalid MemFabric mapped pool")
        offset = self.shards[name].offset * self.width
        return [base + rank * stride + offset for rank in self.owners]

    def encode(self, ids, metadata, owners):
        """Use device operations only. Never submit an invalid address to the SDK."""
        import torch

        offsets, rows, sizes, starts = metadata.unbind()
        mask = ids == -1
        local = ids.long() - offsets
        valid = (ids >= offsets) & (local < rows)
        torch._assert_async((mask | valid).all(), "Engram row ID out of bounds")
        local = torch.where(valid, local, 0)
        owner = owners[local // sizes]
        entries = owner * self.slot + starts + local % sizes
        return torch.where(valid, entries, owners[0] * self.slot), mask

    def metadata(self, names, offsets):
        shards = [self.shards[name] for name in names]
        return [
            list(offsets),
            [s.rows for s in shards],
            [max(s.per_owner, 1) for s in shards],
            [s.offset for s in shards],
        ]
