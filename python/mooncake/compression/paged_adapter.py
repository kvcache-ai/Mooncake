"""Paged Store execution with leased headers and overlapped restore banks."""

from __future__ import annotations

import ctypes
from collections.abc import Sequence
from contextlib import contextmanager
from typing import Any

from .contracts import BufferSpan, PagedKVCodecProvider
from .errors import (
    CompressionError,
    FormatMismatchError,
    QuarantinedSlotError,
    UnsupportedCapabilityError,
)
from .formats import (
    MANIFEST_HEADER_BYTES,
    StoreManifest,
    format_partition_key,
    normalize_component,
)
from .slots import BoundedSlotPool
from .store_base import (
    StoreAdapterBase,
    _admitted,
    _drain,
    _write_config,
    ensure_store_supports_codec,
)


def _sync_all(evs: list[tuple[int, Any]], paged: Any) -> None:
    while evs:
        sid, ev = evs.pop(0)
        if ev is not None and hasattr(ev, "synchronize"):
            ev.synchronize()
        else:
            paged.synchronize_slot(sid)


class PagedStoreAdapter(StoreAdapterBase):
    def __init__(
        self,
        store,
        provider: PagedKVCodecProvider,
        *,
        slicer=None,
        format_tag=None,
    ):
        super().__init__(store, provider, slicer=slicer, format_tag=format_tag)
        if (
            self.capabilities.wire_framing != "manifest_inline"
            or self.capabilities.memory_domain != "device"
        ):
            raise UnsupportedCapabilityError("Paged operations require manifest_inline")
        ensure_store_supports_codec(store, self.capabilities)
        self._slot_pool = BoundedSlotPool(int(provider.slot_count()))
        self._headers = BoundedSlotPool(self.slicer.max_items)
        self._header_arena = memoryview(
            bytearray(MANIFEST_HEADER_BYTES * self._headers.slot_count)
        )
        self._header_base = ctypes.addressof(
            ctypes.c_char.from_buffer(self._header_arena)
        )
        self._hdr_addr = None

    def _close_resources(self, run, drain_timeout):
        run("slots", self._slot_pool.begin_close, drain_timeout=drain_timeout)
        run("headers", self._unregister)
        super()._close_resources(run, drain_timeout)

    @contextmanager
    def _registration(self):
        # Change the MR only while quiescent. Do not hold the condition over Store calls.
        with self._idle:
            if self._state != "open" or self._active:
                raise RuntimeError("Header registration requires an idle, open adapter")
            self._state = "registering"
            self._active += 1
        try:
            yield
        finally:
            with self._idle:
                self._active -= 1
                if self._state == "registering":
                    self._state = "open"
                self._idle.notify_all()

    def register_header_buffers(self) -> list[BufferSpan]:
        with self._registration():
            if self._hdr_addr is not None:
                return []
            addr, size = self._header_base, len(self._header_arena)
            reg = getattr(self.store, "register_buffer", None)
            if callable(reg):
                rc = reg(addr, size)
                if rc != 0:
                    raise CompressionError(f"register_buffer failed: {rc}")
                self._hdr_addr = addr
            return [(addr, size)]

    def unregister_header_buffers(self):
        with self._registration():
            self._unregister()

    def _unregister(self):
        if self._hdr_addr is not None:
            rc = self.store.unregister_buffer(self._hdr_addr)
            if rc:
                raise CompressionError(f"unregister_buffer failed: {rc}")
            self._hdr_addr = None

    def key_for_part(
        self,
        logical_key: str,
        part: int | str,
        *,
        profile_tag: str | None = None,
    ) -> str:
        if profile_tag is None:
            wp = getattr(self.provider, "wire_profile", None)
            if not isinstance(wp, str) or len(wp) != 64:
                raise CompressionError(
                    "manifest_inline requires 64-char hex wire_profile"
                )
            profile_tag = wp[:16]
        return format_partition_key(
            self._format_tag,
            logical_key,
            profile_tag=profile_tag,
            part=part,
        )

    def _profiles(self):
        primary = self.provider.wire_profile
        return (
            primary,
            *(
                a
                for a in getattr(self.provider, "alternatives", ())
                if isinstance(a, str) and len(a) == 64 and a != primary
            ),
        )

    @_admitted
    def batch_is_exist(
        self, keys: Sequence[str], *, parts: Sequence[int | str] = (0, 1)
    ) -> list[int]:
        if not keys:
            return []
        if not callable(getattr(self.store, "batch_is_exist", None)):
            raise UnsupportedCapabilityError("Store lacks batch_is_exist")
        if not parts:
            raise ValueError("Paged operations require at least one component")
        result = [1] * len(keys)
        pending = [(i, p) for i in range(len(keys)) for p in parts]
        for profile in self._profiles():
            raw = self._exists(
                [
                    self.key_for_part(keys[i], p, profile_tag=profile[:16])
                    for i, p in pending
                ]
            )
            missing = []
            for (i, p), rc in zip(pending, raw, strict=True):
                if rc < 0:
                    result[i] = min(result[i], rc)
                elif rc != 1:
                    missing.append((i, p))
            pending = missing
            if not pending:
                break
        for i, _ in pending:
            result[i] = min(result[i], 0)
        return result

    def _paged_ok(self, keys, blocks, valid, parts):
        if not (len(keys) == len(blocks) == len(valid)) or not parts:
            raise ValueError("Invalid paged batch dimensions or empty parts")
        return self._slot_pool, self.provider

    def _hdr_span(self, j: int) -> BufferSpan:
        if not 0 <= j < self._headers.slot_count:
            raise IndexError("Header index outside registered arena")
        return self._header_base + j * MANIFEST_HEADER_BYTES, MANIFEST_HEADER_BYTES

    def _buf_batches(self, op, keys, spans, *, select=None, indices=None):
        sizes = [[n for _, n in obj] for obj in spans]
        for s, e in self.slicer.iter_ranges(len(keys), [sum(x) for x in sizes]):
            cfg = select(indices[s:e]) if select else None
            res = op(
                keys[s:e],
                [[a for a, _ in obj] for obj in spans[s:e]],
                sizes[s:e],
                *(() if cfg is None else (cfg,)),
            )
            if len(res) != e - s:
                raise CompressionError("Unexpected multi-buffer result length")
            yield from res

    @_admitted
    def put_paged_blocks(
        self,
        keys: Sequence[str],
        block_ids_by_group: Sequence[list[list[int]]],
        *,
        valid_tokens_by_group: Sequence[dict[int, int]],
        parts: Sequence[int | str] = (0, 1),
        replicate_config: Any = None,
    ) -> tuple[list[int], int]:
        select = _write_config(replicate_config, len(keys))
        pool, paged = self._paged_ok(
            keys, block_ids_by_group, valid_tokens_by_group, parts
        )
        st, total = [0] * len(keys), 0
        w = min(
            pool.slot_count - len(pool.quarantined_slots()),
            self.slicer.max_items,
            self._headers.slot_count,
        )
        if keys and w <= 0:
            raise QuarantinedSlotError("All compression slots are quarantined")
        for begin in range(0, len(keys), w or 1):
            idxs = list(range(begin, min(begin + w, len(keys))))
            with pool.lease_many(
                len(idxs), timeout=60, on_error_drain=paged.synchronize_slot
            ) as sids, self._headers.lease_many(len(idxs)) as headers:
                for part in parts:
                    act = [
                        (i, sid)
                        for i, sid in zip(idxs, sids, strict=True)
                        if st[i] == 0
                    ]
                    if not act:
                        continue
                    objs, sps = [], []
                    for j, (i, sid) in enumerate(act):
                        enc = paged.compress(
                            paged.plan_chunk(
                                sid,
                                block_ids_by_group[i],
                                part,
                                valid_tokens_by_group[i],
                            )
                        )
                        if getattr(enc, "event", None) is not None and hasattr(
                            enc.event, "synchronize"
                        ):
                            enc.event.synchronize()
                        header = StoreManifest.from_bytes(enc.descriptor)
                        cid, _ = normalize_component(part)
                        if (
                            (cid >= 0 and header.component_id != cid)
                            or header.profile.hex() != paged.wire_profile
                            or header.lengths != tuple(n for _, n in enc.buffers)
                            or any(n and not addr for addr, n in enc.buffers)
                        ):
                            raise FormatMismatchError(
                                "Inconsistent encoded segment metadata"
                            )
                        self._header(headers[j])[:] = enc.descriptor
                        objs.append(self.key_for_part(keys[i], part))
                        sps.append(
                            [
                                self._hdr_span(headers[j]),
                                *((a, n) for a, n in enc.buffers if n),
                            ]
                        )
                    rcs = list(
                        self._buf_batches(
                            self.store.batch_put_from_multi_buffers,
                            objs,
                            sps,
                            select=select,
                            indices=[i for i, _ in act],
                        )
                    )
                    for j, (i, _) in enumerate(act):
                        st[i] = min(0, rcs[j])
                    total += sum(
                        sum(n for _, n in sp)
                        for sp, rc in zip(sps, rcs, strict=True)
                        if rc >= 0
                    )
        return st, total

    def _header(self, slot):
        offset = slot * MANIFEST_HEADER_BYTES
        return self._header_arena[offset : offset + MANIFEST_HEADER_BYTES]

    def _probe_manifests(self, keys, targets, profile):
        # Read just the prefix to plan variable-length scatter destinations.
        digest = bytes.fromhex(profile)
        found, miss, total = {}, [], 0
        width = min(
            self._headers.slot_count,
            self.slicer.max_items,
            max(1, self.slicer.max_bytes // MANIFEST_HEADER_BYTES),
        )
        for start in range(0, len(targets), width):
            batch = targets[start : start + width]
            names = [
                [self.key_for_part(keys[i], part, profile_tag=profile[:16])]
                for i, part in batch
            ]
            offsets = [[[0]]] * len(batch)
            with self._headers.lease_many(len(batch)) as headers:
                results = self.store.get_into_ranges(
                    [self._hdr_span(j)[0] for j in headers],
                    names,
                    offsets,
                    offsets,
                    [[[MANIFEST_HEADER_BYTES]]] * len(batch),
                )
                for (i, part), j, [[rc]] in zip(batch, headers, results, strict=True):
                    if rc != MANIFEST_HEADER_BYTES:
                        miss.append((i, part, min(-1, rc)))
                        continue
                    total += rc
                    try:
                        desc = bytes(self._header(j))
                        m = StoreManifest.from_bytes(desc)
                        cid, _ = normalize_component(part)
                        if (cid >= 0 and m.component_id != cid) or m.profile != digest:
                            raise FormatMismatchError("Wrong component or profile")
                        found[i, part] = (m, desc, profile)
                    except FormatMismatchError:
                        miss.append((i, part, -1))
        return found, miss, total

    def _read_wave(self, keys, slots, part, manifests, profiles):
        ready, failed, total = [], {}, 0
        todo = {i: manifests[i, part] for i in slots}
        for rank, profile in enumerate(profiles):
            if rank:
                # Retry only beyond the profile selected by the initial header probe.
                retry = [
                    (i, part)
                    for i in failed
                    if manifests[i, part][2] in profiles[:rank]
                ]
                if not retry:
                    continue
                found, _, n = self._probe_manifests(keys, retry, profile)
                total += n
                todo = {i: desc for (i, _), desc in found.items()}
            objs, spans, indices = [], [], []
            for i, (m, desc, candidate) in todo.items():
                sid, bufs = slots[i]
                if len(m.lengths) != len(bufs) or any(
                    n > c or (n and not a) for (a, c), n in zip(bufs, m.lengths)
                ):
                    failed[i] = -1
                    continue
                objs.append(
                    self.key_for_part(keys[i], part, profile_tag=candidate[:16])
                )
                spans.append(
                    [(a, n) for (a, _), n in zip(bufs, m.lengths, strict=True) if n]
                )
                indices.append(i)
            if not indices:
                continue
            # Re-read the header with the data. Eviction and reinsertion between
            # the probe and this fetch must never decode a changed layout.
            with self._headers.lease_many(len(indices)) as headers:
                for j, sp in zip(headers, spans, strict=True):
                    sp.insert(0, self._hdr_span(j))
                results = self._buf_batches(
                    self.store.batch_get_into_multi_buffers, objs, spans
                )
                for i, j, rc in zip(indices, headers, results, strict=True):
                    m, desc, _ = todo[i]
                    total += max(0, rc)
                    if (
                        rc != MANIFEST_HEADER_BYTES + sum(m.lengths)
                        or self._header(j) != desc
                    ):
                        failed[i] = min(-1, rc)
                        continue
                    ready.append((i, slots[i][0], m, desc))
                    failed.pop(i, None)
            if not failed:
                break
        return ready, failed, total

    @_admitted
    def get_paged_blocks(
        self,
        keys: Sequence[str],
        block_ids_by_group: Sequence[list[list[int]]],
        *,
        valid_tokens_by_group: Sequence[dict[int, int]],
        parts: Sequence[int | str] = (0, 1),
    ) -> tuple[list[int], int]:
        pool, paged = self._paged_ok(
            keys, block_ids_by_group, valid_tokens_by_group, parts
        )
        profiles = self._profiles()
        st, total = [0] * len(keys), 0
        mw = max(
            1,
            min(
                self.slicer.max_items,
                max(1, self.slicer.max_bytes // MANIFEST_HEADER_BYTES),
            )
            // len(parts),
        )
        for begin in range(0, len(keys), mw):
            idxs = list(range(begin, min(begin + mw, len(keys))))
            manifests, miss, read = self._probe_manifests(
                keys, [(i, p) for i in idxs for p in parts], profiles[0]
            )
            total += read
            for alt in profiles[1:]:
                if not miss:
                    break
                af, miss, ar = self._probe_manifests(
                    keys, [(i, p) for i, p, _ in miss], alt
                )
                manifests.update(af)
                total += ar
            for i, _, rc in miss:
                st[i] = min(-1, rc)
            ready = [i for i in idxs if st[i] == 0]
            if not ready:
                continue
            avail = min(
                pool.slot_count - len(pool.quarantined_slots()),
                self.slicer.max_items,
                self._headers.slot_count,
            )
            if avail <= 0:
                raise QuarantinedSlotError("All compression slots are quarantined")
            pipe = avail >= 2 and (len(ready) > 1 or len(parts) > 1)
            bw = min(len(ready), (avail // 2) if pipe else avail)
            tasks = [
                (ready[p : p + bw], part)
                for p in range(0, len(ready), bw)
                for part in parts
            ]
            banks = 2 if pipe else 1
            with pool.lease_many(
                banks * bw, timeout=60, on_error_drain=paged.synchronize_slot
            ) as sids:
                events = [[] for _ in range(banks)]

                def prepare(t):
                    chunk, part = tasks[t]
                    start = (t % banks) * bw
                    slots = {
                        i: (sid, paged.slot_buffers(sid))
                        for i, sid in zip(chunk, sids[start : start + bw])
                        if st[i] == 0
                    }
                    return keys, slots, part, manifests, profiles

                pending = None
                try:
                    if pipe:
                        ex = self._io_pool()
                        pending = ex.submit(self._read_wave, *prepare(0))
                    for t, (_, part) in enumerate(tasks):
                        bank = t % banks
                        items, errors, n = (
                            pending.result()
                            if pending is not None
                            else self._read_wave(*prepare(t))
                        )
                        total += n
                        for i, rc in errors.items():
                            st[i] = rc
                        pending = None
                        if pipe and t + 1 < len(tasks):
                            _sync_all(events[bank ^ 1], paged)
                            # Own the next read before any fallible codec call.
                            pending = ex.submit(self._read_wave, *prepare(t + 1))
                        for i, sid, m, desc in items:
                            if st[i] != 0:
                                continue
                            try:
                                plan = paged.plan_chunk(
                                    sid,
                                    block_ids_by_group[i],
                                    part,
                                    valid_tokens_by_group[i],
                                )
                                ev = paged.decompress(
                                    plan, m.lengths, desc, synchronize=False
                                )
                                events[bank].append((sid, ev))
                            except FormatMismatchError:
                                st[i] = -1
                                paged.synchronize_slot(sid)
                        if not pipe:
                            _sync_all(events[bank], paged)
                finally:
                    _drain(pending)
                    for bank_events in events:
                        _sync_all(bank_events, paged)
        return st, total
