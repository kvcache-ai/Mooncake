# KV Event Subscriber Guide

How to consume the Mooncake Store KV event stream. For why the publisher is
built the way it is, see [publisher-design](publisher-design.md).

## Transport

Events arrive on a ZMQ `PUB` socket as a three-frame multipart message:

| Frame | Contents |
|---|---|
| 0 | Topic. Always empty, but always present. |
| 1 | Unsigned 64-bit big-endian sequence number, 8 bytes. |
| 2 | MessagePack payload. |

The payload is a 3-element array: `[timestamp_ms, [event_map, ...], dp_rank]`.
One message carries up to 64 events, so a subscriber must iterate the middle
element rather than assuming one event per message.

## Event envelope

Every event map contains these fields:

| Field | Type |
|---|---|
| `event_id` | `u64`, monotonic per publisher process |
| `timestamp` | `i64` milliseconds |
| `event_type` | `stored`, `removed`, or `cleared` |
| `model_name` | string or nil |
| `block_size` | `u32`, nil when configured as 0 |
| `additional_salt` | string or nil |
| `lora_name` | string or nil |
| `tenant_id` | string |
| `backend_id` | string |
| `medium` | string or nil |
| `dp_rank` | `u32` |

`stored` and `removed` add `group_id`, `object_key` (unless
`kv_events_emit_object_key=false`), `seq_hashes`, and `base_block_idx`. `stored`
additionally carries `parent_hash`, `token_ids`, and `session_id`.

`session_id` is the write attribution committed with the object, or nil when
the object is untagged. It names a single session and does not enumerate every
session that reused the object. `removed` and `cleared` carry no `session_id`.

## Keys are not interpreted

Store never parses, splits, or interprets an object key. The raw Store key is
forwarded verbatim as `object_key`, and every field that would require
interpreting it is empty or nil:

- `seq_hashes` and the legacy `block_hashes` are always empty arrays;
- `token_ids` and `parent_hash` are always nil on `stored`;
- `base_block_idx` is always nil.

A subscriber that needs block-level identity must derive it from `object_key`
itself using whatever convention the producer applied. Do not expect Mooncake to
supply block hashes, token ids, or block depth.

## Media

`medium` is normalized to exactly two logical tiers: `cpu` for memory replicas,
`disk` for every non-memory class (local disk, NVMe-oF, DFS). One event names one
medium.

## Stored

`stored` announces that the object is readable on the event's medium. Treat
repeated `stored` for the same object/backend/medium as idempotent, and do not
infer physical replica count from event count.

An Upsert of an existing object publishes `removed` for the old value and
`stored` for the replacement, in that order. There is no separate update event.

## Removed

`removed` retracts availability for the event's medium only. Other media for the
same object may remain valid, so drop the object entirely only once no medium
remains.

Treat repeated `removed` for the same object/backend/medium as idempotent. The
publisher does not deduplicate retractions, so a subscriber that reference-counts
media instead of storing a set can decrement past zero.

## Cleared

`cleared` is envelope-only. It omits `object_key`, `group_id`, `seq_hashes`,
`block_hashes`, and `base_block_idx` entirely rather than emitting them as nil,
and carries `medium=nil`. It means every object under the event's
`backend_id + tenant_id` is gone.

Mooncake emits `cleared` when a `RemoveAll` actually empties a tenant. It is not
emitted for a tenant that held no objects, and it is not emitted when any object
was skipped (for example a still-leased object without `force`).

## Legacy compatibility

With `kv_events_emit_legacy_compat=true` (the default) each event also carries a
`type` field alongside `event_type`:

| `event_type` | legacy `type` |
|---|---|
| `stored` | `BlockStored` |
| `removed` | `BlockRemoved` |
| `cleared` | `AllBlocksCleared` |

Per-object events additionally carry an empty `block_hashes` array, and `stored`
carries a nil `parent_block_hash`. Set the flag to `false` to emit only the
RFC #1527 field names.

## Ordering, loss, and recovery

Sequence numbers are strictly monotonic and gap-free while the publisher runs.
Use frame 1 for transport ordering and `event_id` for event ordering within the
stream.

A sequence gap means events were dropped. When the publisher's async queue is
full it drops the oldest events and **reserves the sequence numbers they would
have used**, so a gap is always visible rather than silent. On seeing a gap, a
subscriber must either invalidate the affected `backend_id + tenant_id` state or
reconcile it against the master, which is the authoritative source for key
placement.

By default, subscribers only see live events. Previously stored objects may
never emit another event. If recovery is unavailable, invalidate or reconcile
the index on a disconnect, sequence gap or publisher restart.

### Recover a subscriber index

The master can return live KV metadata and a bounded history of changes.
The cursor tracks the ZMQ batch sequence within a publisher epoch. It is
valid only for the same tenant and prefix. A publisher restart changes the
epoch.

Enable `--kv_events_recovery=true` alongside `--enable_kv_events=true` and
`--kv_events_emit_object_key=true`. Recovery defaults to off. Keep the admin
listener private to trusted clients. The endpoint exposes key and session
metadata and accepts an explicit tenant. The prefix filter reduces the response
size but does not authorize the caller. Existing ZMQ subscribers need no changes.

#### Recovery protocol

Subscribe first and queue live frames. Send a JSON POST to the same master's
`/kv_events/recover` admin endpoint.

```json
{"tenant_id":"default","prefix":"model_","epoch":0,"sequence":0,"snapshot_id":0,"offset":0,"probe":false}
```

- Use epoch zero at startup or after changing scope. For a reconnect, send the
  last applied epoch and sequence with the same tenant and prefix.
- For `snapshot=true`, build an empty private index. For `snapshot=false`,
  start with the index at the requested cursor. Apply the ordered `events`
  array idempotently. It contains stores, removals and tenant clears, including
  changes during the metadata scan. An empty delta may advance the cursor.
- While `next_offset` is nonzero, echo the reply's `epoch`, `sequence`,
  `snapshot_id` and use `next_offset` as the next request's `offset`.
  Verify the snapshot identity on every page. Only publish a complete result.
  Ignore buffered PUB frames through the returned sequence and require the
  next frame to be consecutive.
- A new publisher epoch or expired history triggers a snapshot. Retry from
  the last complete cursor after a timeout, HTTP 503 or a sequence gap. A 503
  can also indicate disabled recovery, concurrent scans, an expired page
  cursor, a missed scan fence or capacity exhaustion.
- Set `probe=true` with no page cursor to check epoch and sequence without a
  metadata scan. This detects a missed final frame on an otherwise idle stream.

#### Shared snapshots

Routers using the same master, tenant and exact key prefix can share a
completed scan for its first 30 seconds, even for an empty or single-page
result. A concurrent caller waits up to five seconds for the scan slot and
checks for a reusable result again before scanning. The cache is local to a
publisher epoch.

If the publisher sequence has advanced, the master appends matching journal
events through the new sequence to a view of the immutable base. Readers at
the same cut can share the same snapshot ID. Earlier readers keep paging
through their original cut. Missing history, an expired base or a view that
would exceed the size limit requires a fresh scan. Failed scans are never
cached. Each router still downloads its own pages and builds its own index.

#### Resource limits

History holds up to 8,192 batches or 32 MiB of estimated event data. A full
scan visits one tenant's metadata and admits one concurrent scan per master.
The publisher has two seconds to pass the post-scan fence. Each response page
targets 512 KiB of in-memory events before JSON encoding. Results are limited
to 384 MiB each. Full snapshots and multi-page deltas share a cache of up
to 16 cursors and 512 MiB, with a 60-second lifetime per cursor and
oldest-first eviction. A shared base counts once, plus each retained view's
additional events. Reading a page does not extend the lifetime. These limits
measure logical content and exclude allocation overhead. A scan that cannot
fit is rejected without returning a partial index.

## Observability

`GET /kv_events/status` on the master admin port reports:

| Field | Meaning |
|---|---|
| `enabled` | Whether a publisher is live |
| `published_batches` | ZMQ messages sent |
| `published_events` | Events inside those messages |
| `dropped_events` | Events dropped by a full queue; each leaves a sequence gap |
| `skipped_keyless_events` | Per-object events suppressed because no `object_key` was available |

A nonzero `skipped_keyless_events` with `kv_events_emit_object_key=false` is
expected: that flag suppresses all `stored` and `removed` events, leaving only
`cleared`.
