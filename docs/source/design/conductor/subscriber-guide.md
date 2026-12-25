# KV Event Subscriber Guide

How to consume the Mooncake Store KV event stream. For why the publisher is
built the way it is, see [publisher-design](publisher-design.md).

## Transport

Events arrive on a ZMQ `PUB` socket as a three-frame multipart message:

| Frame | Contents |
|---|---|
| 0 | Empty on the original endpoint. UTF-8 `sglang-hicache:<key_prefix>` plus a single NUL on the optional PUB. |
| 1 | Unsigned 64-bit big-endian sequence number, 8 bytes. |
| 2 | MessagePack payload. |

The payload is a 3-element array: `[timestamp_ms, [event_map, ...], dp_rank]`.
One message carries up to 64 events, so a subscriber must iterate the middle
element rather than assuming one event per message.

### Subscribing to a single SGLang prefix

Use the original endpoint and an empty subscription for old masters. Switch
only when `GET /kv_events/status` reports `topics_enabled=true` and the writer
uses a supported layout with a nonempty `key_prefix`. Use one stream per
index to avoid duplicate updates. An idle topic does not prove lack of support.

Read the complete `key_prefix` from the SGLang registration. ZeroMQ matches
prefixes, so include the final single NUL to distinguish `blue_Qwen-Qwen3`
from `blue_Qwen-Qwen3_tp2`.

```python
import zmq

sub = zmq.Context.instance().socket(zmq.SUB)
key_prefix = "blue_Qwen-Qwen3"
topic = b"sglang-hicache:" + key_prefix.encode("utf-8") + b"\x00"
sub.setsockopt(zmq.SUBSCRIBE, topic)
sub.connect("tcp://master:5558")
frame, seq, payload = sub.recv_multipart()
assert frame == topic and len(seq) == 8
sequence = int.from_bytes(seq, "big")
```

Check the sequence **before** decoding the usual payload. Track one counter
per endpoint and exact topic, including all tenants on that topic. Global
`event_id` values can skip freely. On a gap, restart, disconnect or stream
switch, invalidate or reconcile all indexed tenants for that stream. A missing
batch could contain a clear for any tenant. Process a received `cleared` in
order for its own tenant and backend. It does not reset the sequence.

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

## Object identity

Topic selection leaves the payload intact. The raw Store key is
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

The original stream starts at 1. Accept any first sequence on a new topic
with an empty index. Expect an increment of one per subsequent batch.
An empty event array on the topic PUB signals queue loss or eviction.
Invalidate that topic across all tenants, even on the first message.
Reusing an evicted prefix also creates a gap. Never compare a topic
sequence with the original stream or another topic.
Use frame 1 for transport ordering and `event_id` for event ordering within the
stream.

On a gap, invalidate or reconcile all affected state before applying the
received events. When the publisher drops queued events it marks the gap
on the next dequeue. It sends an empty batch to affected idle topics so
they can invalidate without waiting for another write. This covers losses
known to the publisher. If ZMQ drops a message in transit, the subscriber
can detect the gap only when a later batch arrives.

There is no replay endpoint and no startup snapshot. A subscriber that joins
after objects were stored receives nothing about them. Publisher state is
per-process and not persisted, so a master restart resets the sequence counter to
1 without emitting a reset signal; a subscriber that filters on monotonic
sequence must be prepared for the counter to move backwards and should reconcile
against the master rather than discarding the new events.

## Observability

`GET /kv_events/status` on the master admin port reports:

| Field | Meaning |
|---|---|
| `enabled` | Whether a publisher is live |
| `published_batches` | Original PUB messages sent |
| `published_events` | Events inside those messages |
| `dropped_events` | Queue drops and original PUB send failures |
| `skipped_keyless_events` | Per-object events suppressed because no `object_key` was available |

See {ref}`master status <master-kv-events-status>` for the additional topic counters.

A nonzero `skipped_keyless_events` with `kv_events_emit_object_key=false` is
expected: that flag suppresses all `stored` and `removed` events, leaving only
`cleared`.
