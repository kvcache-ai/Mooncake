# Experimental host KV DEFLATE codec

A client-side, lossless codec for complete host KV objects. It follows the
boundary of the FP8 codec proposal (#4346 / #4347): the record is
self-describing, sits above the Store `put` / `get` bytes API, and the master,
Transfer Engine, `ObjectMetadata` and `GetReplicaListResponse` are unchanged.
`ObjectMetadata.size`, replica `object_size`, quota and the object checksum all
describe the stored (encoded) bytes. The logical length lives only in the
record.

Build with `-DWITH_STORE=ON` and `-DSTORE_USE_KV_CODEC=ON` (zlib only) or
`-DSTORE_USE_QAT=ON` (zlib plus qatlib). Both are off by default. QAT needs a
provisioned DC-capable VF, qatlib headers, `libqat` and `libusdm`. A failed QAT
operation raises; there is no silent software retry.

## Namespace

Encoded objects use `__mc_codec__/deflate-raw-v1/<key>`, the same reserved
prefix as #4347. An uninstrumented `get` / `batch_get` of `<key>` therefore
never resolves an encoded object. `MooncakeDistributedStore.kv_storage_key(key)`
returns the physical key for `remove` / `is_exist`. Empty keys are rejected.

## Record (`MCKD`, version 1)

All integers are little-endian.

| Offset | Size | Field |
|---|---|---|
| 0 | 4 | magic `MCKD` |
| 4 | 1 | version `1` |
| 5 | 1 | codec id `1` = raw DEFLATE (`windowBits = -15`) |
| 6 | 1 | flags: `0` = legacy/test CRC present, `1` = no CRC; other values invalid |
| 7 | 1 | reserved, must be zero |
| 8 | 4 | logical length `N` |
| 12 | 4 | original-byte IEEE CRC32 if present, otherwise zero |
| 16 | 5 × ceil(N / 32 KiB) | chunk table: kind (`0` raw, `1` deflate) + stored length |
| … | … | chunk payloads in table order |

Each logical chunk is 32 KiB, shorter at the end, and is an independent stream.
A chunk is stored raw when DEFLATE does not shrink it. The kind byte, not the
length, decides how the reader handles it.

## Reader rules

1. Check magic, version, codec id, reserved bytes, and `N <= max_output`.
2. Parse the whole chunk table. Reject an unknown kind, a raw length that is not
   the logical chunk length, a deflate length that is zero or not smaller than
   the logical chunk length, and a payload sum that differs from the remaining
   bytes. Nothing is inflated before this step succeeds.
3. Inflate each deflate chunk with its output capped at the logical chunk length
   and require exactly that many bytes with the stream ended.
4. By default the writer emits no CRC and the reader does not verify a CRC,
   even for legacy records. Structural and inflation checks remain mandatory;
   they cannot detect every payload change. Older v1 readers reject the new
   no-CRC flag: upgrade all readers before deploying default-mode writers.

## Writer rules and scope

- `put_kv` / `put_kv_batch` call the insert-only `put` / `put_batch`. An existing
  key returns success without rewriting, so a later change in compression ratio
  never writes into old buffers. No `upsert_kv` is offered in v1.
- Inputs must be contiguous host buffers. Device pointers are rejected instead of
  being staged through D2H.
- One batch may mix raw and deflate chunks and objects. Each object is decoded
  independently.
- Out of scope for v1: range reads, zero-copy descriptors, `get_into` into caller
  buffers, device buffers and P/D transfer. `get_kv` reads the whole stored
  object through `get_buffer`, which also covers objects evicted to DISK,
  LOCAL_DISK or DFS. Do not use range or descriptor APIs on the physical key;
  they return stored bytes.

## Use

```python
payload = bytes(128 * 1024)
assert store.put_kv("block-42", payload, backend="qat") == 0
assert store.get_kv("block-42", max_output=len(payload), backend="cpu") == payload
assert store.put_kv_batch(["a", "b"], [payload, b"x"], backend="cpu") == 0
assert store.get_kv_batch(["a", "b"], max_output=len(payload)) == [payload, b"x"]
store.remove(store.kv_storage_key("a"))
```

`get_kv` returns `None` when no object is returned. Malformed records raise,
including inside a batch.

Both `put_kv` and `put_kv_batch` accept the optional `config` argument used
by `put`. For example, pass a `ReplicateConfig` with `replica_num = 2` to
request two replicas of the encoded record.

## Tests

Only for integrity tests, set `MC_KV_CODEC_TEST_CRC=1` before starting each
writer and reader process. The setting is cached on first use. Test writers
emit the original CRC-bearing v1 frame; test readers reject unchecked frames
and checksum mismatches. CPU readers check the decoded bytes. QAT readers
combine device-produced chunk CRCs with software CRCs for raw chunks; this
does not independently verify subsequent DMA or host copies. Leave the variable
unset for production and performance benchmarks. QAT compression's separate
`compressAndVerify` operation is unchanged.

`ctest -R store_kv_codec_test` runs one vector shared by zlib and QAT: mixed raw
and deflate chunks, a high-entropy object that must stay raw, an empty object,
every truncation length, trailing bytes, an inflate that exceeds the declared
logical length, corrupted payload, unknown codec id and unknown chunk kind. On a
QAT host, run the executable with `--qat` for QAT-to-zlib and zlib-to-QAT.
The test executable enables CRC itself; `--no-crc` tests production defaults
and can also be combined with `--qat`.
If the driver assigns DC instances under a different process section, set
`MC_QAT_PROCESS_SECTION` to its name before starting the process. The default
is `SHIM`; for example, the Intel UIO setup tested here uses `SSL`.

Set `MC_QAT_QUEUE_DEPTH` before starting the process to submit up to 1..16
chunks of the same object per batch (default: 1). Each slot reserves two
64 KiB DMA buffers plus driver metadata per initialized process. Depth changes
neither the stored frame nor the number of DC instances. A single-chunk
object cannot benefit from within-object concurrency.
