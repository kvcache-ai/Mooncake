# Lossless host object compression

A client-side, lossless codec for complete host byte buffers. It follows the
boundary of the FP8 codec proposal (#4346 / #4347): the record is
self-describing, sits above the Store `put` / `get` bytes API, and the master,
Transfer Engine, `ObjectMetadata` and `GetReplicaListResponse` are unchanged.
`ObjectMetadata.size`, replica `object_size`, quota and the object checksum all
describe the stored (encoded) bytes. The logical length lives only in the
record.

Build with `-DWITH_STORE=ON` and `-DSTORE_USE_COMPRESSION=ON` (zlib only) or
`-DSTORE_USE_QAT=ON` (zlib plus qatlib). Both are off by default. QAT needs a
provisioned DC-capable VF, qatlib headers, `libqat` and `libusdm`. A failed QAT
operation reports an error; there is no silent software retry.

The C++ API in `compression/block_codec.h` accepts arbitrary byte strings.
`mooncake::compression::Encode` and `Decode` return
`tl::expected<std::string, ErrorCode>`. Check the result before accessing it.
In particular, an oversized output returns `BUFFER_OVERFLOW` and a CRC mismatch
returns `CHECKSUM_MISMATCH`. `DecodeInto` uses a caller-owned host destination
and returns `tl::expected<size_t, ErrorCode>`. Python reads returning bytes
translate codec errors to exceptions; direct reads return per-object codes.
The codec does not infer tensor layout, dtype, or quantization parameters.

## Namespace

Encoded objects use `__mc_codec__/deflate-raw-v1/<key>`, the same reserved
prefix as #4347. An uninstrumented `get` / `batch_get` of `<key>` therefore
never resolves an encoded object. `MooncakeDistributedStore.compressed_storage_key(key)`
returns the physical key for `remove` / `is_exist`. Empty keys are rejected.

## Record (`MCKD`, version 1)

All integers are little-endian.

| Offset | Size | Field |
|---|---|---|
| 0 | 4 | magic `MCKD` |
| 4 | 1 | version `1` |
| 5 | 1 | codec id `1` = raw DEFLATE (`windowBits = -15`) |
| 6 | 2 | reserved, must be zero |
| 8 | 4 | logical length `N` |
| 12 | 4 | IEEE CRC32 of the original bytes |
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
4. Verify the original-byte CRC32 after inflation. CPU readers check the decoded
  bytes. QAT readers combine device-produced CRCs with software CRCs for raw
  chunks; this does not independently verify subsequent DMA or host copies.
  Unchecked records from experimental writers are rejected and must be rebuilt.

## Writer rules and scope

- `put_compressed` / `put_compressed_batch` call the insert-only `put` / `put_batch`. An existing
  key returns success without rewriting, so a later change in compression ratio
  never writes into old buffers. No `upsert_kv` is offered in v1.
- Inputs must be contiguous host buffers. Device pointers are rejected instead of
  being staged through D2H. The Python bindings read immutable `bytes` directly
  and snapshot other buffers per object before releasing the GIL for encoding.
  Synchronize native writers that can modify the buffer without the GIL.
- One batch may mix raw and deflate chunks and objects. Each object is decoded
  independently.
- Out of scope for v1: range reads, zero-copy descriptors, transparent decoding
  by raw `get_into`, device buffers and P/D transfer. `get_compressed` reads the whole stored
  object through `get_buffer`, which also covers objects evicted to DISK,
  LOCAL_DISK or DFS. Do not use range or descriptor APIs on the physical key;
  they return stored bytes.

## Use

```python
payload = bytes(128 * 1024)
assert store.put_compressed("block-42", payload, backend="qat") == 0
assert store.get_compressed("block-42", max_output=len(payload), backend="cpu") == payload
assert store.put_compressed_batch(["a", "b"], [payload, b"x"], backend="cpu") == 0
assert store.get_compressed_batch(["a", "b"], max_output=len(payload)) == [payload, b"x"]
store.remove(store.compressed_storage_key("a"))
```

`get_compressed` returns `None` when no object is returned. `get_compressed_batch`
keeps those `None` entries in input order. On a malformed record, checksum
mismatch or output limit violation, the batch raises instead of returning a
partial list. The exception identifies the zero-based position in `keys`, e.g.
`get_compressed_batch: item[2]: compressed object checksum mismatch`.

For preallocated host memory, the Python bindings also expose:

```python
import ctypes

target = ctypes.create_string_buffer(len(payload))
address = ctypes.addressof(target)
assert store.get_compressed_into("block-42", address, len(target)) == len(payload)
assert store.batch_get_compressed_into(
  ["block-42"], [address], [len(target)], backend="qat"
) == [len(payload)]
```

Pass writable, non-overlapping contiguous host addresses and byte capacities.
Keep them valid and exclusively owned until return. Both methods default to
`cpu`. Each result is the logical byte count (including zero for an empty
object) or a negative Store error. A null address with nonzero capacity or a
detected device address returns `INVALID_PARAMS` without fetching that item.
A missing handle for a valid destination maps to `OBJECT_NOT_FOUND`.
Batch results follow input order; one failed decode does not stop later items.
Invalid backend names, empty keys and unequal array lengths raise `ValueError`
in Python. Insufficient capacity fails before writing. A later failure such as
a CRC mismatch may leave modified bytes: publish only successful results.
The encoded record still uses a Store buffer and QAT uses DMA staging, but no
full decoded string or Python `bytes` is constructed by these reads.

While any compressed read/write call is active, `close()` raises
`RuntimeError` without tearing down the client. Retry after all calls return.
New compressed calls raise `RuntimeError` while `close()` is running, including
its grace period.
This guard does not cover ordinary `put`/`get` or other Store methods. Callers
must coordinate those operations with shutdown and initialization themselves.

Both `put_compressed` and `put_compressed_batch` accept the optional `config` argument used
by `put`. For example, pass a `ReplicateConfig` with `replica_num = 2` to
request two replicas of the encoded record.

## Tests

`ctest -R store_kv_codec_test` runs one vector shared by zlib and QAT: mixed raw
and deflate chunks, a high-entropy object that must stay raw, an empty object,
every truncation length, trailing bytes, an inflate that exceeds the declared
logical length, corrupted payload, unknown codec id and unknown chunk kind. On a
QAT host, run the executable with `--qat` for QAT-to-zlib and zlib-to-QAT.
If the driver assigns DC instances under a different process section, set
`MC_QAT_PROCESS_SECTION` to its name before starting the process. The default
is `SHIM`; for example, the Intel UIO setup tested here uses `SSL`.

## QAT concurrency

Set these before starting each process. Neither setting affects the wire format.

- `MC_QAT_NUM_INSTANCES` (default 1): number of DC instances to initialize,
  no more than `cpaDcGetNumInstances()` reports for this process. Each has a
  separate session and DMA slots. The pool lock protects checkout and return,
  not copies, submission or polling. Other callers wait if all sessions are busy.
- `MC_QAT_QUEUE_DEPTH` (1 to 16, default 1): chunks of one object submitted
  together on a single instance. This does not parallelize independent calls.
  Each slot reserves two 64 KiB DMA buffers plus driver metadata. Four instances
  at depth eight reserve 4 MiB of payload buffers per process.

A terminal poll error or a five-second batch completion timeout fails that
call and quarantines its session. A timeout does **not** prove DMA has stopped.
The session, callback tags and DMA buffers are never freed or reused in this
process, and global service shutdown is skipped. Other healthy sessions remain
available. If none remain, callers fail instead of waiting. Restart the process
after device recovery to rebuild the pool. The CPU backend is independent.

## Concurrent Store benchmark

With a dedicated TCP loopback master running, put the build's `_store` on
`PYTHONPATH`. From the repository root, run each pool size in a fresh process:

```bash
export MC_QAT_QUEUE_DEPTH=8
for instances in 1 4; do
  MC_QAT_NUM_INSTANCES=$instances python3 mooncake-store/benchmarks/kv_store_bench.py \
    --master 127.0.0.1:49620 --master-pid "$MASTER_PID" \
    --threads 1 2 4 8 16 --samples 100 --rounds 3 \
    --backends raw cpu qat --shapes bf16 entropy --sizes 32768 262144 1048576 \
    > "store-${instances}.csv"
done
```

Use `--backends raw cpu` without QAT. Set `MC_BENCH_QAT_LIBRARY` if the linked
library is not `libqat.so`. Without `--threads` the original cross-process,
two-replica benchmark runs instead. The threaded mode shares one client and
uses single-replica writes to unique keys. `--samples` is the total number of
operations per case, not per thread. Reads are prefilled; mixed cases are
half reads and half writes. Validation and cleanup are outside the timer.
CSV reports aggregate logical MiB/s, separate Put/Get latency percentiles in
microseconds, process CPU seconds (client plus master), and hardware completion
deltas summed across configured instances.

### Codec-only scaling check

On a host exposing 32 DC instances (process section `SSL`, depth 8), a native
microbenchmark measured the following median logical MiB/s over three runs
per configuration. These are **not Store Put/Get or model serving results**.

| Worker threads | 1 instance | 4 instances |
| ---: | ---: | ---: |
| 1 | 1,223 | 1,222 |
| 4 | 1,620 | 4,047 |

The Release build used one 256 KiB input (`std::mt19937` seed 6022, each
byte modulo 32), one warm-up encode, then 128 encode/decode pairs divided
evenly among workers. Each worker verified every decoded object. Throughput
counts both directions (64 MiB per timed run) with mandatory CRC enabled.
The timing starts at the worker barrier and ends after joining all workers.
Instance counts ran in order 1, 4, 4, 1, 1, 4. No RPC or replication was timed.
