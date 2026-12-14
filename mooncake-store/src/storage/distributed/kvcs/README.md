# KVCacheStore Low Level backend

Select this backend with `MOONCAKE_DFS_FS_ADAPTER=kvcs-lowlevel`. The Master
retains normal replica and client-session state, and KVCS writes additionally
register a lightweight index with size, chunk size, backend identity, and an
epoch/sequence token. Registered prefixes compress repeated index strings.
Index-derived provider replicas have no Master data lease. Explicit physical
misses conditionally remove the observed registration; transport errors do not
establish absence.

The adapter supports multipart values, batched scatter I/O, configured EFC
routes, and request-local query contexts reused by subsequent reads. RealClient
provides isolated physical probes with a separate SDK context and concurrency
budget. Clients retain prefixes and re-register them after a new Master epoch;
this does not itself rebuild every object-index entry. EFC is independently
deployed; Mooncake does not start it.

## Scope and compatibility

The data adapter supports multiple configured routes and multipart objects.
`MOONCAKE_KVCS_MAX_VALUE_SIZE` is a per-shard ceiling for `BatchPutV`, not a
whole-object limit. The generic `Put`/`PutV`/`PutBatch` contract retains its
single-value ceiling and overwrite semantics. Inline and manifest keys encode
the resolved client tenant together with the logical key. Published multipart
manifests refer to private UUID-tagged write generations bound to a SHA256
of the encoded tenant/logical key, never shared staging parts. Multipart writes require an additional payload-copy batch before
publication; this cost is not presented as a performance improvement. Definite
failures clean only this call's inserted staging and private generation, while
uncertain outcomes retain the existing fail-closed quarantine.
Puts and deletes share an insert-only physical mutation record acquired before
layout lookup and held through cleanup. Only its acknowledged owner releases
it, at most once. Unknown outcomes or failed cleanup retain the record, so a
process restart does not restore mutation availability; there is no automatic
takeover or recovery. The record adds SDK calls and uses a fixed 65-byte internal
key without changing the user-key limit. Raw driver mutations reserve `!` and
`mc2:` prefixes and `.manifest` / `.part_<digits>` suffixes; public adapter keys
remain encoded. Generation-zero reads validate current shard counts and sizes
before copying, allowing stale indexed layouts to be revalidated safely.
The existing Master capacity provider still requires one mountpoint; data-path
routing does not imply multi-target capacity or index-only watermark eviction.

Put and Upsert retain the normal write state machine and also write KVCS.
Replacement is not atomic across provider delete and insert: an insert failure
after deletion does not restore the previous value. Remove and BatchRemove
reconcile both Master and provider state. Nonempty prefix/regex deletion and
RemoveAll remain unsupported because provider listing and atomic cross-system
deletion are not implemented.

This integration changes physical key encoding, RPC interfaces, and native
layouts. Do not mix old and new writers in one provider namespace. Existing
keys are not automatically migrated. Upgrade Master, RealClient, and native
bindings together from one full source SHA, rebuild C++ callers, and use a fresh
namespace or an explicitly reviewed migration. The wire/native change requires
the project's RFC and maintainer review before upstream acceptance; this
document does not assert that review is complete.

DummyClient exposes the readonly boolean `safe_close_supported` and
`register_key_prefixes`. Close drains admitted operations and returned buffer
leases before releasing shared memory. Uncertain remote transfers retain memory
instead of treating timeout as cancellation; keep the native store alive if
close fails. The external connector is maintained in the SDK integration
repository, not duplicated in Mooncake or presented as a vLLM upstream change.
Shared-store reset, sleep, and cache remapping are unsupported.

Unit tests and native compilation do not establish real KVCS/GPU inference,
community-engine startup, restart recovery, or manylinux compatibility. Those
checks require matching artifacts and an authorized isolated environment,
including physical GET and byte-counter increments.

The SDK is optional at build time. Without it, other storage backends still
build and explicit KVCS initialization returns `NOT_SUPPORTED`. KVCS-enabled
builds require SDK 0.6.0 or newer because capacity management uses the Low
Level `kvcs_ll_mp_stat` API introduced in 0.6.0. CMake enforces this minimum
through `pkg-config`.

## Configuration

`MOONCAKE_KVCS_EFC_CONFIG` must describe the actual EFC topology. A single
KVCacheStore route can use this YAML; IDs and indices must match EFC:

```yaml
backend: kvcachestore
mountpoints:
  - mountpoint_index: 1
    mountpoint_id: example-target
    default: true
```

Without a YAML path, the adapter reads `KVCS_BACKEND`, `KVCS_EXTRA_BACKENDS`,
and `KVCS_MOUNTPOINTS_JSON`. Absent deployment variables select the built-in
KVCacheStore mountpoint at index `1`. Mixed local and KVCacheStore data routes
are supported, but the Master capacity provider still requires one mountpoint.

| Setting | Default |
| --- | --- |
| `MOONCAKE_KVCS_EFC_CONFIG` | unset |
| `MOONCAKE_KVCS_EFC_SOCKET` | `/var/run/kvcs/efc-grpc.sock` |
| `MOONCAKE_KVCS_MAX_VALUE_SIZE` | 4 MiB |
| `MOONCAKE_KVCS_MAX_KEY_SIZE` | 1024 bytes including encoded tenant and layout suffixes |
| `MOONCAKE_KVCS_MAX_KEYS_PER_BATCH` | 8 |
| `MOONCAKE_KVCS_GET_WORKERS` | 32 |
| `MOONCAKE_KVCS_SET_WORKERS` | 4 |
| `MOONCAKE_KVCS_SIMPLE_WORKERS` | 8 |
| `MOONCAKE_KVCS_READ_WINDOW` | 8 |
| `MOONCAKE_KVCS_OPERATION_TIMEOUT_MS` | 30000 ms |
| `MOONCAKE_KVCS_ENABLE_PARALLEL_QUERY` | false |
| `MOONCAKE_KVCS_QUERY_TIMEOUT_MS` | 50 ms; positive uint32 milliseconds |
| `MOONCAKE_KVCS_IO_WORKERS` | Adapter I/O admission and worker limit |
| `MOONCAKE_KVCS_WRITE_WORKERS` | Adapter write admission; cannot exceed I/O workers |

The three worker settings size pools inside the KVCS low-level SDK client
(EFC), not DFS and not the Mooncake store server: GET dispatches read ring
I/O, SET dispatches write ring I/O, and SIMPLE runs existence and layout
queries. The SDK itself defaults to 4/4/2; Mooncake overrides them, because
the generated config always carries a value and leaving it at one serializes
a client the SDK expects to overlap four reads on.

The Mooncake adapter read window is separate from SDK ring workers. It bounds
in-flight sub-batches and reserves no SDK ring memory. Zero retains one
sub-batch; setting Get workers to zero retains the SDK's disabled Get behavior.
Explicit settings override route defaults. The Python binding releases the GIL
inside `batch_get_into`, allowing caller-owned concurrency. No throughput
improvement is claimed without a same-machine upstream comparison.

The defaults are sized for throughput, which costs IOV shm: every worker
reserves `MOONCAKE_KVCS_MAX_KEYS_PER_BATCH` times
`MOONCAKE_KVCS_MAX_VALUE_SIZE`, and the adapter logs the resulting total at
startup. With the defaults that is 1408 MiB across 44 workers. The adapter read
window reserves nothing here. Lower the worker counts, the batch depth, or the
value ceiling on deployments with a smaller shm budget.
`MOONCAKE_KVCS_MAX_VALUE_SIZE` is a split threshold as well as a shm input:
objects above it take the manifest path, so raising it trades shm for
fewer split writes rather than for read bandwidth.

Completed sub-batches release matching in-flight DFS readers without waiting
for unrelated sub-batches. Each consumer is validated and scatter destinations
are filled before completion is published. A request that needs a slow object
still waits for that object; this is not a completed-value cache. Overlapping
destination buffers retain request-order writes. A read batch captures one
absolute `MOONCAKE_KVCS_OPERATION_TIMEOUT_MS` deadline before dispatch; queueing
and subsequent SDK sub-batches consume the same budget. Reads that expire
before reaching the SDK return `RPC_TIMEOUT` without accessing their output
buffers. Already accepted SDK reads are drained before returning, including
when a completion callback throws, so the deadline does not bypass buffer
lifetime requirements.

## Capacity source

Master calls the KVCS SDK 0.6.0+ `kvcs_ll_mp_stat` API and selects the entry
whose `index` and `id` match the configured target. Its `used_bytes` and
`total_bytes` are published through the existing `DfsUsageSnapshot`. DFS
remains the single place for watermark configuration, metrics, scheduling, and
eviction decisions; KVCS does not introduce a second capacity model.

`kvcs_ll_mp_stat` is a synchronous, uncached EFC control-plane RPC. Mooncake
therefore calls it only from the existing periodic capacity refresh worker,
not from the read or write path. A missing or duplicate target, an SDK/RPC
error, `total_bytes == 0`, or `used_bytes > total_bytes` makes capacity unknown.
The last successful value is cleared so stale capacity cannot drive a later
decision. When usage exceeds `MOONCAKE_DFS_EVICTION_HIGH_WATERMARK`, Master
uses the existing eviction index and its lease, pin, and managed-weight checks
to remove eligible KVCS DFS metadata until the logical bytes selected cover
the distance to `MOONCAKE_DFS_EVICTION_LOW_WATERMARK`. It then deletes those
logical keys through the same KVCS Low Level driver and commits the metadata
change under the same key lock, so a concurrent Put/Upsert cannot publish a
replacement between them. A failed provider delete leaves metadata unchanged
for the next refresh to retry. A later capacity refresh confirms the physical
watermark; if provider accounting includes non-Mooncake data, or too little
Mooncake data is eligible, usage can remain above the low watermark.

This first stage reuses the existing memory eviction index. An automatic KVCS
watermark candidate must therefore have both a completed memory replica and a
completed KVCS DFS replica, which matches the HiCache configuration validated
for this change. DFS-only KVCS objects are not selected by automatic watermark
eviction yet.

Automatic KVCS watermark eviction is disabled when OpLog durability is enabled
because provider deletion is not yet tied to the durable metadata finalizer.

Deployments should configure the KVCS GC watermark to 100%. Current KVCS
cannot fully disable automatic GC, so this only makes provider-side deletion
very unlikely; it is not a correctness guarantee. If KVCS removes a value,
the explicit Get miss reconciliation above removes the stale Mooncake replica.
When KVCS provides a way to disable automatic GC, a full provider should fail
writes and Mooncake can drive deletion through its DFS watermark mechanism.
