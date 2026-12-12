# KVCacheStore backend

Mooncake Master is the authority for object existence, size, replica identity,
and commit state. Clients use the completed replica returned by Master to
access KVCS. Asynchronous offload publishes a `LOCAL_DISK` replica, and a
synchronous write publishes a `DFS` replica.

The data path reuses the existing DFS `BatchWrite` and `BatchRead` entry points
and the shared `ObjectStorageAdapter` contract. EFC is deployed independently;
Mooncake neither starts it nor infers enablement from the socket.

Both provider modes share the adapter and the Master state machine.

| `MOONCAKE_DFS_FS_ADAPTER` | Mode | Resolves | Use it when |
| --- | --- | --- | --- |
| `kvcs-lowlevel` | Low Level | this node's EFC mountpoint | every client mounts the pool it reads |
| `kvcs-standard` | Standard | the provider control plane | clients must read disk pools mounted on other nodes |

For KVCacheStore G3 V1 or later, we recommend the Low Level SDK
(`kvcs-lowlevel`).

`MOONCAKE_KVCS_MODE=standard` and `MOONCAKE_KVCS_MODE=low-level` are accepted
as aliases for the two adapter names and take precedence over
`MOONCAKE_DFS_FS_ADAPTER`; existing deployments that only set the mode keep
working.

## Standard mode

Standard mode exists because a disk pool is not mounted on every host that
wants to read it. The node-local path can only serve the mountpoint of the
machine it runs on, which covers one client topology; a shared pool needs the
provider control plane.

The driver creates one control-plane client from `kvcs_client_config_t`, so it
needs the Redis endpoints of the provider in addition to the EFC socket. It
never passes a replica location hint: every read, write, and delete is
unhinted, which lets the SDK resolve the replica, choose a healthy copy, and
fall back to a remote node. In provider terms this covers both placements, a
disk-pool replica addressed as `ip:port` and a kvcachestore replica addressed
as `kv://<mountpoint_id>`; Mooncake does not distinguish them because it never
sees the address.

The driver passes caller buffers directly to `kvcs_batch_get_into`. The SDK
resolves placement as part of the read.

## Object operations

Each Mooncake object maps to one unsharded KVCS value. Low Level binds to a
single mountpoint, and Standard addresses one provider namespace.

The value must be nonempty and no larger than `MOONCAKE_KVCS_MAX_VALUE_SIZE`
(4 MiB by default). The adapter returns `INVALID_PARAMS` for oversized values
before provider I/O. Mooncake requires single-tenant mode and encodes the
storage key as `mc1:` followed by hex. `MOONCAKE_KVCS_MAX_KEY_SIZE`
applies to the encoded key, including the prefix.

Put and Upsert share the KVCS write path. The adapter treats an existing
storage key as a successful write. With OpLog enabled, each new KVCS replica
uses a storage key derived from the cluster ID, Master view version, and DFS
replica ID. An Upsert writes a fresh version. With OpLog disabled, an Upsert
can leave the previous provider value in place.

Remove and BatchRemove first use the existing Master metadata removal, then
delete the legacy storage keys whose metadata removal succeeded. For versioned
replicas, Master deletes the value asynchronously from the durable OpLog
delete intent and retries provider failures. RemoveByRegex and RemoveAll
return `NOT_SUPPORTED`.

Reads use the object size stored in Master metadata and reject a shorter or
longer KVCS value. An explicit KVCS `OBJECT_NOT_FOUND` conditionally removes
only the observed DFS `ReplicaID`. A timeout or other provider failure leaves
metadata unchanged.

The SDK is optional at build time. Without it, other storage backends still
build and explicit KVCS initialization returns `NOT_SUPPORTED`. KVCS-enabled
builds require SDK 0.6.0 or newer: Low Level capacity management uses the
`kvcs_ll_mp_stat` API introduced in 0.6.0, and Standard uses the control-plane
client of the same release. CMake enforces this minimum through `pkg-config`.

## Configuration

Both modes share the same I/O defaults. Standard accepts `0` for worker counts
and batch size to use the SDK defaults. Low Level requires a positive batch size.

| Setting | Low Level default | Standard default |
| --- | --- | --- |
| `MOONCAKE_KVCS_EFC_CONFIG` | unset | ignored |
| `MOONCAKE_KVCS_EFC_SOCKET` | `/var/run/kvcs/efc-grpc.sock` | same |
| `MOONCAKE_KVCS_MOUNTPOINT_INDEX` | 0 | ignored |
| `MOONCAKE_KVCS_MAX_VALUE_SIZE` | 4 MiB | 4 MiB |
| `MOONCAKE_KVCS_MAX_KEY_SIZE` | 1024 bytes | 1024 bytes |
| `MOONCAKE_KVCS_MAX_KEYS_PER_BATCH` | 8 | 8 |
| `MOONCAKE_KVCS_GET_WORKERS` | 32 | 32 |
| `MOONCAKE_KVCS_SET_WORKERS` | 4 | 4 |
| `MOONCAKE_KVCS_SIMPLE_WORKERS` | 8 | 8 |
| `MOONCAKE_KVCS_OPERATION_TIMEOUT_MS` | 30000 ms | 30000 ms |
| `MOONCAKE_KVCS_SYNC_WRITE` | false | false |

Standard mode additionally requires the control plane. Without endpoints,
initialization fails with `INVALID_PARAMS` instead of silently falling back to
the node-local path, because the whole point of the mode is to read pools that
this node does not mount.

| Setting | Default | Required |
| --- | --- | --- |
| `MOONCAKE_KVCS_REDIS_ENDPOINTS` | unset | yes; comma-separated list |
| `MOONCAKE_KVCS_REDIS_PASSWORD` | unset | no |
| `MOONCAKE_KVCS_REDIS_POOL_SIZE` | 0 (SDK default 16) | no |
| `MOONCAKE_KVCS_NAMESPACE` | `mooncake` | no |

The namespace is created on first use if it does not exist, with no space
limit.

Low Level selects its target from `MOONCAKE_KVCS_EFC_CONFIG` when set. The YAML
file must contain exactly one entry:

```yaml
mountpoints:
  - mountpoint_index: 1
    mountpoint_id: example-target
```

Without a YAML file, set `MOONCAKE_KVCS_MOUNTPOINT_INDEX` to a single
nonnegative integer. The default `0` selects the EFC default filesystem. A
YAML entry with index `0` only needs `mountpoint_index`.

With the default `dfs_replica_num=0`, data reaches KVCS asynchronously when
offload is enabled. The client drains offload tasks through its heartbeat.

**Synchronous DFS writes are discouraged.** Setting
`MOONCAKE_KVCS_SYNC_WRITE=true` requests a synchronous DFS replica on every
Put. An explicit `dfs_replica_num` greater than zero also writes a DFS replica
synchronously.

For inference workloads, set `MOONCAKE_KVCS_MAX_VALUE_SIZE` in bytes to at
least the largest KV cache value the connector writes for the deployed model
and its configured block size. Raise the limit if that value exceeds 4 MiB.

The GET, SET, and SIMPLE worker settings size SDK pools for reads, writes, and
queries. Low Level logs its I/O shared memory estimate at initialization. It
scales with the total worker count × keys per batch × maximum value size
(1408 MiB per client with the defaults).

With a positive `MOONCAKE_KVCS_MAX_KEYS_PER_BATCH`, the driver issues SDK calls
sequentially in chunks of at most that size. Low Level reads share one
`MOONCAKE_KVCS_OPERATION_TIMEOUT_MS` deadline across the batch. Standard
starts a fresh deadline for each read chunk. Its write-time existence query
uses the SDK's query timeout behavior.

## Capacity source

In Low Level mode Master calls the KVCS SDK 0.6.0+ `kvcs_ll_mp_stat` API.
For index `0`, it looks for the pool summary (`index=0`, `id=total`). For a
positive index, it selects the matching entry by index and checks the
mountpoint ID when supplied by YAML.

Standard mode has no mountpoint to describe, so Master calls
`kvcs_get_namespace`. A namespace with a positive `space_limit` reports that
limit as capacity and `space_used` as usage, both logical bytes. A namespace
without a space limit only accounts physical bytes, so Mooncake falls back to
`kvcs_get_nodes` and sums the reported node capacity and usage; both numbers
then describe the same pool. Give the namespace a space limit when Mooncake
should evict against logical bytes: an unlimited namespace can report pool
usage that includes other tenants, and its usage can lag writes.

Either way the numbers are published through the existing `DfsUsageSnapshot`.
DFS remains the single place for watermark configuration, metrics, scheduling,
and eviction decisions; KVCS does not introduce a second capacity model.

Both capacity calls are synchronous, uncached control-plane RPCs. Mooncake
therefore calls them only from the existing periodic capacity refresh worker,
not from the read or write path. A missing or duplicate target, an SDK/RPC
error, a zero capacity, or usage above capacity makes capacity unknown. The
Standard node listing is capped at 1024 entries and logs a warning if it hits
that cap, since the provider truncates silently.
The last successful value is cleared so stale capacity cannot drive a later
decision. When usage exceeds `MOONCAKE_DFS_EVICTION_HIGH_WATERMARK`, Master
scans `DfsEvictionIndex` from the coldest entries and targets enough bytes to
reach `MOONCAKE_DFS_EVICTION_LOW_WATERMARK`. Completed `DFS` and `LOCAL_DISK`
replicas remain eligible after their memory replicas are evicted. Master skips
hard-pinned objects.
With OpLog disabled, Master deletes the provider value under the key lock
before removing the replica metadata. With OpLog enabled, Master evicts
versioned DFS replicas after their read leases expire. It records the metadata
change and the delete intent in the same durable transaction. The serving
Master retries outstanding intents after failover. Legacy replicas remain
readable and are excluded from OpLog watermark eviction. Existing
UUID-based versioned replicas and their pending deletes are still supported.

With OpLog enabled, eager offload publishes a shared DFS replica. Upgrade all
masters and clients together before resuming writes on an OpLog-enabled KVCS
deployment.
