# Store-P2P HTTP API

Use the **Master** to look up routes and inspect its status and metrics.
Use a **Real Client** to read and write objects, inspect local replicas, join
or leave the cluster, and adjust the node's read and write policies. A Dummy
Client shares a Real Client on the same host and has no HTTP server of its own.

## 1. Accessing the API

### Service addresses

| Service | HTTP listener | Availability |
| --- | --- | --- |
| Master | `metrics_host` and `metrics_port`, default `0.0.0.0:9003` | Starts with the Master. `enable_metric_reporting` controls only periodic metrics reporting. |
| Real Client | `http_port`, default `9003` | Enabled by default. Set `enable_http_server` to `false` to disable the HTTP server. |

Assign different HTTP ports when the Master and a Real Client run on the same
host. If the Real Client cannot bind its HTTP port, it can continue running
without HTTP endpoints.

Replace these example addresses with the HTTP addresses of your services.
The RPC ports are separate. Response values in the examples are illustrative.

```bash
MASTER_HTTP=http://192.0.2.10:9003
CLIENT_HTTP=http://192.0.2.20:9003
```

### Paths shared by both services

| Path | Master | Real Client |
| --- | --- | --- |
| `/health` | The literal text `OK` | The node's current service state |
| `/metrics`, `/metrics/summary` | Metrics for the Master process | Metrics for this node |
| `/get_key_count`, `/get_all_keys` | Keys in the global routing table | Local replica entries. The same key can appear on multiple tiers. |

### Requests and responses

- All successful requests return HTTP `200`. The response body can contain
  text, JSON, or raw object bytes. Error formats vary by endpoint.
- Both services limit request bodies to **64 MiB**. If `Content-Length`
  exceeds 67,108,864 bytes, the server returns `400` with the text
  `invalid http content length` before routing the request. A write within
  this limit still requires enough buffer space and storage capacity.
- The Master uses `application/json; charset=utf-8` for JSON responses.
  Real Client configuration endpoints return `application/json` on success
  and text on failure. When reading an object, check the HTTP status before
  treating the response body as binary data.
- On both services, successful responses to `GET /health`,
  `GET /get_all_keys`, and `GET /get_key_count` use
  `Content-Type: text/plain; version=0.0.4`. The Master also uses this
  content type for `GET /server_info`.

## 2. Master Status and Metrics

These six read-only endpoints take no parameters. With high availability
(HA) enabled, both the primary and standby Masters serve them.

### `GET /health` Check HTTP availability

Returns the text `OK`. This confirms only that the Master's HTTP server can
respond. Check `/ha/status` for the current role and state.

### `GET /server_info` Identify the version and architecture

Returns two lines of text. The first line is `store_version=<version>` and
the second is `architecture=p2p`. Use the second line to identify Store-P2P
when several Store services run in the same environment.

### `GET /metrics` Get Master metrics

Returns Master and HA metrics for this process in Prometheus text format
with `Content-Type: text/plain; version=0.0.4`.

### `GET /metrics/summary` Get a Master metrics summary

Returns a human-readable `text/plain` summary. A vertical bar separates the
Master summary from the HA summary that follows it.

(store-p2p-ha-status)=
### `GET /ha/status` Get an HA status snapshot

Returns the Master's local status as a JSON object. All fields listed below
are at the top level. Timestamps are in milliseconds since the Unix epoch.
Duration fields include the unit in their names. Values that the Master has
yet to collect may appear as an empty string, `0`, or `false`.

| Identity and role | Meaning |
| --- | --- |
| `ha_enabled`, `cluster_id` | Whether HA is enabled (boolean) and the cluster ID (string). A standalone Master reports `ha_enabled=false`. |
| `role`, `state` | The role and state of this process, for example `primary` and `RUNNING`, or `standby` and `WATCHING`. |
| `local_endpoint`, `instance_id` | The local Master's RPC address and instance ID. Either can be empty until recorded. |
| `leader_endpoint`, `epoch` | The primary's RPC address and election epoch as observed by this Master. |
| `snapshot_ready` | Whether this Master can serve a metadata snapshot (boolean). |

| Leader view | Meaning |
| --- | --- |
| `master_view_address`, `master_view_endpoint` | Two names for the primary's address in the local view. |
| `master_view_instance_id`, `master_view_epoch` | The primary's instance ID and election epoch in that view. |
| `master_view_timestamp_ms`, `master_view_updated_at_ms` | The same view timestamp. It can remain unchanged across lease renewals. |
| `master_view_ttl_sec`, `master_view_age_ms` | Lease duration in seconds and time since the view timestamp in milliseconds. |
| `master_view_expires_in_ms` | Estimated remaining lease time, based on the last local refresh and bounded below by `0`. A standby may miss subsequent renewals, so `0` alone does not establish that the primary lost its lease. |

| Operation log (OpLog) | Meaning |
| --- | --- |
| `applied_sequence_id`, `oplog_applied_sequence_id` | Local progress. A standby reports the last sequence ID it applied. The primary reports the last ID it assigned locally, which may still be awaiting persistence. |
| `latest_sequence_id`, `oplog_latest_sequence_id` | The latest log sequence ID known to this Master. |
| `oplog_latest_read_ok` | Whether the most recent sample obtained the latest sequence ID. When `false`, the reported ID may come from an earlier sample. |
| `trimmed_sequence_id`, `oplog_trimmed_sequence_id` | The sequence ID up to which the log has been trimmed. |
| `gc_cursor_sequence_id`, `oplog_gc_cursor_sequence_id` | The log garbage collection cursor. |
| `oplog_lag`, `oplog_apply_lag` | The latest known sequence ID minus local progress, with a minimum of `0`. |
| `oplog_pending_writes`, `oplog_writer_pending_writes` | Number of entries the writer reports as pending commit. |
| `oplog_writer_running`, `oplog_writer_queue_capacity` | Whether the writer is running and how many entries its queue can hold. |
| `oplog_writer_last_committed_sequence_id` | The last sequence ID the writer committed. |
| `oplog_last_successful_poll_timestamp_ms`, `oplog_poll_success_age_ms` | Timestamp of the last successful poll and time elapsed since that poll. |

| Registry heartbeats and errors | Meaning |
| --- | --- |
| `registry_heartbeat_ok`, `registry_heartbeat_last_error` | Result and error text for the Master's heartbeat to the registry. The Master tracks incoming heartbeats from Real Clients separately. |
| `registry_heartbeat_last_success_ms`, `registry_heartbeat_last_success_timestamp_ms` | Timestamp of the last successful registry heartbeat. |
| `registry_heartbeat_last_failure_ms`, `registry_heartbeat_last_failure_timestamp_ms` | Timestamp of the last failed registry heartbeat. |
| `last_error` | Last recorded error message. It can refer to a previous state. |
| `updated_at_ms`, `status_updated_at_ms` | Timestamp of the last local status update. |

(store-p2p-ha-doctor)=
### `GET /ha/doctor` Get an HA diagnostic report

**HTTP `200` means the Master returned a report.** Read the top-level
`health` field for the diagnostic result, `status` for this Master's role and
progress, and `issues` for individual problems. Doctor uses local observations
and does not probe every node when you request a report.

```bash
curl -sS "$MASTER_HTTP/ha/doctor"
```

In this example, the primary is still running and the OpLog write queue is
80% full. A single `warning` is enough to make the report `degraded`.

```json
{
  "health": "degraded",
  "status": {
    "role": "primary",
    "state": "RUNNING",
    "local_endpoint": "192.0.2.10:50051",
    "leader_endpoint": "192.0.2.10:50051",
    "epoch": 7,
    "instance_id": "1234567890abcdef1234567890abcdef",
    "applied_sequence_id": 1080,
    "latest_sequence_id": 1000,
    "trimmed_sequence_id": 500,
    "gc_cursor_sequence_id": 500,
    "oplog_lag": 0,
    "snapshot_ready": false,
    "heartbeat_age_ms": 240
  },
  "issues": [
    {
      "code": "OPLOG_QUEUE_PRESSURE",
      "message": "pending=80, capacity=100, usage_percent=80, threshold_percent=80",
      "category": "oplog",
      "component": "oplog_writer",
      "severity": "warning"
    }
  ]
}
```

#### How Doctor determines `health`

| Value | Condition |
| --- | --- |
| `degraded` | HA is enabled and `issues` is nonempty. The `FAILED` state produces an `HA_FAILED` issue. |
| `ok` | HA is enabled, `issues` is empty, and the role and state are `primary/RUNNING` or `standby/WATCHING`. |
| `unknown` | HA is disabled, or HA is enabled and the Master is in another state with no reported issues. |

A standby can report `ok`. A sequence gap, a nonzero `oplog_lag`, or a
historical `last_error` alone does not make the report `degraded`.

#### Reading `status` and `issues[]`

The `status` object contains the 13 fields shown in the example. All except
`heartbeat_age_ms` have the same meaning as their counterparts in
`/ha/status`. The `heartbeat_age_ms` field measures the time in milliseconds
since the most recent registry heartbeat, whether it succeeded or failed.
It is `0` if no result has been recorded. To check whether the latest sample
obtained the current log sequence ID, read `oplog_latest_read_ok` from
`/ha/status`.

The `issues` array contains current problems and is `[]` when there are none.
Each issue has five string fields.

| Field | Meaning |
| --- | --- |
| `code` | Identifier for programmatic matching. For example, `OPLOG_QUEUE_PRESSURE` indicates pressure on the log writer's queue, and `REGISTRY_HEARTBEAT_FAILED` indicates a failed registry heartbeat. |
| `message` | Human-readable cause or sampled values. |
| `category` | Category such as `oplog`, `election`, or `registry`. |
| `component` | Affected component, such as `oplog_writer` or `registry_heartbeat`. |
| `severity` | Severity of this issue, either `warning` or `error`. |

With etcd leader election, the Master's local view of the primary is
incomplete. Doctor can report a view mismatch even while the primary is running.
Avoid triggering a failover on this warning alone.

## 3. Master Keys and Read Routes

The key list and count reflect entries in the global routing table. To find
nodes that can serve a read, use `/batch_query_routes`.

### `GET /get_all_keys` List keys in the routing table

In HA mode, standby Masters do not serve this endpoint.

Takes no parameters. Returns each key once, followed by a newline, even if
the key has multiple replica locations. The body is empty when there are no
keys. The Master does not support a `limit` parameter. If the lookup fails,
the endpoint returns `500` with `Failed to get all keys`.

### `GET /get_key_count` Count keys in the routing table

In HA mode, standby Masters do not serve this endpoint.

Takes no parameters. Returns the number of keys in the routing table as
decimal text. Routes can change between requests, so the count can differ
from the length of a separately retrieved list.

### `GET /batch_query_routes` Look up read routes for multiple keys

In HA mode, standby Masters do not serve this endpoint.

The required `keys` query parameter takes a comma-separated list. Duplicate
keys retain their positions. A missing or empty `keys` parameter returns
`400` with a JSON object containing `success=false` and an `error` message.
The endpoint splits the list on commas and provides no escape syntax for
commas within a key.

```bash
curl -sS "$MASTER_HTTP/batch_query_routes?keys=block-a,block-b,block-c"
```

In this example, `block-a` has one eligible candidate. The Master has no
route for `block-b`. It has a route for `block-c`, but no candidate currently
qualifies for a read.

```json
{
  "responses": [
    [
      {
        "client_id": [101, 102],
        "segment_id": [201, 202],
        "ip_address": "192.0.2.20",
        "rpc_port": 12345,
        "object_size": 4096
      }
    ],
    [],
    []
  ],
  "error_codes": [0, -704, -703]
}
```

The request can return `200` even if every key lookup fails. Both `responses`
and `error_codes` have one entry per input key. For each index `i`, check the
result code in `error_codes[i]` and the candidate list in `responses[i]` for
`keys[i]`.

| `error_codes[i]` | `responses[i]` | Meaning |
| --- | --- | --- |
| `0` (`OK`) | Array of candidates | At least one candidate qualifies for a read. |
| `-704` (`OBJECT_NOT_FOUND`) | `[]` | The Master has no route for the key. |
| `-703` (`REPLICA_IS_NOT_READY`) | `[]` | A route exists, but no candidate passed the filters. |

The Master applies the default read policy to select eligible segments on
healthy nodes that are ready to serve requests. It returns at most one
segment per node, choosing the eligible segment with the highest priority.
This endpoint returns route information only. Use a Real Client to read the
object.

- `client_id` and `segment_id` together identify the replica location. Each
  is an array of two unsigned 64-bit integers. Preserve integer precision
  when parsing the JSON.
- `ip_address` and `rpc_port` identify the candidate's peer RPC endpoint.
- `object_size` is the size of the object in bytes, expressed as an unsigned
  64-bit integer.

## 4. Master Stepdown

### `POST /ha/stepdown`

Only an HA-enabled Master in `primary/RUNNING` can accept a stepdown
request. Standby Masters do not serve this endpoint.

**On acceptance, the primary stops taking new requests on its main RPC
port.** The request takes no body. You cannot choose the next primary.

```text
POST /ha/stepdown?cooldown_sec=30&drain_timeout_ms=3000
```

| Query parameter | Default | Range | Effect |
| --- | --- | --- | --- |
| `cooldown_sec` | `30` | `0` to `3600` seconds | How long this Master must wait before it can run for election again, starting at acceptance. Set to `0` for no additional delay. |
| `drain_timeout_ms` | `3000` | `0` to `30000` milliseconds | How long to wait for outstanding OpLog writes to finish. Set to `0` to check progress without waiting. |

Both parameters are optional. Omitted or empty values use the defaults.
Supply decimal integers within the ranges shown. The drain timeout applies
only to pending log writes. The full leadership transition can take longer.

**Example response**

```json
{
  "success": true,
  "message": "stepdown accepted",
  "cooldown_sec": 30,
  "drain_timeout_ms": 3000,
  "election_paused_until_ms": 1800000030000,
  "already_requested": false
}
```

A `200` response confirms acceptance. Log writes may still be draining, and
the cluster may still be waiting to elect a new primary. The field
`election_paused_until_ms` gives the end of this Master's cooldown in
milliseconds since the Unix epoch. If the same primary still meets the
acceptance conditions when another valid request arrives, it returns
`already_requested=true` with the original parameters and deadline.

Invalid parameters return `400`. If the request reaches the handler, it
returns `503` when the stepdown callback is missing, HA is disabled, or
the role and state do not permit stepdown. Both errors return a JSON object
with `success=false` and an `error` message.

## 5. Real Client Status and Metrics

These three read-only endpoints take no parameters and report on the Real
Client that receives the request.

### `GET /health` Check the local service state

Returns `200` with a state string. Read the response body to determine
whether the node is online.

| State | Meaning |
| --- | --- |
| `INITIALIZING` | The node is starting up. |
| `ONLINE` | The node has registered and can participate in cluster reads and writes. It may still be recovering routes for existing replicas. |
| `LOCAL_ONLY` | The node serves only local reads and writes until explicitly registered. |
| `DEGRADED` | The node serves only local reads and writes while it tries to reconnect in the background. |
| `STOPPING`, `STOPPED` | The node is shutting down or has stopped. Its HTTP server also shuts down, so the caller may receive no response. |

### `GET /metrics` Get local metrics

Returns Prometheus metrics for this node with
`Content-Type: text/plain; version=0.0.4`. If metrics are unavailable, the
endpoint returns `503` with `Metrics not available`.

### `GET /metrics/summary` Get a local metrics summary

Returns a `text/plain` summary for this node. If metrics are unavailable,
the endpoint returns `503` with `Metrics not available`. When starting a
Real Client from the command line, `--enable_client_metric_collection=false`
makes both metrics endpoints return `503`. Setting
`--metric_report_interval_seconds=0` disables only periodic log reports.

## 6. Real Client Data Operations

`/get` and `/put` use the node's current default read and write policies.
An `ONLINE` node can access other nodes. In `LOCAL_ONLY` or `DEGRADED`,
reads and writes use only local storage. Listing, counting, and deleting
replicas always operate on the Real Client that receives the request.

### Errors for data and membership operations

The endpoints in this section and Section 7 use the following mapping for
service errors. The response body contains the error name as text. Request
validation failures can also return a descriptive text message.

| HTTP status | Service error | Example |
| --- | --- | --- |
| `400` | `INVALID_PARAMS` | The client could not allocate a local buffer for a write. |
| `404` | `OBJECT_NOT_FOUND` | A read or local deletion could not find the object. |
| `503` | `SHUTTING_DOWN` | The node is shutting down. |
| `500` | Other service errors | Examples include `NO_AVAILABLE_CANDIDATE`, `REPLICA_IS_NOT_READY`, and `RPC_FAIL`. |

`/put`, `/get`, and `/remove_local` require a nonempty `key` query parameter.
If it is missing or empty, the endpoint returns `400` with
`Missing key parameter`.

### `POST /put` Write an object

Send the raw object bytes in the request body. An empty body returns `400`
with `Missing body`. The Real Client stages the data in its local buffer
pool. If the pool lacks space, a request within the 64 MiB limit can still
return `400` with `INVALID_PARAMS`.

The endpoint returns the text `OK` on success. **When you write the same key
again, `OK` does not guarantee that the new value replaced the old one.**
The endpoint also treats `OBJECT_ALREADY_EXISTS`, `REPLICA_ALREADY_EXISTS`,
and `REPLICA_NUM_EXCEEDED` as success. Replica locations are published
asynchronously by default, so other nodes may still be unable to find a
route when the write returns.

### `GET /get` Read an object

On success, the response contains the raw object bytes with
`Content-Type: application/octet-stream`. The node checks local storage
first. On a local miss, an online node can use a read route to fetch the
object from a peer. If the lookup reports a miss and KVCS is enabled,
the online node can also read from the cold tier. In `LOCAL_ONLY` or
`DEGRADED`, a `404` indicates only that the object is absent locally.

This example writes the contents of a nonempty file, `block.bin`, to a new
key and saves the read result to `block-read.bin`. If the write goes to a
remote node, you may need to wait for route publication before reading.

```bash
curl -fsS -H 'Content-Type: application/octet-stream' \
  --data-binary @block.bin "$CLIENT_HTTP/put?key=http-demo-01"
curl -fsS "$CLIENT_HTTP/get?key=http-demo-01" -o block-read.bin
```

### `GET /get_key_count` Count local replicas

Takes no parameters. Returns the number of local replica entries across all
tiers as decimal text. If the only key has one replica in DRAM and another
on SSD, the count is `2`.

### `GET /get_all_keys` List keys for local replicas

Returns newline-terminated keys in local index traversal order, one line
per replica. A key stored on multiple tiers appears once per tier. The body
is empty when the node has no replicas.

The optional `limit` query parameter caps the number of entries. Omit it or
leave it empty for no limit. A nonempty value must be a positive integer.
Otherwise, the endpoint returns `400` with `limit must be a positive integer`.
For example, `GET /get_all_keys?limit=100` returns at most 100 entries.

### `POST /remove_local` Delete a key locally

For example, `POST /remove_local?key=http-demo-01` deletes replicas of
`http-demo-01` from all tiers on this node. The request takes no body.
It returns the text `OK` on success or `404` with `OBJECT_NOT_FOUND` if
the key is absent locally.

### `POST /remove_all_local` Delete all local replicas

**Deletes replicas from every storage tier on the target Real Client.**
The request takes no parameters or body. The response is the number of
distinct keys removed, expressed as decimal text. A key with replicas on two
tiers contributes `1` to the deletion count.

Both deletion endpoints leave replicas on other nodes intact. An online
node attempts to withdraw the deleted locations from the Master. The global
routing table may still show those locations when the deletion succeeds.
Neither endpoint deletes objects from KVCS. A later `GET /get` can still
succeed if another node or the optional cold tier holds a copy.

(store-p2p-real-client-membership)=
## 7. Real Client Membership

Send these requests to the Real Client that should join or leave the
cluster. Neither request needs a body or query parameters. The node's
startup configuration determines which Master it contacts. Both endpoints
return the text `OK` on success and use the error mapping in Section 6.

### `POST /register` Join the cluster

A node in `LOCAL_ONLY` or `DEGRADED` connects to the Master and registers
itself and its segments. It enters `ONLINE` on success. Calling this endpoint
on an `ONLINE` node returns `OK` without registering again.

**Registration can succeed while some existing replicas still lack global
routes.** With `redis://` discovery, a rejoining node registers without
republishing individual replica locations. Keys written while the node
served only local requests may still have no global route. With other
discovery methods, a background worker scans the local index and republishes
replica locations.

### `POST /unregister` Leave the cluster

The node enters `LOCAL_ONLY`, keeps its local data and HTTP server, and
pauses cluster heartbeats and automatic reconnection. If the node was
online, it asks the Master to deregister it. The Master removes the node's
segments and replica locations. If the node held the only replica of a key,
other nodes lose access to that key through cluster routing.

**The node changes its local state before it asks the Master to deregister
it.** If the deregistration RPC fails, the HTTP request can return an error
even though the node is already in `LOCAL_ONLY`. Retrying at this point
returns `OK` without resending the RPC. A node leaving from `DEGRADED` also
skips the deregistration RPC.

### State transitions and repeated requests

| Current state | `POST /register` | `POST /unregister` |
| --- | --- | --- |
| `ONLINE` | Returns success immediately | Enters `LOCAL_ONLY` and asks the Master to deregister it |
| `LOCAL_ONLY` | Attempts to join | Returns success immediately |
| `DEGRADED` | Attempts to join | Enters `LOCAL_ONLY` and stops automatic reconnection |
| `INITIALIZING` | `500 UNAVAILABLE_IN_CURRENT_STATUS` | `500 UNAVAILABLE_IN_CURRENT_STATUS` |
| `STOPPING`, `STOPPED` | `503 SHUTTING_DOWN` | `503 SHUTTING_DOWN` |

The table uses the state at the time the node handles the request. After a
failed registration, check the local state with `GET /health`.

## 8. Real Client Runtime Configuration

These endpoints read and update the default read and write policies held
in memory by the target Real Client. Changes apply to subsequent requests
that use those defaults. They leave the startup configuration file and other
nodes unchanged. If route caching is enabled, updating the read policy
preserves existing cache entries.

### `GET /kvcs/config` Check the KVCS cold tier

Takes no parameters. Returns `{"enabled":true}` or `{"enabled":false}`
for this Real Client. The response reports the effective state. To change
it, set `kvcs_enabled` in the
[startup configuration](../../deployment/store-p2p/configuration.md)
and restart the Real Client.

### `GET /config` Get both policies

Takes no parameters. Returns a JSON object with `write` and `read` sections.
The response omits the startup-only `kvcs_enabled` setting. This example
shows all runtime fields.

```json
{
  "write": {
    "max_candidates": 2,
    "strategy": 1,
    "remote_weight": 0.5,
    "local_write_waterline": 0.5,
    "top_tier_only": true,
    "early_return": true,
    "tag_filters": [],
    "priority_limit": 0
  },
  "read": {
    "max_candidates": 0,
    "p2p_config": {
      "tag_filters": [],
      "priority_limit": 0
    }
  }
}
```

| Field | JSON type and meaning |
| --- | --- |
| `write.max_candidates`, `read.max_candidates` | Nonnegative integer. Maximum number of candidate nodes. Use `0` for no limit. |
| `write.strategy` | Integer. `0` selects `ORDERED`, `1` selects `RANDOM`, and `2` selects `CAPACITY_PRIORITY`. The API accepts other integer values, but subsequent write route lookups may fail. |
| `write.remote_weight` | Number. For an online node, `0` forces local writes and `1` restricts placement to remote nodes. |
| `write.local_write_waterline` | Number. Local utilization threshold for writing directly to this node. Set to `0` to disable this threshold check. |
| `write.top_tier_only` | Boolean. Whether to calculate capacity using only the highest-priority eligible tier. |
| `write.early_return` | Boolean. Whether to stop searching once the number of candidates reaches the configured nonzero limit. |
| `write.tag_filters`, `read.p2p_config.tag_filters` | Array of strings. Exclude segments with any of these tags. |
| `write.priority_limit`, `read.p2p_config.priority_limit` | Integer. Exclude segments with a priority below this value. |

Dots in the table indicate JSON nesting. The `key` parameter of
`/config/get` and `/config/set` accepts only direct field names within
the selected section.

### `GET /config/write` Get the write policy

Takes no parameters. Returns the contents of the `write` object directly,
without an enclosing `write` field.

### `GET /config/read` Get the read policy

Takes no parameters. Returns the `read` object directly, with
`max_candidates` and `p2p_config` at the top level.

### `GET /config/get` Get one field

Both query parameters are required. Set `section` to `read` or `write` and
`key` to a direct field of that section. The response is the field's JSON
value, which can be a number, boolean, array, or object. A missing or empty
parameter returns `400`. An unknown section or field returns `404` with
`Key not found`.

```bash
curl -sS "$CLIENT_HTTP/config/get?section=read&key=p2p_config"
```

### Update rules

- The four POST endpoints below require a nonempty JSON body. An empty body
  or a JSON parse error returns `400`. All except `/config/set` require a
  top-level object and return `400` with `Expected JSON object` for other
  JSON values.
- Updates preserve omitted fields. Object updates ignore unknown fields and
  individual policy fields with the wrong type. Supplying a `tag_filters`
  array replaces the list with the string elements of that array. An empty
  array clears the list.
- The client clamps `remote_weight` and `local_write_waterline` to `[0, 1]`.
  If both are `0` or both are `1` after merging the update with the current
  policy, the client rejects the entire write policy update and returns
  `400` with `invalid write config: contradictory waterline/remote_weight extremes`.
- After a `200` response, check the returned values to see which changes
  took effect.

### `POST /config/update` Update one or both sections

Send a JSON object with optional `write` and `read` sections. A successful
response contains the full configuration in the same format as
`GET /config`. If you supply only one section, the other remains unchanged.

A top-level `kvcs_enabled` field causes a `400` response before either
policy changes, even if its value matches the current state.

**Check the read policy even after a `400` response.** If `write` is not an
object or the merged write policy contains conflicting settings, the client
keeps the previous write policy and returns `400`. It still applies valid
read settings in the same request. The client ignores a `read` section
that is not an object. Use `GET /config` to check both sections after a
failed update.

### `POST /config/update_write` Update the write policy

Send the write fields to change directly in the request body. The response
contains the entire updated `write` object. This example limits write
candidates to three nodes.

```bash
curl -sS -H 'Content-Type: application/json' \
  --data '{"max_candidates":3}' "$CLIENT_HTTP/config/update_write"
```

### `POST /config/update_read` Update the read policy

Send the read fields to change directly in the request body. The response
contains the entire updated `read` object. Put tag filters and the priority
limit inside `p2p_config`. This example limits read candidates to two nodes
and sets the minimum priority.

```json
{
  "max_candidates": 2,
  "p2p_config": { "priority_limit": 10 }
}
```

### `POST /config/set` Update one field

Both `section` and `key` are required query parameters. Send the field's JSON
value directly in the request body. The endpoint returns the **entire
updated section**. For example, to set `read.max_candidates`, send a number
as the body.

```bash
curl -sS -H 'Content-Type: application/json' \
  --data '4' "$CLIENT_HTTP/config/set?section=read&key=max_candidates"
curl -sS "$CLIENT_HTTP/config/get?section=read&key=max_candidates"
```

To update fields inside `read.p2p_config`, use
`section=read&key=p2p_config` and send an object such as
`{"priority_limit":10}`.

Missing or empty parameters return `400`. An unknown section returns `400`
with `Unknown section: <section>`. An unknown field within a valid section
returns `404` with `Unknown key: <section>.<key>`. This includes a dotted key
such as `key=p2p_config.priority_limit`.
