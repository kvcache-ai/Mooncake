# Store-RS Admin HTTP API

This reference documents HTTP endpoints served by the standalone
mooncake-store-rs-admin server. Operator workflows and CLI examples are in the
[route migration guide](../../deployment/store-rs/route-migration.md) and
[Store-RS operations](../../deployment/store-rs/index.md).

## Route Migration API

### HTTP endpoints

The long-lived `mooncake-store-rs-admin server` exposes:

- `POST /v1/route-migrations/copy`
- `POST /v1/route-migrations/move`
- `GET /v1/route-migrations` or `GET /v1/route-migrations?tenant=<tenant>`
- `GET /v1/route-migrations/<task_id>`
- `POST /v1/route-migrations/<task_id>/cancel` for a device drain

Implementation entry points:

- [http.rs](https://github.com/kvcache-ai/Mooncake/blob/main/mooncake-store-rs/crates/mooncake-store-rs-admin/src/admin/http.rs)
- [service.rs](https://github.com/kvcache-ai/Mooncake/blob/main/mooncake-store-rs/crates/mooncake-store-rs-admin/src/admin/service.rs)

### Request fields

The current request surface uses these key fields:

- `authority`
  - preferred Store coordinator stable ID
- `tenant`
  - required
- `domain`
  - optional, defaults to the default domain
- `object_set`
  - optional, defaults to the default object set
- `key`
  - logical object key
- `source_segment`
  - segment that currently hosts the source replica
- `target_segments`
  - explicit target segment list
- `task_executor`
  - stable id of the runtime that executes the task
- `max_retries`
  - attempt limit on the coordinating Store runtime, default `5`

Constraints:

- `copy` requires at least one target
- `move` currently requires exactly one target
- `task_executor` must not be empty
- save the opaque task ID from the submission response

### Retry and completion

The coordinating Store node owns the queue. It checks the live route after
errors and polls the same execution after transient status failures. The
default attempt limit is five. Restarting the HTTP server leaves accepted tasks
running. The coordinator retains up to 1,024 tasks and evicts the oldest
finished record first. Its queue is lost when the coordinator exits.

### Listing and looking up tasks

Use `GET /v1/route-migrations/<task_id>` to query the original Store node and
epoch directly. For discovery at scale, use
`GET /v1/route-migrations?tenant=tenant-a&limit=64`. Omitting the tenant
discovers the default tenant and tenants in the policy index. Supply the
tenant explicitly for tenants without a policy entry.

- `limit` accepts 1 through 256 and defaults to 256. `count` is the page size.
- Pass `next_cursor` as a URL-encoded `cursor` on the next request. Keep the
  same tenant scope. Continue until the cursor is absent or null, including
  after an empty page.
- Each page contacts at most eight coordinators concurrently. Peer errors
  fail the page. Retry with the same cursor. Discovery uses live leases and
  task IDs. It does not freeze a snapshot across membership changes.
- A coordinator retains tasks in memory. For long-running operations, save
  each task ID and query it directly.

Callers can observe these task states.

- `pending`
- `dispatching`
- `running`
- `retry_wait`
- `succeeded`
- `failed`
- `cancelled`

## Cold-Tier Device Administration

The Admin HTTP API uses `/v1/cold-tier` as its base path. It manages Mooncake cold tier devices, not operating-system block devices or mounts. Operating-system provisioning remains the responsibility of deployment tooling.

Device identity fields:

| Field | Meaning |
|---|---|
| `device_id` | Mooncake-managed logical device identity used by routes and placement |
| `cold_tier_id` | Human-readable cold tier alias, for example `ssd-0` |
| `stable_id` | Storage runtime stable identity |
| `epoch` | Current live runtime incarnation for fencing |
| `kind` | Cold tier kind, for example `ssd` or `nfs` |
| `target` | Runtime-resolved target spec such as a directory or filesystem UUID |
| `root_dir` | Resolved cold root directory |
| `state` | Device lifecycle state |
| `schedulable` | Whether the device accepts new offload placement |

Implemented device operations include create, list, get, register, unregister, disable, enable, drain, blockers query, manual GC, manual free, object cold backing query, pending offload trigger, offload task status/listing, and quarantine reporting.

`register` and `unregister` are Mooncake registry operations. `unregister` without force must not strand cold-only objects on the removed device. Safe forced unregister is allowed only when materialized objects still have hot replicas and can be marked `PendingDelete`.


(store-rs-device-drain)=
### Device drain

`POST /v1/cold-tier/devices/<device_id>/drain?tenant=<tenant>` submits one
task to the Store node that owns the device. A successful submission returns
HTTP 202 with `device_id`, `dry_run`, `task_id` and `task_state`. Acceptance does
not imply that the device has entered `draining` or that its objects have moved.

| Request field | Meaning |
| --- | --- |
| `dry_run` | Set to true for a synchronous, read-only blockers preview (HTTP 200). Default is false. |
| `migration_target_segments` | Supply one destination segment if the device has cold-only objects. An empty list permits reclamation of redundant copies only. |
| `migration_task_executor` | Store runtime that executes individual moves. Defaults to the device owner. |
| `migration_max_retries` | Positive attempt budget. Defaults to the coordinating Store's queue setting. |

Query the returned task ID through the migration API. Its `drain` object
reports `device_id`, `phase`, `scanned`, `migrated`, `reclaimed` and `in_flight`.
Phases are `preparing`, `scanning`, `migrating`, `reclaiming` and `verifying`.
Counts reflect work observed by the coordinator, including rescans. Use the
task state to determine completion. An identical submission while the task
is active returns the existing ID. Conflicting parameters are rejected.

Cancellation stops new moves and waits for already dispatched attempts.
Completed moves are retained. Once the device enters `draining`, neither
failure nor cancellation makes it schedulable again. A successful drain
leaves the device in `draining` for a separate unregister operation.
