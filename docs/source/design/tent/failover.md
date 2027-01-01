(tent-failover)=
# TENT Failover

TENT hides transfer failures from the application by recovering inside the data path.
This document describes how the recovery works, which knobs control it, and how it is tested.

The design has two layers:

1. **Cross-transport failover** in `TransferEngineImpl`. When a transport fails a task at either the submit stage (synchronous non-OK from `submitTransferTasks`) or the completion stage, the engine moves that task to the next available transport (for example RDMA → TCP).
2. **Intra-RDMA rail recovery** in `RailMonitor`. When a specific (local NIC, remote NIC) rail keeps failing, the monitor pauses it with exponential cooldown; a successful transfer, or a probe / Half-Open trial on the paused rail, brings it back early.

Application code submits a batch and polls `getTransferStatus`. When failover is enabled, the engine can retry a failed task on another healthy path within the failover budget.

`waitBatchOnStream` checks the batch and all active sub-batches for stream-wait eligibility before sealing the batch. If these checks fail, the batch stays unchanged. Once TENT calls the first transport, it rejects further submissions and stream waits and disables failover for the batch. A transport can enqueue some event waits before returning an error. In that case, poll `getTransferStatus` until all tasks reach a terminal state before reusing the buffers.

## Fault Model

TENT focuses on three kinds of transient faults:

| Fault | Surface | Recovery action |
|-------|---------|-----------------|
| Work request completion error (WC error) | RDMA worker sees a bad completion | Rail-level `markFailed` + task-level resubmit |
| QP / endpoint failure | `submitTransferTasks` returns non-OK | `attemptSubmitStageFailover` + `resubmitTransferTask` |
| Peer disconnect mid-transfer | `getTransferStatus` returns `FAILED` | Cross-transport failover |

Permanent or application-visible errors (invalid arguments, out-of-memory, segment not found) are *not* retried; they are returned to the caller as-is.

## Architecture

```
                +-------------------------+
 submitTransfer |  TransferEngineImpl     |
 ---------------> classify by TransportType
                |  submitTransferTasks    |----failure----+
                +-------------------------+               |
                      |                                   v
                      |                       resubmitTransferTask
                      |                       (bump priority, pick next
                      |                        transport, resubmit)
                      v
         +---------------------------+
         | RdmaTransport / workers   |
         |   +---------------------+ |
         |   | RailMonitor         | |
         |   |  per-rail state     | |
         |   |  cooldown / recover | |
         |   +---------------------+ |
         +---------------------------+
```

* Each request is owned by one `TaskInfo`. `type` names the transport currently executing the task; `xport_priority` is the index into the ranked fallback list; `failover_count` caps how many times we may re-resolve the transport.
* The ranked fallback list comes from `getTransportType(req, priority)`. Priority 0 yields the best available transport; increasing priority walks down the list; `UNSPEC` means no transport left.
* RDMA rail state lives in `RailMonitor`. Its lifecycle is independent of the task-level state machine: a rail can be paused while tasks keep flowing on other rails.

## State Machine

### Cross-transport failover

`resubmitTransferTask` is the single entry point that promotes a failing task to the next transport:

```
++task.failover_count
if failover_count > max_failover_attempts  -> return error (exhausted)

task.xport_priority++
type = resolveTransport(task.request, task.xport_priority)
if type == UNSPEC                          -> return error (no transport)

transport_list_[type]->submitTransferTasks(...)
```

It has two callers, one per recoverable failure surface:

1. **Completion-stage failure.** `getTransferStatus(batch_id, task_id, status)` and the batch-form overload call `resubmitTransferTask` once per `FAILED` completion. On success the task is re-marked `PENDING` so the aggregated batch status does not latch to `FAILED` because of a task that is actually retrying.

2. **Submit-stage failure.** `attemptSubmitStageFailover` calls `resubmitTransferTask` when `submitTransferTasks` returns a synchronous non-OK status, retrying owner tasks up to `max_failover_attempts`.

When the budget is hit, `resubmitTransferTask` sets the returned status to `InvalidEntry("Failover limit exceeded, all transports exhausted")`. Callers leave `task.type` unchanged; the task then reports `FAILED` through the normal status flow.

### RDMA rail recovery

Inside `RdmaTransport`, each completion drives the rail monitor:

* Bad completion → `rail.markFailed(local_nic, remote_nic, probe_token)`
* Good completion → `rail.markRecovered(local_nic, remote_nic, probe_token)`

`markFailed` bumps `error_count` inside `error_window_`. Once the count hits `error_threshold_` the rail is paused until `now + cooldown_`; the cooldown escalates only when a *fresh* pause arms (`was_paused == false`), never within one burst — a single outage of N error WQEs in one window is one trip, not N. On a repeat failure across recovery cycles it doubles up to `kMaxCooldown` (300 s).

`markRecovered` clears the error count, un-pauses the rail, and resets the exponential-backoff memory so the next failure cycle starts from the initial cooldown. A fast path returns without work when the rail is already healthy, which is the common case on the completion hot path.

The admission gate is split into a pure predicate and a mutating admit:

* `isAvailable(local, remote) const` returns true only for a Closed/healthy rail. It never mutates state and never calls `updateBestMapping`, so it is safe to call from `updateBestMapping` (the mapping rebuild) without the recursion the old single `available()` had.
* `admit(local, remote, probe_token)` is the only path that arms a probe/trial and always writes the token output. A healthy rail returns true with token `0`; a paused rail returns a nonzero token when admitting a probe/trial. The owner must pass that token to `markFailed`, `markRecovered`, or `cancelProbe`; ordinary completions pass `0`. While a rail is Open (cooldown running) it admits one exploratory probe every `probe_interval_`; a probe success closes the rail early (transient-fault recovery in seconds rather than the full cooldown), a probe failure is a no-op for escalation (the rail was already paused, so defect A holds). When the cooldown expires without a probe proving the rail healthy, `admit` transitions to Half-Open and admits exactly ONE trial — it does not fully reopen. Escalation happens only if that trial fails (`markFailed` doubles the cooldown and re-arms); a trial success closes the rail. Elapsed time alone never proves the path is healthy, so clock expiry alone never escalates and never floods a still-dead peer with every slice. `probe_in_flight` gates a second probe/trial from racing the first while it is on the wire; a pre-wire failure that armed a probe but never reached the wire calls `cancelProbe` to roll the admission back.

This produces two recovery signals — a probe/trial result, and a live success on a posted transfer — so a flaky rail returns to service at the first good completion instead of waiting for the full cooldown, and a still-dead peer is probed at one trial per `probe_interval_` rather than slammed every cycle.

### Which pairs become rails

Rail health can only react *after* a pair has failed, and on an RC queue pair that costs a full retry timeout (seconds) per pair, per worker. A host with a front-end NIC on the management network plus rail NICs on their own subnets has a whole class of pairs — rail NIC to peer front-end NIC — with no path at all, so paying that timeout to discover each one is wasted budget.

`loadDefault` therefore prunes those pairs before any of them can be selected. Each NIC publishes its GID in `DeviceDesc`; for an IPv4-mapped RoCE v2 GID that address is grouped into a subnet by `rail_subnet_prefix_len`. A local NIC that has at least one peer NIC in its own subnet keeps *only* those pairs; everything else is left out of `rail_states_`, which removes it from `localDeviceMask`, from `updateBestMapping`, and from `admit` — the three places a pair can be chosen.

The filter is deliberately one-sided. When a local NIC has no peer NIC in its subnet, the prefix does not describe that fabric (a routed rail network, an IB fabric with no IPv4 GID, a prefix length that does not match the deployment), so every pair for that NIC is kept and rail health decides as before. A wrong prefix in either direction degrades to the old all-pairs map; it can never leave a NIC with no rail. An explicit rail topology file is authoritative and is never filtered.

### UB rail recovery

UB rails have their own monitor, `RailMonitor`, keyed by the physical rail
(`UbRailKey`: local topology id, remote segment id, remote device id) rather
than by the endpoint incarnation, so health and learned bandwidth survive an
endpoint rebuild. Posting paths read it the same way RDMA reads its rail state:

* Bad completion → `recordError` / `recordTimeout`; good completion →
  `recordSuccess`, which also feeds the EWMA used to rank paths.
* `error_threshold` (3) errors inside `error_window_ns` (10 s) pause the rail
  for `cooldown_ns`, which is bound to `transports/ub/endpoint_cooldown_ms`
  (default 1000 ms).
* Path selection skips paused rails and ranks the rest by quota availability,
  topology locality and learned bandwidth *before* resolving endpoints, so a
  paused or loaded rail is avoided without paying a bootstrap round trip.
* `recordEndpointRebuild` records at most one rebuild per endpoint generation
  per rail and is safe to call from converging or retried rebuild paths. The
  first generation to become ready establishes the rail's baseline, so the
  initial bootstrap is not counted as a rebuild; only later generation
  increases advance `endpoint_rebuilds`.

Local device failure is handled separately from rail health. A failed local
device marks its context unavailable, and the transport then calls
`EndpointStore::retireLocalDevice`, which unpublishes every endpoint backed by
that device and quarantines any whose native cleanup has not completed. The
context only returns to service once every one of them reaches `Destroyed`,
because reactivating JFC health before that barrier would post onto Jetty sets
that still lack their flush fence. The cache-capacity path retries quarantined
endpoints only when the store actually needs a slot, and at most once per sweep
interval, so a still-failing device cannot turn every posting call into a
serialized provider call. Device-failure cleanup and shutdown retry retirement
independently of that cache-capacity throttle.

When UB cannot resolve or post a slice, the generic submit-stage failover
described above moves the owner to the remaining candidate transports.

## Configuration

All knobs live in the top-level `transfer-engine.json`. Defaults are safe for production; tune only if you have evidence.

| Key | Default | Meaning |
|-----|---------|---------|
| `enable_auto_failover_on_poll` | `true` | Controls whether `getTransferStatus` automatically resubmits tasks that report a recoverable `FAILED` completion. Set to `false` to make status polling observational only; internal completion paths can still trigger failover/resubmit. |
| `max_failover_attempts` | `3` | Upper bound on `resubmitTransferTask` calls per task. `0` disables cross-transport failover entirely. `1` allows exactly one switch. |
| `transports/rdma/rail_error_threshold` | `3` | Number of failures inside `rail_error_window_secs` that trips a rail into the paused state. |
| `transports/rdma/rail_error_window_secs` | `10` | Sliding window for counting rail errors. A failure older than the window resets `error_count` to 1. |
| `transports/rdma/rail_cooldown_secs` | `30` | Initial cooldown after tripping. Escalates on a fresh pause across recovery cycles, capped at 300 s. |
| `transports/rdma/rail_probe_interval_secs` | `1` | While a rail is paused, `admit` arms one exploratory probe / Half-Open trial every this many seconds; `0` removes the interval throttle so a paused rail admits a probe immediately whenever no probe is already in flight. |
| `transports/rdma/rail_subnet_prefix_len` | `24` | IPv4 prefix length used to group RoCE v2 NICs into subnets when the automatic rail map is built. `0` disables the grouping. |

The RDMA keys are read by `RailMonitor::load`. Example:

```json
{
  "enable_auto_failover_on_poll": true,
  "max_failover_attempts": 3,
  "transports": {
    "rdma": {
      "rail_error_threshold": 3,
      "rail_error_window_secs": 10,
      "rail_cooldown_secs": 30
    }
  }
}
```

## Observability

### Metric

`tent_transport_failover_total` is a counter incremented inside `resubmitTransferTask` as soon as a different fallback transport is resolved (`type != prev_type`), before `submitTransferTasks` or `staging_proxy_->submit` runs. It therefore counts every resolved switch attempt even if the fallback transport synchronously rejects the submission. A non-zero rate means the engine is actively recovering; a sudden jump usually points at a single bad link or flaky peer.

The counter is only built when TENT is compiled with `-DTENT_METRICS_ENABLED=ON` (see `metrics.md`). Without that flag the macro is a no-op.

### Log keywords

| Keyword | Interpretation |
|---------|----------------|
| `Transport failover: X -> Y (attempt N/M)` | A fallback transport was resolved and a switch attempt is about to be submitted (logged before `submitTransferTasks` / `staging_proxy_->submit`, so a synchronous fallback rejection may still follow). |
| `Task failover limit reached (M), last transport=X` | Task exhausted its budget and will surface `FAILED`. |
| `No more transports available after X failed` | `resolveTransport` returned `UNSPEC`; no further fallback exists for this request. |
| `Rail paused: local_nic=N (name) remote_nic=M (name)` | A rail tripped the error threshold and is in cooldown. Both NIC names are printed so the link is identifiable. |
| `RailMonitor: dropped N NIC pairs whose RoCE v2 GIDs sit on different /P subnets` | The automatic rail map left out pairs with no path; see "Which pairs become rails" above. |
| `Rail half-open: local_nic=... remote_nic=... (cooldown=Ns retained, trial admitted)` | Cooldown expired and `admit` armed a single Half-Open trial; escalation occurs only if the trial fails. |
| `Rail recovered: local_nic=... remote_nic=... (probe/trial succeeded)` | An exploratory probe or Half-Open trial succeeded; the rail returns to Healthy. |
| `Rail recovered: ... (un-paused by successful transfer)` | Live success brought a previously paused rail back early. |

(tent-failover-testing)=
## Testing

Real hardware faults are hard to stage, so failover is tested by driving the real `TransferEngineImpl` with FakeTransport backends and a fault-injecting decorator. The engine is unmodified: a completion-stage `FAILED` looks like a WC error or a dropped peer, and `resubmitTransferTask` runs as it would in production.

The harness — why a fake `Transport` is enough, how fakes are swapped in, and what this can and cannot prove — is in {ref}`TENT Testing <tent-testing>`. That page is the mechanism; this section only notes what failover uses it for:

* Completion-stage `FAILED` on the primary must resubmit on the next available transport.
* Submit-stage failure: a synchronous non-OK from `submitTransferTasks` must fail the owner task over to the remaining candidates (bounded by `max_failover_attempts`) instead of terminal-failing it.
* Derived (merged) alias tasks must follow their owner's recovered route and must not cause a duplicate physical submission.
* Exhausting `max_failover_attempts` (including `0` and `1`) must surface `FAILED` and must not touch a transport beyond the budget.
* `failover_count` is per-task: one failing request must not spend another request's budget.
* With `enable_auto_failover_on_poll=false`, status polling is observational; `progressBatch` / `waitTransferCompletion` / `submitAndWaitTransfer` still recover.

Submit-stage recovery is exercised through the same FakeTransport harness with `force_submit_fail` backends (see `SubmitStageFailureFailsOverToSecondary` and friends in `engine_failover_e2e_test.cpp`).

## Known Gaps

* **Submit-stage failure recovery is implemented** (previously a gap): a synchronous non-OK from `submitTransferTasks` fails the owner tasks over to the remaining candidate transports (bounded by `max_failover_attempts`), reusing `resubmitTransferTask`. The two hazards that originally made a naive retry unsafe are handled as follows:
  1. **Merged requests.** Only the owner task of each merged request is resubmitted; derived aliases mirror the owner's recovered route (transport, sub-batch slot, status) instead of being resubmitted themselves, preserving the merge pass's deduplication.
  2. **Partial enqueue.** `NVLinkTransport::submitTransferTasks` rolls back its half-appended task entries on synchronous failure (no I/O has started at that point). Transports that start per-request work inside the submit loop (e.g. `ShmTransport`, whose copies are synchronous and idempotent) may still cause a duplicate same-content transfer on the fallback; re-posting an identical request is a data-level no-op for KV-cache-style workloads.
  A failover target whose own synchronous submit also fails is retried within the same budget; a task that exhausts all candidates surfaces `FAILED` attributed to the last attempted transport (never `unspec`).
* A Closed rail resets its backoff memory entirely on recovery (`markRecovered`, or expiry reopen in `isAvailable`'s predecessor behavior). Escalation across cycles now happens via a Half-Open trial failure (`markFailed` doubles the cooldown and re-arms), not via clock expiry — so a rail that flaps does back off harder when its trial probes keep failing, while a proven-healthy recovery starts fresh. If this ever proves too aggressive the fix is to decay rather than escalate on trial failure.
* Cross-transport failover is driven purely by return status; there is no latency-based "this transport is healthy but too slow, try another" signal. That belongs to the scheduler, not this document.
* Runtime-layer failover is covered by FakeTransport tests in the `tent-ci` `cuda-off` legs. DMA integrity, real WC errors, and staging under NVLink still need hardware runners; see {ref}`TENT Testing <tent-testing>`.
* UB rail health, endpoint-rebuild telemetry and device-failure cleanup are covered by fake-URMA-adapter tests (`tent_ub_core_test`, `tent_ub_teardown_test`, `tent_ub_native_data_path_test`, `tent_rail_monitor_test`). Real provider errors, bonding-device failover and the bootstrap fan-out of a cold multi-rail peer still need Kunpeng/URMA hardware runners.
