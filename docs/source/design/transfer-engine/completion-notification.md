# Completion notification

Transfer Engine (both classic TE and TENT) can publish one terminal record
per opted-in batch on an engine-owned eventfd (RFC #5164 v1). The facility
is a wake for asynchronous batch completion. It does not replace
`getBatchTransferStatus`, and it does not change batches that never opt in.

The callable contract is on `TransferEngine` in `transfer_engine.h` and on
`tent::TransferEngine` in `tent/include/tent/transfer_engine.h`. This page
records the design choices behind that contract.

## Scope

On Linux, each initialized engine (classic TE or TENT) creates one
counter-mode `eventfd` (`EFD_NONBLOCK | EFD_CLOEXEC`). A non-negative
`completionFd()` means the engine can notify. It does not mean every batch
can finish without polling. When the fd is unavailable (non-Linux, failed
`eventfd()`, or an uninitialized TENT engine), `completionFd()` is `-1` and
`drainCompletions` returns `CompletionNotificationUnsupported`.

A batch opts in with `enableBatchCompletionNotification` after
`allocateBatchID` / `allocateBatch` and before its only `submitTransfer`.
The opt-in is rejected when the fd is unavailable, when `slice_timeout` is
enabled (classic TE), or when the batch already has tasks. Calling
`enableBatchCompletionNotification` again on an already-enabled batch before
submit is idempotent (`OK`). A second submit on an opted-in batch is rejected.
Transports that complete only by foreground polling are not eligible; those
batches stay on today's submit and status-query path.

Poll-driven transports, a disabled facility, and an application deadline
all fall back to `getBatchTransferStatus`. An application deadline ends
the wait. It does not by itself settle a batch that still has a running
task.

## One fd for every opted-in batch

Each engine has one counter-mode eventfd. Every opted-in batch on that
engine shares it. A readable fd means at least one terminal record is
queued. It does not name the batch.

`drainCompletions` is the only way to learn which batches reached a
terminal snapshot. It removes the records it returns and does not free
batch handles. One call at a time owns that consumer. The queue tail and
the eventfd counter are not shared by concurrent drains. A dispatcher
therefore matches `batch_id` itself. Reading the fd and ignoring the
records drops completions that belonged to other batches.

The counter is level-triggered. The engine writes it when the queue goes
from empty to non-empty. Further records that arrive before the next drain
stay in the queue and do not each produce another write. A waiter that is
already awake observes them on the drain it is about to run, or on the
next one.

`close` on the original fd does not reliably wake a thread blocked on a
dup. Engine destruction writes the counter before closing it. That write
is the shutdown wake.

## One publication per batch

Publication is a latch, separate from `finished_task_count` and from the
status-query walk.

After the submit path has accepted the tasks, the latch is armed to one
more than the number of submitted tasks. Each task that reaches
`finishIfComplete` releases one token. The submit call releases the extra
token only when it returns success. The call that drops the counter to
zero publishes a single snapshot. A failed submit never releases the extra
token, so the latch does not reach zero and no record is queued for a
batch the caller did not accept.

The snapshot is `COMPLETED` or `FAILED`, plus a byte count. A failed task
contributes no bytes, matching a settled `getBatchTransferStatus` walk.
The failure flag is stored before that snapshot is taken, so a failed
event batch is not published as `COMPLETED`. Batches that did not opt in
still record the flag after the completion count, and their status
sequence is unchanged.

Tasks in the same batch are not signaled one by one. The record appears
when the last submitted task finishes. Notification latency for an earlier
task therefore waits on the slowest task in that batch. The RDMA or TCP
completion of that earlier task is not delayed.

`TIMEOUT` and `CANCELED` are not published in v1. A path that finishes a
task without going through `finishIfComplete` would also skip the latch.
Foreground timeout handling stays on the status query.

## Notify stays on the status query

The eventfd reports local completion only. Peer notify is still sent from
`getBatchTransferStatus` through `sendNotifyByID`. The completion callback
does not send it and must not call `getBatchTransferStatus`.

`submitTransferWithNotify` on an event-enabled batch returns
`InvalidArgument`. Storing the notify after submit would race a drain and
`freeBatchID` that reuse the batch id. The caller sends the notify after
it has observed the terminal record.

## Drain and free are different lifetimes

A terminal record names a batch. It does not own the batch. `drainCompletions`
copies the record out. `freeBatchID` invalidates the handle and releases
the descriptor once no completion callback is still inside it.

If `freeBatchID` runs before the record is published, the publication is
suppressed and nothing is queued. If it runs after publication but before
drain, the queued record is marked skipped and a later drain does not
return that id. `freeBatchID` may return before the transport has finished
touching buffers. A deferred free means in-flight work may still own those
buffers. The caller keeps them until `freeBatchID` returns success.

Buffers also stay allocated until the batch itself is fully settled.
Draining some other batch, or observing one failed task while a sibling
task is still running, is not that point.

## TENT runtime support

TENT implements the same RFC #5164 contract natively on
`tent::TransferEngine` (`completionFd()`, `enableBatchCompletionNotification()`,
`drainCompletions()`) and through the unified `mooncake::TransferEngine`
facade (`MC_USE_TENT=1`) and its Python binding `mooncake.engine.TransferEngine`
(`completion_fd()`, `batch_transfer_async(..., enable_completion_notification=True)`,
`drain_completions()`, `free_batch_id()`). The standalone `tent` pybind11
module does not expose completion-fd methods in this revision.

### Push-notifying transport coverage

A TENT transport opts into completion notification by overriding
`Transport::supportsCompletionNotification()` to return `true` and invoking
`SubBatch::on_task_complete(status, transferred_bytes)` once per task upon
reaching a terminal state without foreground polling.

Supported push-notifying transports in TENT:
- `ShmTransport` (synchronous copy inside submit; published when the submit
  token is released)
- `TcpTransport` (asynchronous thread-pool workers)
- `RdmaTransport` (asynchronous RDMA CQ workers via `updateSliceStatus`; on
  timeout or endpoint failure, QPs are fenced to `IBV_QPS_ERR` / destroyed
  before firing completion callbacks so consumers cannot reclaim buffers while
  posted WRs may still DMA)

All other TENT transports (`HighPerformanceTcpTransport`, `BufIoTransport`,
`ProxyManager` staged routes, `FabricTransport`, `UbTransport`, `TpuTransport`,
`IOUringTransport`, `GdsTransport`, `NVLinkTransport`, `MnnvlTransport`,
`XpuTransport`, `MluTransport`, `AscendDirectTransport`, `MemFabricTransport`,
`SunriseLinkTransport`, `HylinkTransport`, `MpcommTransport`) remain poll-only
(`supportsCompletionNotification() == false`). Submitting an opted-in batch
whose route selects a poll-only transport or a staged route fails atomically
before committing any tasks with `CompletionNotificationUnsupported` (raising
`CompletionNotificationFallback` in Python) so callers fall back to polling.

### Latch, merging, and lifetime invariants in TENT

- **Minimal overhead for non-opted-in batches**: No `BatchCompletionLatch`
  allocation, callback attachment, or `eventfd` writes occur for batches that
  never opt in. `SubBatch::on_task_complete` stays empty unless
  `enableBatchCompletionNotification()` was called, and `notify_progress` is
  attached only when `enable_progress_worker` is enabled. No background polling
  thread is spawned.
- **N+1 submit latch**: `submitTransfer()` arms a per-batch lock-free
  `BatchCompletionLatch` to `physical_owners + 1` before dispatching work
  (contiguous requests merged by `merge_requests` share one physical owner).
  Synchronous or fast async completions decrement the latch without publishing;
  `submitTransfer()` releases the extra `+1` token only after returning
  success. A failed or rejected submit never releases the `+1` token and
  publishes nothing.
- **Exact-once terminal snapshot**: When the latch reaches zero, the winning
  thread pushes one `BatchCompletionRecord` onto the lock-free Treiber
  completion stack and writes `eventfd` on the empty-to-non-empty transition;
  `drainCompletions()` detaches the chain wait-free via a single atomic
  `exchange(nullptr)` and reverses it to deliver FIFO order without spinning on
  concurrent producers. Any non-`COMPLETED` task
  outcome (`FAILED`, `TIMEOUT`, `CANCELED`) folds into `FAILED` in
  `BatchCompletion` and contributes `0` bytes (callers needing the finer
  `TIMEOUT`/`CANCELED` distinction can query `getTransferStatus()` before
  freeing the batch); completed tasks contribute their transferred byte counts.
  Poll-time auto-failover and poll-time retries are disabled on opted-in
  batches (and batches being freed) so a later status query or progress worker
  cannot resurrect or contradict an already-published `FAILED` record.
- **Suppression, deferred cleanup, and teardown**: `freeBatch()` suppresses the
  latch immediately before inline or deferred batch reclamation, so neither
  already-queued nor later-completing records for that `batch_id` are returned
  by `drainCompletions()`. If an opted-in batch still has in-flight tasks when
  `freeBatch()` is called, TENT defers reclamation and returns
  `BatchCleanupDeferred` (mapped to `mooncake::Status::BatchCleanupDeferred`
  and Python `free_batch_id() == 1`), matching classic TE's buffer-lifetime
  contract; deferred entries are reclaimed opportunistically on subsequent
  `allocateBatch()` / `freeBatch()` calls even when `enable_progress_worker` is
  disabled. Engine teardown joins all transport workers before draining
  leftover queue nodes, issuing the shutdown `eventfd` wake, and closing the
  descriptor.
