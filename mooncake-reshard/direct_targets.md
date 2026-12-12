# Registered dense chunk targets

`RegisteredTransferEngine` retains allocation registrations and owners over the
existing Transfer Engine executor. `RegisteredDenseTargets` scatters typed
`TiledCOODenseFragment` values into canonical two-dimensional
`RuntimeBindingFragment` views. A chunk is a partial source directory; this API
does not construct or claim a complete weight placement.

Create the transport with `engine`, `endpoint`, and optionally an existing
executor. Supply each allocation's process-local owner to
`register_buffer(address, capacity, owner)`. Repeated registration requires the
same address, capacity, and owner identity. `unregister_buffer` and `close` use
the shared pending-registration cleanup path.

The transport defaults to `remote_accessible=True`, preserving the native
engine's two-argument registration call for exported source allocations. For
receive-only allocations such as VMM target storage, construct a separate
`RegisteredTransferEngine(..., remote_accessible=False)`. This read-only setting
applies to every registration in that transport. Local-only mode requires the
native engine's `register_memory(address, nbytes, remote_accessible=False)`
contract; it never retries with remote export. An unsupported keyword or other
registration exception follows the existing unknown-outcome quarantine, retaining
owners until the engine's required restart. Registration cleanup, consumption
fences, and pending-transfer ownership remain unchanged.

Call `RegisteredDenseTargets(transport).begin(bindings)` before reading a
generation. Each binding identifies one canonical view and retains its actual
allocation owner; aliases share one registration. The innermost byte stride must
equal `itemsize`; row padding and allocation offsets are supported. Transposed
or column-strided targets must be normalized by the adapter before `begin`.
Frameworks normalize vectors to their canonical two-dimensional geometry.
`read_dense(endpoint,
source_address, capacity, fragments, itemsize, validate_target=callback)` checks
all spans before submitting any transfer. The optional callback revalidates each
used framework view once per call, under the framework's allocation mutation
fence. It must raise if storage, dtype, shape, or strides changed.

The result is `(None, nbytes)`, matching staged readers' `(arena, nbytes)` shape:
direct writes need no returned staging arena. Validation and submission use two
passes to reject an invalid later fragment before any transfer, without caching
the complete expanded span list. `staging_allocated_bytes=0` describes this
direct path by construction, not framework allocation or hardware telemetry.

Lowering retains no per-row runtime fragments and submits at most 8192 physical
segments per batch. Source offsets describe the packed chunk, while target
offsets use the binding's byte strides and storage offset. Bounds are checked by
the shared `TransferBatchRange` contract; batches use `TransferBatch.from_ranges`
and the existing terminal-aware executor.

Call `end(terminal=True, retain_registration=True)` only after application and
postload fences complete. Reuse requires a fresh `begin(bindings)` snapshot.
Calling `end` while inactive raises without poisoning a completed generation.
`release()` drops cached registrations before framework sleep or replacement.
Any failure after transfer submission poisons the generation. Unknown or
interrupted completion retains owners through the executor's pending manager;
`drain_pending()` restores transport usability only after terminal completion.
It does not clear a poisoned dense generation or acknowledge consumed weights.
Registration cleanup failures also retain owners until pending cleanup drains.

The framework owns tensor/view mapping, allocation mutation exclusion, producer
and consumer stream fences, metadata and source lease identity, directory/RPC
operations, ACK ordering, sleep/wakeup, padding, and model postload. An adapter
must keep source publications leased until transfer and consumer completion.
No Ray, torch, Store descriptor, or second transport protocol is introduced.

## Columnar generation bindings

Adapters can pass a `DenseBindingSnapshot` to `begin` instead of constructing one
`RuntimeBindingFragment` per view. Both inputs use the same field validation,
registration reconciliation, bounds checks, and terminal completion path.

Import the containers from `mooncake.reshard.weight.dense_bindings`.
`DenseBindingGeometry` holds four immutable identity columns:
`placement_fragment_ids`, `fragment_ids`, `worker_ids`, and `endpoints`. It
contains no framework owner, allocation address, shape, or stride.

`DenseBindingSnapshot` combines that geometry with an allocation table of
`(storage_address, storage_nbytes, owner)` triples and the following per-view
columns: `allocation_indices`, `addresses`, `nbytes`, `devices`, `itemsizes`,
`local_shapes`, `strides_bytes`, and `storage_offsets`. Shapes and strides are
two-dimensional. Sample every physical field from the current framework
allocation each generation. The snapshot freezes caller-owned sequences before
validating them; caching geometry does not authorize reusing old physical fields.

Use `read_dense` with `validate_row=callback` for this representation. The callback
receives `(row_index, snapshot)` and compares the current framework view against
the validated columns, including its allocation owner. The legacy
`validate_target(binding)` callback remains available for fragment inputs. These
callbacks run under the adapter's allocation mutation fence, before transfers.

Allocation entries with conflicting owners or capacities at one address are
rejected. Owners are retained for the active generation and through unresolved
completion. Successful `end` clears the generation snapshot; optional registration
retention still uses the existing registration table. A snapshot is process-local
and cannot be pickled. This representation changes object construction, not the
producer lease, CUDA readiness, consumer fence, ACK, or drain contracts.
