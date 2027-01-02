# Mooncake Reshard

`mooncake-reshard` defines framework-neutral contracts, address-free N-D
logical planning, runtime binding, Store-backed snapshots, and execution
adapters for reusable runtime resources.

Framework-owned adapters inspect framework runtime objects, normalize
framework-specific values, and construct typed canonical manifests. Mooncake
core accepts only those typed values; it does not import or inspect framework
objects or accept alternate field names or duck-typed records.

The public Python API is split by responsibility:

- `mooncake.reshard.contracts` exposes `ResourceManifest`,
  `PlacementManifest`, and `RuntimeBindingManifest` as structural `Protocol`
  contracts for resource-neutral identity and lifecycle;
- `mooncake.reshard.transfer_engine` owns resource-neutral physical batches,
  completion tracking, pending-resource quarantine, and registration leases;
- `mooncake.reshard.weight` defines model-weight placement, runtime-binding
  input contracts, N-D planning, Store, and Transfer Engine adapters;
- `mooncake.reshard.kv_cache` defines KV-cache topology, placement, runtime
  binding, serialization, and logical transfer planning.

## Weight Placement Model

`WeightPlacementManifest` describes one complete, address-free global logical
placement of a model-weight generation. It contains:

- a `ParallelTopology` with TP, PP, EP, and DP sizes plus the selected
  participants;
- per-tensor `SplitAxis(kind, dim)`, `FlatSplitAxis("dp")`, `ReplicatedAxis(kind)`, and
  `OwnershipAxis(kind)` entries that distinguish logical sharding, complete
  replicas, and ownership;
- canonical `TensorDescriptor` values whose `shard_dims` records rectangular
  split dimensions, with flat element sharding declared by `FlatSplitAxis`;
- one `WeightPlacementPart` for every selected participant;
- canonical global tensor descriptors and N-D logical fragments;
- a placement ID and digest computed after the complete part set validates.

`ParallelTopology.world_size` is the selected participant count. It is not
inferred from `tp_size * pp_size * ep_size * dp_size`: parallel axes may share
workers, and a placement may select one complete DP replica while retaining the
runtime's declared `dp_size`. A tensor that declares independent `SplitAxis`
values must provide the rank combinations needed to prove its axis-to-dimension
splits.

Framework adapters first construct address-free `WeightPlacementPart` values.
A collection barrier assembles the complete participant set and validates
logical tensor coverage. The logical planner does not consume GPU addresses or
allocation metadata.

### HSDP and flat DP shards

`SplitAxis("dp", dim=0)` declares rectangular DP sharding. A split axis may
also declare `replicas` and `replica_order`, for example:

```python
SplitAxis("dp", dim=0, replicas=2, replica_order="replica_major")
```

For an axis of size `N`, `R = replicas` must divide `N`, and `S = N // R`
is the shard count. `shard_major` maps rank to `(rank // R, rank % R)`;
`replica_major` maps rank to `(rank % S, rank // S)`. The pair is
`(shard, replica)`. Every logical replica must cover the full tensor, and
corresponding shards must have identical logical coverage. Fragment tiling
may differ. The complete topology inventory must include all declared split
ranks, including ranks whose local interval for a particular parameter is
empty. Selecting a subset of HSDP replicas requires declaring a new topology
and matching replica count; omitting participants does not reduce `replicas`.

Use `FlatSplitAxis("dp", replicas=..., replica_order=...)` when a framework
partitions C-order elements rather than a logical dimension. Keep the original
N-D `global_shape`, tensor ID, dtype, and layout fingerprint. Flat axes do not
add a dimension to `shard_dims`; that tuple contains only rectangular split
dimensions. The SDK lowers flat intervals into ordinary placement boxes:

```python
from mooncake.reshard.weight import FlatSplitAxis, flat_interval_fragments

# tensor.global_shape == (3, 5), tensor.parallel_axes == (FlatSplitAxis("dp"),)
boxes_and_offsets = flat_interval_fragments(
    tensor, rank=rank, start=0, end=8,
    storage_offset_bytes=16, storage_nbytes=16 + 8 * tensor.itemsize + 32,
)
# Boxes: offset (0, 0), shape (1, 5); offset (1, 0), shape (1, 3).
# Returned byte offsets start at 16 and 16 + 5 * tensor.itemsize.
```

Each returned pair contains a `PlacementFragment` and its allocation-relative
byte offset. Bind it to `storage_address + offset` with canonical strides for
that box, retaining the backing allocation's address and size. The helper
copies no payload and excludes padding from logical coverage. Empty intervals
return no fragments; retain their participants in `ParallelTopology`.
If an executor has no fragments for any parameter, skip its local transfer
invocation. `plan_placement_transfer_to_local_target` requires a nonempty local
inventory; the complete global plan and Store upload/load can include empty
participants. A participant with other parameters can simply omit this
parameter's empty shard.

For ZeRO-style flat shards within TP or EP, supply `region_offset` and
`region_shape` for the local rectangular region. `start` and `end` refer to
that region's C-order element sequence; the first local element is bound at
`storage_offset_bytes`. Declare the other axis with the existing `SplitAxis`.
One DP flat axis is supported per tensor; each other split coordinate must
own a rectangular region. Automatic framework buffer extraction, reordered
flat elements, and arbitrary composite views remain adapter responsibilities.

Direct planning chooses one complete source replica for all shards of a
target replica. Replica coordinates are matched by axis name, with each target
coordinate reduced modulo the source axis replica count. If that combination
is unavailable, planning selects the first complete source unit in coordinate
order. Store uploads use the same complete source units, exclude
internally mixed lease generations, and reject otherwise complete units at
different generations. Stored snapshots retain the original N-D descriptors
and can load into rectangular, flat, or HSDP placements. Default split fields
are omitted from canonical JSON and identity, preserving existing manifests.

An alias group may span placement parts. `WeightPlacementManifest` performs the
global check after collection: every alias member must be in the complete
tensor catalog and every fragment for every member must declare the identical
group.

## Logical Planning

The planner consumes complete source and target placements:

```python
logical_plan = plan_placement_transfer(source_placement, target_placement)
```

The result is a backend-neutral `LogicalTransferPlan`. TP and EP use N-D
logical-box split and merge, PP routes framework-provided ownership, and DP
selects a complete source replica or follows a declared DP owner. The plan
contains compact N-D overlap regions but no runtime addresses, endpoints,
allocation bounds, leases, or backend request.

`plan_stored_transfer_to_target_placement` accepts a committed address-free
`StoredWeightManifest` as the logical source. The plan retains the manifest's
canonical identity and selected fragments so a later binding layer can verify
that it is still using the intended Store snapshot.

`PlanningLimits` bounds both transfer-region creation and later flattened
segment expansion. A backend must supply an explicit expansion bound; it cannot
turn a compact N-D plan into an unbounded number of operations.

The logical planner is copy-only. It does not infer model semantics from tensor
names or transform dtype, quantization, packing, swizzle, or checkpoint format.

### Stored-source geometry

For an already published source, use `StoredWeightManifest` and
`plan_stored_transfer_to_target_placement(source_manifest, target_placement)`.
Each `StoredFragmentSnapshot` identifies a logical box by `global_offset` and
`local_shape`, and its bytes by `object_key`, `object_offset`, and `nbytes`.
There is no source rank, training mesh, or framework runtime object in this
fragment contract. Source fragment count, boundaries, and dimensions can differ
from the target placement.

The framework adapter determines the logical boxes and which consistent source
copy to publish. It must decompose any nonrectangular local allocation into
valid boxes. Mooncake validates the declared snapshot and geometry, computes
source/target intersections, and lowers them to byte ranges; it does not infer
training sharding or select a training replica from runtime state.

The stored-source planner tests reconstruct exact bytes for nonuniform 4-to-8
and 8-to-4 layouts, both tensor dimensions, shuffled fragments, and padded
object offsets. These are CPU planning regressions, not transport or throughput
measurements. This path does not replace sparse coordinate planning or change
its wire format.

## Tiled COO Partial Reads

`TiledCOOLayout` and `plan_tiled_coo_read` provide a CPU-only, two-dimensional
range planner for sparse coordinate/value streams. Source and target boxes may
split different dimensions or use different parallel degrees. This planner
does not gather a full tensor or prepartition the payload for a particular
target topology.

The producer orders entries by source record, then by row-major tile. Tiles
are aligned to global tensor coordinates; each source record has its own
contiguous tile directory even when records share a tensor ID. Coordinates and
values remain separate flat arrays in the same entry order. A cumulative
directory of `total_tiles + 1` entry offsets addresses the entire packed stream,
including empty tiles; offsets do not restart at zero for each record.

```python
from mooncake.reshard.weight import TiledCOOLayout, plan_tiled_coo_read

layout = TiledCOOLayout.build(
    names=("weight",),
    shapes=((512, 4096),),
    offsets=((0, 0),),
    tile_shape=(128, 64),
)
plan = plan_tiled_coo_read(layout, local_target_fragments)
```

Reuse `layout` and `plan` while tensor geometry and target placement stay the
same. For every generation:

1. Read `plan.offset_ranges` into a compact directory buffer. The planner may
   combine nearby metadata windows, with at most 64 extra directory entries
   per bridged gap.
2. Project those windows using `plan.offset_gather_indices` and pass the fresh
   integer endpoints to `plan.bind_offsets`. Never reuse previous-generation
   offsets merely because the model structure is unchanged.
3. Read the returned `payload_ranges` from both coordinate and value arrays,
   converting entry offsets to bytes for each array's element size. Payload
   ranges never bridge unrelated entries. `counts` and `compact_entries` map
   each `plan.tile_runs` item to its compact destination interval, including
   empty runs.
4. Filter coordinates against the exact source/target intersection before
   applying updates: a boundary tile may contain entries outside the target.

Multiple targets may read the same tile into different compact destination
intervals. This API does not deduplicate replicas, select a source generation,
choose sparse/dense thresholds, encode values, or define additive versus
replacement updates. Those decisions belong to the producer/consumer layer.
The executor owns array-length, address, capacity and native integer-overflow
checks, transport completion, and buffer lifetime. No Store, CUDA, BufferPool,
or framework dependency is required to construct or bind this plan.

## Runtime Binding

`bind_logical_transfer_plan` attaches selected typed
`WeightRuntimeBindingManifest` values to a `LogicalTransferPlan`. It rechecks
placement identity and digest, runtime fragment geometry, address/allocation
bounds, generation, lease, target coverage, and alias scope before returning a
bound `TransferPlan`.

This plan records runtime evidence but neither submits a copy nor retains the
underlying allocation. A Transfer Engine executor must acquire allocation
guards and revalidate bindings atomically with the submission that consumes
the plan.

### Shared allocation validation

Runtime binding checks every fragment's logical geometry and physical view
range. Many disjoint model-weight views may share one backing allocation;
identical `(storage_address, storage_nbytes)` pairs are collapsed only for the
backing-allocation overlap sweep. Distinct overlapping allocations still fail,
including a partial overlap hidden behind repeated aliases of another arena.
The sweep sorts unique allocations once instead of repeatedly comparing every
pair of views in the same arena. View-overlap and declared-alias checks are
unchanged; no persistent validation cache or new lifetime owner is introduced.

## Optional Logical Plan Cache

`WeightTransferPlanCache` is an explicit, process-local LRU for address-free
local-target plans. It is disabled by default; existing planner, Reader, Sink,
and Store callers do not read its environment variables or use it
automatically. See [configuration and costs](plan_cache.md).

`MC_RESHARD_PLAN_CACHE_ENABLED=1` enables the cache when the new same-fleet
entry point is constructed. `MC_RESHARD_PLAN_CACHE_MAX_ENTRIES` sets a positive
entry limit (default `2`). Limits count entries, not bytes, and every execution
still obtains and validates fresh runtime bindings and allocation guards.

## Explicit Same-Fleet Weight Transfer

`InplaceWeightResharder(reader)` adds an opt-in entry point for complete source
and target placements with the same participant ID set. It calls the existing
local-target planner, binds the logical plan to the current runtime bindings,
and executes through the supplied `MooncakeTransferEngineReader`. A configured
cache can reuse only the logical plan; bound plans, addresses, leases and native
engine state are not retained in that cache.

The framework owner must stop source writes, discard KV, provision distinct
target storage within its memory budget, and retain all source allocations
until global completion. Same participants do not prove physical GPU identity
or permit destructive overlapping writes. This helper does not allocate GPU
weights, switch a production scheduler, provide a distributed completion fence,
or automatically fall back after unknown completion. The reader's existing
quarantine and allocation-lifetime contracts remain in force.

`MooncakeTransferEngineReader(engine, transfer_executor=executor)` accepts an
explicit executor with the same engine, no pending transfers, and matching
completion-drain settings. Omitting it creates the original executor. A
collective executor requires its caller to coordinate participant order and
completion; local completion is not a world fence.

The native `reset_reshard_peers_quiescent(peers)` method explicitly clears cached
IPC mappings, metadata and Python handles only for the listed peers. An empty
list is a no-op; unknown or repeated peers are harmless. The caller must first
drain transfers on all participants, prevent concurrent registration, submission
and unregistration,
and fence completion. The method is not a drain or cancellation API. A failure
may leave only some peers reset and requires restarting the participating
engines. Existing GPU and DRAM transfer paths never invoke it automatically.

The opt-in public-binding regression needs three CUDA GPUs and the built
Mooncake extension. From the repository root, with `CUDA_HOME` set:

```bash
mkdir -p build
c++ -shared -fPIC -std=c++17 -I"$CUDA_HOME/include" \
  mooncake-integration/tests/reshard_ipc_trace.cpp -ldl \
  -o build/reshard_ipc_trace.so
CUDA_VISIBLE_DEVICES=0,1,2 MC_INTRANODE_NVLINK=1 MC_RUN_RESHARD_IPC_TESTS=1 \
  LD_PRELOAD="$PWD/build/reshard_ipc_trace.so" \
  python mooncake-integration/tests/test_reshard_peer_reset.py
```

The trace library observes real CUDA IPC calls and can fail one close operation.
The failure test destroys the engine without resuming transfers; it does not
validate recovery after an unknown transfer completion.

Model parameter semantics, framework tensor layouts, packing policy, and
serving lifecycle belong in the framework integration. They are not part of
this model-independent entry point.

## Transfer Engine Execution

`mooncake.reshard.transfer_engine` executes resource-neutral physical batches
without model or framework semantics. Its completion fence retains registrations
and framework allocation tokens when native completion is unknown, then drains
or quarantines them before a later submission can reuse the same engine.

Range batches use
`scatter_transfer_sync_read/write_with_ticket`, which forwards allocation
bases, capacities, and offset vectors to `TransferEngine::submitScatter()`.
The returned ticket distinguishes completed, failed-and-drained, and unknown
completion. Unknown completion retains registrations and allocation tokens
until `drain_pending_transfer()` reaches a terminal state.

Under TENT, Scatter pins a direct route that supports cancellation before
publishing transport work. An unsupported or staged route is rejected before
DMA submission, so status-query failures always have a cancellation path.

An interrupted completion wait raises `TransferCompletionInterrupted` with the
pending transfer ID, engine identity, and original interruption. The affected
submission remains unusable, while its registered buffers follow the same
pending drain lifecycle.

Engines without the scatter ticket entry point continue to use the flat
`batch_transfer_sync_read/write` compatibility path. A zero result is terminal;
any non-zero result quarantines registrations and allocation tokens as
restart-required because the flat API provides no drainable operation handle.
Registration cleanup uses the same pending lifecycle. Explicit non-zero cleanup
results remain retryable; an exception or interruption makes the cleanup
outcome restart-required. Allocation tokens are retired one at a time, so a
later unknown release never replays tokens whose release already completed.

Model-weight execution is exposed through `MooncakeTransferEngineReader` and
`MooncakeTransferEngineSink`. The reader initiates bounded reads from selected
live source bindings into one local target binding; the sink submits bounded
writes from one selected local source binding to target bindings. Both adapters
consume a bound `TransferPlan`, acquire framework allocation guards, verify the
fresh binding against the planned placement, generation, lease, allocation, and
fragment evidence, then lower N-D regions into bounded physical batches.

The lowerer preserves backing-allocation ranges. Range batches stay grouped by
allocation and are submitted through the scatter ticket API; flat batches use
the compatibility entry point. `max_batch_operations`,
`max_region_segments`, and `max_total_lowered_segments` bound physical
expansion before native submission.

Set `max_inflight_batches` on the reader or sink to overlap batches across
selected endpoints. The default, `1`, drains each batch before submitting the
next. Larger windows require the native `submit_scatter_read/write` methods,
which return a completion ticket immediately after submission. The executor
drains the oldest ticket when the window is full and returns receipts in
submission order. Batch size limits still apply to each submitted batch.

All published tickets are drained before returning a known failure. Unresolved
tickets share one pending-transfer handle, which retains the active
registrations and allocation tokens until every ticket reaches a terminal
state. A native submit exception without a recoverable ticket requires engine
restart. The resource-neutral API exposes the same window through
`TransferSubmission.execute_batches(..., max_inflight_batches=N)`.

Each composite pending-ticket drain shares one timeout budget across its
children. Later children receive the remaining budget, including zero for a
non-blocking completion check. Backend calls must honor that timeout; status
queries and scheduling overhead are additional to the wait budget.

`execute_batches` borrows its input iterable and does not call `close()` on
caller-owned iterators. Keep a resource-owning generator alive on early exit,
and explicitly close it after outstanding transfers reach a terminal state.
Its `finally` block must not free buffers still retained by a pending transfer.

Live TE adapters accept runtime-bound source fragments. Store-backed restore
continues through `WeightStore.load()`, which uses the same target placement and
binding contracts with `get_into_ranges`.

### Physical range binding

Live weight reads and writes and the optional byte-range API share
`TransferBatchRange.bind`. The weight planner still binds logical fragments
and validates their layout, generation and lease. At submission, the Reader
or Sink verifies the pinned allocation and registration before lowering
the selected segments. Fragment offsets include the current storage origin.
Packed buffers and precomputed strided runs already use storage offsets.

Scatter consumes these validated columns directly. Legacy batch engines
receive absolute addresses. The weight path preserves operation order, segment
budgets and receipt counts, even for adjacent segments.

### Optional reads from registered byte ranges

Adapters that already know the byte windows can submit them directly. The
ordinary weight planner, binding and Reader APIs remain unchanged.

```python
from mooncake.reshard.transfer_engine import (
    MooncakeTransferEngineExecutor, bind_read_ranges, execute_read_ranges,
)

executor = MooncakeTransferEngineExecutor(engine)
# Each item is (member, source offset, length, target offset), in bytes.
items = [("values", 0, 128, 0), ("values", 128, 64, 128)]
bound = bind_read_ranges({"values": (remote_ptr, remote_size)}, local_ptr, local_size, items)
receipts = execute_read_ranges(executor, [(endpoint, bound)])
```

Rebind each round using current registered addresses and capacities. The
caller supplies non-overlapping destinations and retains both allocations
and registrations through terminal completion, including pending drains.
The range API checks offsets and bounds. It does not validate model layouts,
generations or leases. Consecutive reads coalesce only when both offsets
advance together within one member. The executor limits each batch to 1024
operations by default and flattens addresses only for legacy engines.

## Store Snapshots

`StoredResourceManifest` is the persistent resource base. The concrete
`StoredWeightManifest` adds revision, weight generation, tensor descriptors,
stored fragments, and its canonical digest. It contains no GPU address or
runtime allocation owner.

`MooncakeDistributedStore.begin_weight_snapshot()` returns a
`WeightStoreWriter` for one immutable snapshot. A framework adapter supplies
complete placement/binding inventories, resolves each `write_tensor()` call to
canonical fragment IDs, and provides allocation guards for Store I/O. After
every required fragment succeeds, `commit()` publishes the single
`StoredWeightManifest`.

### Public API Migration

This release removes the public `*_with_parallelism` API family and its helper
types `ParallelAxis`, `TensorParallelism`, and `ReadTarget`. This is a breaking
change for applications using the former multi-axis tensor API. Weight snapshot
writers now use the explicit lifecycle:

```python
writer = WeightStore(store).begin_weight_snapshot(descriptor, adapter)
writer.write_tensor(tensor_id, tensor)
manifest = writer.commit()
```

The snapshot writer stores manifest-managed payload fragments and publishes one
`StoredWeightManifest`; it does not produce an ordinary Store tensor object.
Weight snapshot readers use `WeightStore.load_manifest()`, `plan_load()`, and
`load()` with target placement and runtime binding manifests. The existing
single-axis TP APIs named `*_with_tp` remain separate compatibility APIs.

If `commit()` reports a manifest publication failure after the Store records
the commit decision, the writer stays open and preserves its uploaded payloads.
Retry `commit()` on the same writer to complete publication.

`WeightStore.load_manifest()` and `WeightStore.plan_load()` use the stored
manifest as the source of truth for restore. The target framework supplies the
placement, runtime binding, and allocation guards required by `get_into_ranges`.

## Module Responsibilities

- `types.py` defines tensor and logical-fragment contracts.
- `topology.py` defines parallel sizes and selected participants.
- `part.py` defines one participant's address-free contribution.
- `placement.py` assembles and identifies a complete global placement.
- `runtime.py` defines typed physical-binding input contracts for later phases.
- `validation.py` validates manifest-level geometry, coverage, aliases, and
  runtime-binding shape contracts.
- `_planner/contracts.py` computes N-D logical overlap regions and logical
  coverage.
- `_planner/binding.py`, `bound_contracts.py`, and `bound_validation.py` bind
  a logical plan to typed runtime snapshots and validate physical evidence.
- `planner.py` exposes both logical planning and runtime-binding APIs.
- `manifest.py` preserves the public import surface.
- `transfer_engine/` contains resource-neutral physical transfer batches,
  registration, completion, and pending-resource lifecycle management.
- `_te/` contains weight-specific N-D lowering plus source/target execution
  adapters; `te.py` preserves their public import surface.

## KV Cache Placement Model

`KVCachePlacementManifest` describes an address-free KV-cache placement over a
selected topology. Each participant contributes a `KVCachePlacementPart`, and
`KVCacheRuntimeBindingManifest` supplies operation-scoped live buffers. Runtime
bindings contain no lease or eviction state; the framework owns pinning and
lifetime. `KVCacheSnapshotDescriptor` independently describes model and token
semantics. Legacy logical planning permits omission for compatibility; the
Runtime-to-Runtime executor requires an explicit snapshot and operation ID.

A descriptor defaults to `components=(KEY, VALUE)`. Single-component resources
can declare `LATENT`, `CONV`, or `SSM`; their shard-unit width is `key_head_dim`
(`value_head_dim` remains the width of `VALUE`). Components share the descriptor's
layer set, dtype and ownership. Use separate resources for different dtypes or
shard axes, such as a BF16 convolution buffer and an FP32 recurrent state.
Existing K/V JSON and canonical identities remain unchanged.

For MLA, declare one global latent unit and explicit TP replicas, so the planner
chooses one source replica per target. For recurrent state, use `page_size=1`
and let the framework map request slots to rows. GDN convolution Q/K/V groups
must be separate resources because each group is independently TP-sharded.
`NHD_STRIDED` permits a row pitch larger than its contiguous head/dimension
payload; `nbytes` describes the physical span including gaps. Storage offsets
can select a group within a fused allocation. The ordinary `NHD` contract
continues to require dense rows. These are byte-copy layouts, not dtype
conversion, quantization, or arbitrary tensor transposition.

Overlap checks for equal row strides are independent of row capacity. Validation
is capped at 1,000,000 candidate-pair/expanded-interval work units per call;
mixed-stride layouts exceeding that budget fail before their rows are expanded.

Bindings with independent lifetimes must register regions with
`owner_id=binding.digest`. Validation and execution, including cached results,
require that claim to remain active on every region. Omitting `owner_id` retains
the legacy runtime-wide claim, which authorizes all matching local bindings until
released. Other owner IDs can pin memory but do not authorize binding execution.

The framework retains responsibility for token-page and state-slot mappings,
cache lifetime, coordinating all resources, and withholding request completion
until every required resource writer succeeds. Mooncake does not infer model
architecture or treat recurrent state as token-indexed KV.

For a recurrent-state operation, the snapshot's row interval identifies the
selected state slots in a framework-defined logical order, not all tokens of
the requests. Source and target must agree on that order and on the state
checkpoint; the framework supplies fingerprints that bind those semantics.
Physical slot IDs can differ: export resolved ranges mapping each logical row
to its local slot, or use `resolve_contiguous_runtime_binding` with an explicit
`first_token_offset` for a contiguous run of rows, including `NHD_STRIDED` views.
Only the selected payload bytes are copied; padding and other fused groups
remain untouched. One operation covers one resource, so a hybrid request with
K/V, convolution and recurrent state needs a framework-level completion barrier
across those resources.

These component and layout contracts apply to runtime-to-runtime transfers.
For ordinary Store objects, see [Gather restore](#gather-restore-from-an-ordinary-store-object).

The KV-cache implementation is split by responsibility:

- `snapshot.py` defines content identity;
- `topology.py`, `part.py`, and `placement.py` define logical placement;
- `runtime.py` and `binding.py` define and validate live buffer bindings;
- `planner.py` defines semantically validated logical and prepared plans;
- `resolved.py` and `transfer.py` validate and lower bounded resolved ranges;
- `executor.py` and `completion.py` execute TE writes and collect all participants;
- `runtime_serde.py` serializes resolved bindings, operations, and receipts;
- `serde.py`, `snapshot_serde.py`, and `plan_serde.py` define strict JSON
  boundaries.

KV planning is source/target-role agnostic. A placement may expose one or more
complete DP replicas, and each local-target plan selects exactly one source DP
replica. Callers may choose that source rank explicitly; otherwise the planner
maps target DP ranks round-robin over the source placement's available DP ranks.

`weight_placement_to_json` and `weight_placement_from_json` are the explicit
public JSON APIs. Their wire format contains only canonical fields, and
deserialization rejects alternate field names rather than translating
framework-specific input.

## Gather restore from an ordinary Store object

A writer can publish a logical KV page under one ordinary Store key. The
framework chooses the key and gathers its source ranks' bytes in the declared
extent order. The value contains a 40-byte prefix (magic, manifest length and
SHA-256 of the manifest), a JSON source manifest, padding to an 8-byte boundary,
and the concatenated payload. Separate K and V keys can use the same layout.

This is an alternative write path for deployments with ordinary Store put and
snapshot range reads. It trades writer-side assembly and a manifest in every
page for self-contained restore: a consumer can discover the layout from the
page alone after the writer exits. The writer publishes only after assembling
all contributions. RFC #4719 proposes independent per-rank Part writes, a
shared content-addressed manifest referenced by each page of that layout, and
visibility after every required Part completes. Its multipart dependency and
publication protocol are separate from this Gather API.
[Store KV reshard RFC](https://github.com/kvcache-ai/Mooncake/issues/4719) ·
[Multipart RFC](https://github.com/kvcache-ai/Mooncake/issues/4366)

### Describe, publish and restore

The adapters must agree on logical axis order, global shape, element width and
byte representation. Each `ByteSlice` maps a logical box to an extent, a byte
offset and byte strides. The source must cover the complete logical object.
The target may select just the portion owned by its rank.

For example, consider a logical tensor with rows `abcd` and `efgh`. Two source
ranks own two columns each, and export `abef` and `cdgh`. A target wants the
middle two columns in column-major order.

```python
from contextlib import ExitStack
import ctypes

from mooncake.reshard.kv_cache import (
    ByteSlice, GatherPageReader, ObjectGeometry, StoreReadTarget,
    encode_gather_object_header, plan_byte_ranges,
)

source = ObjectGeometry(
    shape=(2, 4), element_bytes=1, part_sizes=(4, 4),
    slices=(
        ByteSlice(origin=(0, 0), shape=(2, 2), offset=0, strides=(2, 1), extent=0),
        ByteSlice(origin=(0, 2), shape=(2, 2), offset=0, strides=(2, 1), extent=1),
    ),
)
target = ObjectGeometry(
    shape=(2, 4), element_bytes=1, part_sizes=(4,),
    slices=(ByteSlice(origin=(0, 1), shape=(2, 2), offset=0, strides=(1, 2)),),
)
# Optional: inspect the per-extent transfers before serialization.
ranges = plan_byte_ranges(source, target)
key = "example/columns/page-0"
value = encode_gather_object_header(source) + b"abef" + b"cdgh"
assert store.put(key, value) == 0  # store is an initialized Store client

slot = bytearray(4)
scratch = bytearray(GatherPageReader.scratch_bytes(1))
with ExitStack() as registrations:
    for buf in (slot, scratch):
        address = ctypes.addressof(ctypes.c_char.from_buffer(buf))
        if store.register_buffer(address, len(buf)) != 0:
            raise RuntimeError("buffer registration failed")
        registrations.callback(store.unregister_buffer, address)
    ptr = ctypes.addressof(ctypes.c_char.from_buffer(slot))
    binding = StoreReadTarget(target, ptr)
    reader = GatherPageReader(store, binding, scratch)
    assert reader.batch_get_into([key], [ptr], [len(slot)]) == [4]
    assert slot == b"bfcg"
```

Each `StoreReadTarget` covers exactly one registered extent. Each
`batch_get_into` call selects one binding; use separate calls for a target
spread across several registrations. Keep the target and writable scratch
registered through the synchronous call. `scratch_bytes(batch_pages)`
reserves room for the batch prefixes or a maximum-size manifest (1 MiB),
whichever is larger. A smaller caller-provided buffer is supported down to
the hard minimum of 4 KiB. Such a buffer, or a smaller transfer byte budget,
may require multiple reads for a cold manifest.

The reader looks up the page prefix in a snapshot, caches verified manifests
by fingerprint and range plans by fingerprint plus binding. It confirms each
page against its prefix and actual completed lengths, returning useful bytes
for each complete page and `-1` for the first incomplete page and the remaining
suffix. `GatherPageReader` understands the serialized page format. The Store
mechanism in `mooncake-store/include/gather_read.h` operates below the range API
and can optimize the physical transfer independently.

Gather reads are serial by default. To allow up to two concurrent batches
for a reader, pass `max_inflight_batches=2` when constructing it. The value
must be a positive integer.

```python
reader = GatherPageReader(store, binding, scratch, max_inflight_batches=2)
```

Parallel reads require distinct keys, at least
32 pages and a previous read on the same binding averaging at least 64 ranges
per completed page. Each worker needs at least 8 pages and 4 KiB of the
existing registered scratch. Workers use independent snapshots and share
the bounded plan and manifest caches. The operation and byte budgets apply
to each Store call. Use a backend that supports concurrent snapshot reads
into separate regions of a registered buffer.

Only consume the confirmed prefix. A later worker may have written to slots
after the first incomplete page. The synchronous call drains submitted work
before returning. Call `reader.close()` before unregistering buffers to
release the worker pool.

### Migration from PR #4762

This is a breaking change for the Store-specific exports from
`mooncake.reshard.kv_cache`. Runtime-to-runtime APIs keep their existing
interfaces.

| Previous Store API | Migration |
|---|---|
| `KVCacheStoreFormat`, `KVCacheStoreShard`, `KVCacheStoreFragment`, `KVCacheStoreLayout`, `KVCacheStoreManifest` | Supply the axis convention in the adapter and express the source with `ByteSlice` and `ObjectGeometry`. |
| `KVCacheStoreRuntimeBinding` | Use `StoreReadTarget` with the target geometry and registered base address. |
| `KVCacheStoreLoadPlan`, `KVCacheStoreLoadRange`, `plan_kv_cache_store_load` | Inspect `plan_byte_ranges()` or restore directly with `GatherPageReader.batch_get_into()`. |
| `KVCacheStoreUploadPlan`, `plan_kv_cache_store_upload`, `KVCacheStorePlanningLimits` | The framework assembles and publishes the page; `plan_byte_ranges(max_ranges=...)` and the reader's batch budgets bound read planning and submission. |
| `kv_cache_store_layout_to_json`, `kv_cache_store_layout_from_json`, `kv_cache_store_manifest_to_json`, `kv_cache_store_manifest_from_json` | Use `encode_geometry` / `decode_geometry` for standalone geometry and `encode_gather_object_header` for a Gather value. Use distinct keys when migrating existing caches to the new wire format. |

## Weight reshard CPU overhead

Weight planning and execution use call-local fragment indexes and membership
sets to avoid repeated linear scans. Indexed lookups retain full fragment
equality checks. Operation views share construction-time accumulators instead
of repeatedly hashing executor keys containing long fragment tuples.

Within one bind call, executor construction reuses runtime binding attestations
created for the exact same placement and binding objects. This reuse does not
cache validation across calls or extend allocation lifetimes. Canonical rank
encoding retains the existing identity fields and serialized representation.

Segment iteration advances N-dimensional offsets incrementally, with a direct
range iterator for eligible one-dimensional regions. Batch lowering constructs
bounded innermost runs for eligible canonical regions, advancing prefixes lazily
and accumulating short runs within one operation up to the configured batch
size. It preserves segment order and keeps different operations' allocation
ranges separate. Custom region subclasses and unsupported stride
or loop shapes continue through the segment iterator. Segment-budget rejection
still occurs before a batch is produced; batching does not raise the budget.

These implementation choices reduce Python bookkeeping while preserving
coverage, bounds, canonical identities, and allocation lifetime contracts.
Integer geometry normalization reuses exact immutable tuples only after checking
every element and its minimum value. Lists and other supported sequences retain
their existing normalization and validation behavior; no metadata is cached
across bindings or generations.
Strict geometry iteration uses the native `zip(strict=True)` implementation on
Python 3.10 and newer, including its iterator construction and error semantics;
the compatibility implementation remains available for older runtimes.
End-to-end startup also includes framework initialization, model allocation,
transport, and serving readiness; it must be measured separately from these
CPU paths.

Run the reshard tests from the repository root:

```bash
PYTHONPATH=mooncake-reshard/python \
python3 -m pytest -q mooncake-reshard/tests

npx --yes pyright --project mooncake-reshard/pyrightconfig.json
```
