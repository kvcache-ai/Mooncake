# Store-P2P Client

A Real Client can both initiate requests and serve as a storage node. Suppose
an application on node B reads a key `K` held by node A. B locates A and
prepares a destination buffer. A finds the source block and protects it
during the transfer. In the default reverse mode, A writes the value directly
into B's buffer.

## 1. Client Architecture and Responsibilities

The Real Client handles requests through `P2PClientService`. This service
owns the local **[DataManager](data-manager.md)**, which manages block
indexes, storage pools, and data blocks. On A, both a local read of `K`
and a read of `K` requested by B use the same DataManager to find the
replica.

![Applications can call an embedded Real Client or connect to a Real Client on the same host through a Dummy Client. Local requests and incoming peer RPCs share the DataManager owned by P2PClientService. The Real Client exchanges routing information with the Master and transfers data directly to peers.](client-architecture.svg)

*Figure 1. Inside a Real Client. Both application entry points use the same request handling logic. PeerClient sends requests to peers, and ClientRpcService handles incoming peer requests.*

**As a requester**, the service decides whether to handle the operation
locally or ask the Master for candidate nodes. For remote operations,
`PeerClient` sends the key, buffer descriptors, or operation IDs to the
selected node over peer RPC.

**As a storage node**, the Real Client receives peer requests through
`ClientRpcService`. The handler calls the local DataManager to find and
protect a source block or reserve space for a new replica. The Transfer
Engine (TE) moves object data directly between buffers on the two nodes.

DataManager notifies its service when replica locations change. While
online, the service publishes or withdraws these locations at the Master.
The Master tracks nodes and segments. Each node manages the memory addresses
and file offsets of its own blocks.

## 2. Real and Dummy Clients

### 2.1 Deployment and Resource Sharing

An application can embed a Real Client and call its read and write interfaces
directly. Inference processes on the same host can share a cache by running
one Real Client service. Each process connects to the service through a
Dummy Client over local RPC.

For example, two inference processes share the Real Client on A. Once A
commits a write of `K` from one process, the other can read it locally
without waiting for the Master to receive the location update. The processes
also share the Real Client's connection to the Master and its TE resources.
The Master sees one storage node.

### 2.2 Interprocess Communication and Shared Memory

The Dummy Client interface determines how object data crosses the process
boundary on the local host.

| Dummy Client calls | What the local RPC carries | How the Real Client handles the value |
| --- | --- | --- |
| `put`, `get` | The value in the write request or read response | Copies the incoming value into a write buffer or copies the value from a read buffer into the RPC response. |
| `put_from`, `get_into` | The key, buffer address, and length in the request, and the result in the response | Reads the source bytes from registered shared memory or fills the destination buffer there directly. |

The same shared memory region can have different virtual addresses in the
two processes. During registration, the Dummy Client sends a file descriptor,
base address, and length over a Unix domain socket. The Real Client maps
the region into its own address space, registers it with TE, and records
the mapping under the Dummy Client's ID.

For `get_into`, the Real Client first checks that the entire destination
range lies within a region registered by that Dummy Client. It then uses the
offset within the region to translate the address into its own address
space. A peer writing the result uses the Real Client's TE endpoint and the
translated address.

### 2.3 Service States, Degradation, and Reconnection

After initializing local storage and transfer resources, the Real Client
can start in local-only mode or connect to the Master and register the node
and its segments. The service state determines how the Real Client handles
requests from local applications.

| State | Read and write paths | Interaction with the Master |
| --- | --- | --- |
| `LOCAL_ONLY` | Local reads and writes only. A local miss ends the lookup. | Pauses heartbeats and waits for explicit registration. |
| `ONLINE` | Can serve requests locally or look up routes and contact peers. | Sends periodic heartbeats with service state and usage for each segment. |
| `DEGRADED` | Local reads and writes remain available. A local miss ends the lookup. | Suspends location updates and keeps trying to reconnect and register again. |

Explicit deregistration puts the Real Client in `LOCAL_ONLY`. If the
initial connection or registration fails after local resources are ready,
the Real Client can start in `DEGRADED`. An online client also enters
`DEGRADED` when consecutive heartbeat failures reach the configured threshold.
If the Master reports a missing node or segment, the Real Client pauses
location updates and attempts to register again.

**A node can come back online before its routes are complete.** Suppose A
writes `K` while degraded. A returns to `ONLINE` once registration succeeds.
With a direct Master address or etcd discovery, a background task then
scans local replicas and attempts to republish their locations. With Redis
discovery, rejoining restores only the node and segment registrations.
Rejoining alone cannot restore a missing route for `K`.

### 2.4 Shutdown and Resource Release

When the Real Client closes, it prevents new calls from acquiring the
service instance. The service enters `STOPPING`, stops heartbeats, waits for
accepted local requests to finish, and stops location notifications.
The Real Client keeps Dummy Client connections and shared memory mappings
alive during this time.

A peer may still be transferring data to or from a block whose address it
obtained for a forward transfer. The peer RPC service stops admitting new
operations while allowing peers to commit or revoke pending writes and to
unpin source blocks. Once in-flight operations and their cleanup finish,
DataManager stops local I/O, event delivery, and migration tasks. After the
service enters `STOPPED`, the Real Client shuts down the RPC service for
Dummy Clients and releases the shared memory mappings.

## 3. Read and Write Paths

Consider two online nodes. A writes the new key `K` with the four-byte
value `moon` to its local DRAM tier S1. A then reads `K` locally, and an
application on B reads the same key through the Dummy Client's `get_into`
interface.

**The remote paths in Figures 2 and 3 use reverse mode, the default.**
B initiates the application request. A initiates the TE transfer while
handling the peer RPC. Blue arrows show control operations, and green
arrows show the direction of the object bytes.

### 3.1 Writes and Replica Location Updates

**Write placement.** Under the default policy, the Real Client checks
utilization across the highest-priority eligible local tiers. If utilization
is below the local write threshold, the Real Client writes locally.
Otherwise, it asks the Master for candidates, which can include the
requesting node. The requester tries candidates in turn. A successful write
needs only one of them.

![A commits the replica locally and attempts to enqueue the location update before returning the write result. In the remote case, A issues a TE READ within the peer RPC to pull the value from B. A separate background worker sends batches of location updates to the Master.](write-path.svg)

*Figure 2. A local write on A and a remote write from B to A in reverse mode. In either case, A commits the replica and tries to enqueue the location update. The write response does not wait for the Master to acknowledge the update.*

**A writes locally.** A's DataManager allocates a writable block in a fast
tier that TE can address, copies `moon` into it, and inserts the completed
block into the tier's index. Other requests on A can now read `K`. A
attempts to enqueue the location update and returns success to the
application. If the fast tier fills up, DataManager can reclaim space in
that tier. Ordinary writes do not automatically fall back to SSD.

**B writes to A in reverse mode.** B selects A from the candidates
returned by the Master and calls `write_remote_data` on A. All three steps
take place within this single peer RPC.

1. B supplies `K` and the TE endpoint, address, and length of its source
   buffer. A's DataManager allocates a local destination block.
2. A issues a TE `READ` to pull `moon` from B's source buffer. **A initiates
   the read, and the four bytes flow from B to A.** TE writes the bytes
   directly into A's block. The RPC message carries only the information
   needed to perform the transfer.
3. Once the transfer completes, A commits the local replica, attempts to
   enqueue the location update, and returns success and the segment ID to
   B in the RPC response. If the transfer fails, A returns an error and
   keeps the incomplete block out of the readable index.

**Background reporting.** In the default asynchronous mode, a background
worker on A takes a batch of location updates from the queue. For
`K`, it reports the node, segment, and object size to the Master. The report can
reach the Master before or after the write response reaches the caller.
Other nodes may still be unable to locate `K` immediately after `put`
returns success.

If the queue is full, the writing thread waits for space up to the enqueue
timeout. If the wait times out, DataManager logs a warning. The committed
write still returns success.

If the sender exhausts its retries without delivering the batch, A keeps
the local replica. If the Master receives the batch but explicitly rejects an
individual publication, A tries to remove that replica unless the location
already exists. A repeated write to an existing key can also return
success as an idempotent operation. Success alone does not imply that the
old value was overwritten.

### 3.2 Local Hits and Remote Reads

**Local hit on A.** The Real Client asks DataManager to look up `K` in
tier priority order. DataManager acquires a read snapshot of the committed
block, records the access, and copies the value into the destination buffer.
The local copy can also use TE. This path requires no Master lookup or
peer communication.

![A uses a local snapshot to read K. On B, the Dummy Client calls get_into. After a local miss, B looks up the route at the Master and contacts A. A holds a snapshot and issues a TE WRITE to transfer four bytes into B's shared buffer.](read-path.svg)

*Figure 3. A local hit on A and a remote read from B in reverse mode. A issues a TE `WRITE` while handling the read RPC. Bytes flow from A to B's shared buffer. The local RPC returns the byte count to B's Dummy Client.*

**B reads from A in reverse mode.** Assume A has published the location
of `K` and B has no cached route for it. The Dummy Client on B supplies a
registered buffer with room for at least four bytes.

1. B validates and translates the shared memory address and calls its
   local DataManager. Only a local miss (`OBJECT_NOT_FOUND`) leads to a
   remote lookup. If the replica exists locally but the buffer is too small,
   B returns an error immediately.
2. B checks its route cache if enabled. By default, B queries the Master
   directly for `K` and receives A's peer RPC endpoint, segment ID, and
   object size. B checks the destination capacity against the object size
   and sends `K` and the destination buffer descriptor to A in a
   `read_remote_data` RPC.
3. A's `ClientRpcService` calls its local DataManager to look up `K` again
   and acquire a snapshot. A issues a TE `WRITE` to place `moon` in B's
   shared buffer, waits for completion, and returns the result in the same
   RPC.
4. B's Real Client returns a byte count of 4 to the Dummy Client. The
   application uses the value directly from the buffer. **B's local index
   still has no entry for `K`.** A subsequent read may need another remote
   transfer.

The segment ID returned by the Master identifies the published location.
When the reverse read reaches A, DataManager looks up the highest-priority
local replica currently available for the key. A can therefore still serve
the read if `K` has moved to another tier on A. If A no longer holds a
replica, it can ask the Master to correct the stale route. B can try other
eligible candidates.

**Batch requests.** A batch read checks each key locally, then looks up
routes for the missing keys together. Batch reads and writes return a
result for each key in input order and allow partial success.

### 3.3 Forward and Reverse Transfers

The transfer mode determines **which node initiates the TE operation**.
With B as the requester and A as the storage node, the bytes for a given
application operation flow in the same direction in both modes.

| Application operation | Reverse (default), initiated by A | Forward, initiated by B | Data flow |
| --- | --- | --- | --- |
| B reads `K` | A issues a `WRITE` into B's destination buffer. | B issues a `READ` from A's source block. | A → B |
| B writes `K` | A issues a `READ` from B's source buffer. | B issues a `WRITE` into A's reserved block. | B → A |

In reverse mode, A prepares the resources, waits for the transfer, and
returns the result within a single peer RPC. In forward mode, A first gives
B a block address. B then initiates the TE operation. To keep the address
valid across RPCs, A's DataManager uses `LeaseManager` to track read and
write leases. A background thread periodically scans for expired leases.

- **Forward read.** B calls `pin_key`. A pins the source block under a read
  lease and returns the address and read operation ID. B issues a TE
  `READ`. **After a successful read, B sends no further notification to A.**
  When the lease expires, A's background thread removes the pin record and
  releases its snapshot reference. A replica still in the index remains
  readable. If the transfer fails, B tries to release the pin early with
  `unpin_key`.
- **Forward write.** B calls `pre_write`. A reserves a destination block,
  creates a write lease, and returns the address and write operation ID.
  After the TE `WRITE` completes, **B must call `write_commit` before the
  lease expires** so that A can commit the replica. If the transfer fails,
  B tries to cancel the reservation with `write_revoke`. If the write
  remains pending when the lease expires, A's background thread removes the
  pending write record and reclaims the block.

Forward reads currently support a single destination buffer, and forward
writes support a single source slice. Remote writes in both modes require
a destination block that TE can address directly.

(store-p2p-client-data-manager)=
## 4. DataManager

DataManager manages one Real Client's local cache. This section follows
`K` through writes, reads, tier changes, and reclamation. For details on
victim ordering, migration batching and retries, and resource release
during shutdown, see the [DataManager design](data-manager.md).

### 4.1 Responsibilities and Components

`P2PClientService` owns the node's DataManager. Whether an application on A
reads `K` or B requests `K` from A over peer RPC, A uses the same DataManager
to find a replica, protect the block while it is in use, and deliver the
value to the requester's buffer.

![Local and peer requests use A's DataManager. Each tier has its own index and pool. The tiers share key registration, I/O protection, copy and transfer services, and tiering policies.](data-manager-overview.svg)

*Figure 4. Local storage on A. The default configuration has a single DRAM tier. This example adds an SSD tier S2 and gives the DRAM tier S1 higher access priority.*

- **Per-tier storage and replica management.** Each `TilerManager` manages
  one logical tier. Its `BlockIndex` records the readable replicas, and its
  `BlockPool` allocates and reclaims space for blocks. One pool can manage
  several memory regions or SSD files. The Real Client registers each logical
  tier with the Master as a segment.
- **Shared key registration and I/O protection.** `BlockRegistry` provides
  a common registration ID for replicas of the same object across tiers.
  DataManager protects blocks during reads and writes and coordinates local
  copies and TE transfers.
- **Tiering policies and execution.** `EventCenter` delivers storage events
  to policies. The policies decide which blocks to move. `MigrationEngine`
  copies blocks across tiers and updates the indexes. If an allocation
  runs out of space, `EvictEngine` can reclaim space directly in that tier.

### 4.2 Reading, Writing, and Releasing Blocks

**Write.** When A first writes `K`, DataManager allocates a memory block
from S1's pool, writes `moon` into it, and inserts the completed block into
S1's index. Local readers can now find `K`. The Real Client attempts to
enqueue the location update for a background worker to send to the Master.

**Read.** DataManager uses the registration ID for `K` to search tiers in
priority order. It uses the memory block on a hit in S1 and checks S2 on
a miss. Once it finds a replica, DataManager takes a read snapshot that
holds a reference to the source block. A local read copies the value into
a local buffer. For the reverse read shown in Figure 3, A issues a TE
`WRITE` into B's buffer.

**Delete.** Suppose A has already acquired a snapshot and is transferring
`moon` to B. Another request removes `K` from S1's index. New reads can no
longer find the block in S1, but A can finish the transfer using its
snapshot. **The pool can reuse the space only after the last reference
to the block is released.**

### 4.3 Event-Driven Tiering

Why might writing a new key `J` to A's DRAM tier S1 cause a different
key `K` to move to SSD? **A tier reports what happened through an event.
The policy that subscribes to the event decides whether to move data and
which block to move.**

**Publication and subscription.** During initialization, DataManager
registers two tiering policies with `EventCenter` through the
`EventConsumer` interface. The offload policy subscribes to commit events
(`COMMIT`), and the promotion policy subscribes to access events
(`ACCESS`). Each tier's `TilerManager` publishes events. `EventCenter`
dispatches them to subscribers. This keeps the logic for selecting blocks
in the policies, independent of the storage tiers.

![After S1 commits J, EventCenter delivers the commit event to the offload policy, which can select a cold key K from the tier. A later access to K in S2 triggers a promotion check. Policies submit background tasks to MigrationEngine when their conditions are met.](data-manager-tiering.svg)

*Figure 5. Two tiering decisions for `K`. The write of `J` triggers the check on the left. A later read of `K` triggers the check on the right.*

- **A commit triggers a check of the whole tier.** S1 publishes a commit
  event after adding `J` to its index. The offload policy first checks S1's
  utilization. If it has reached the high watermark, the policy selects a
  cold block from S1's index. It might choose `K` if nobody has read it
  recently. Periodic maintenance can also trigger an offload check directly,
  even without a new commit.
- **An access triggers a check of the key that was read.** After `K` moves
  to S2, B reads it again in reverse mode. A updates the read heat of `K`,
  and S2 publishes an access event. The promotion policy checks whether
  the read heat of `K` has reached the threshold. A can serve this read
  through a temporary DRAM block without waiting for promotion. The
  temporary block never enters S1's index.

**From event to task.** After selecting a candidate block, the policy
checks available space in the destination tier, existing replicas, and
in-flight work. Only after these checks pass does it submit a background
task to `MigrationEngine`. Offload makes the replica in S2 readable before
removing the replica from S1. Promotion adds a replica to S1 and keeps
the replica in S2.

Local storage events and location updates to the Master serve different
purposes. Reading `K` can produce an access event. The Real Client reports a new
location in S1 only after promotion adds the replica to S1's index. It uses
the reporting path described in Section 3.1.

**Reclamation runs independently.** If the pool runs out of space during
allocation and the tier's policy allows eviction, DataManager can call
`EvictEngine` to reclaim space in that tier without waiting for offload.
Evicting the only replica removes the object from the cache.

:::{toctree}
:maxdepth: 1
:hidden:

DataManager <data-manager>
:::
