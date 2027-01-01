# Store-P2P Architecture

Store-P2P is an optional C++ key-value cache backend for Mooncake Store.
Applications can reuse cached objects locally, read and write across nodes,
and store data in DRAM and SSD tiers. The Master tracks cluster membership
and maintains the global routing table. Each node manages its own storage
and exchanges data directly with peers through the Transfer Engine (TE).

For the Go service that distributes files such as checkpoints, see
[P2P Store](../../p2p-store.md). `P2PHANDSHAKE` selects how the Transfer
Engine exchanges metadata and does not select a Store backend.

## 1. Design Goals

- **Autonomous storage nodes.** Each node maintains its local index, allocates
  blocks, protects them while in use, and reclaims them. The Master handles
  routing and write placement without tracking each block's physical address
  or allocation state. Each new node manages the capacity it contributes.
  This reduces the Master's space management workload and lets the cluster
  scale by adding or removing storage nodes.
- **Pluggable storage tiers.** DataManager provides common interfaces for
  storage media and lets tiering policies subscribe to storage events.
  Storage implementations and policies can evolve independently. Each node
  can configure its tiers to suit its hardware and access patterns.

## 2. Core Components

A Store-P2P cluster consists of a Master and a set of Real Clients. Each Real
Client can act as both a requester and a storage node. Applications can
embed a Real Client or use a Dummy Client to connect to a shared Real Client
service on the same host.

![On each node, several Dummy Clients share a Real Client. The Master maintains membership and routes. Each Real Client manages local storage through DataManager, coordinates requests over peer RPC, and transfers data directly to its peers through TE.](architecture.svg)

*Figure 1. Store-P2P components and communication paths. In this deployment, inference processes on each node share one Real Client.*

| Component | Responsibility |
| --- | --- |
| Master | Tracks nodes, segments, and replica locations. Returns read routes and candidates for writes. |
| Real Client | Handles local and peer requests. Registers with the Master, sends heartbeats, and reports replica locations. |
| Dummy Client | Forwards application requests to a Real Client on the same host so that processes can share cache and transfer resources. |
| DataManager | Manages the Real Client's local index and storage pools. Allocates, protects, migrates, and reclaims blocks. |
| Peer RPC | Carries read and write requests, buffer descriptors, and operation results between Real Clients. |
| Transfer Engine | Moves object data between nodes. |

**Control plane.** The Master identifies candidate nodes for reads and writes.
The requester contacts a candidate over peer RPC. The storage node checks
whether it can serve the replica or allocate space for the write.

**Data plane.** Processes connected to the same Real Client share a local
index and storage pools. A local hit requires no Master lookup. For a remote
operation, TE transfers data directly between buffers on the two nodes,
bypassing the Master.

## 3. Metadata and Routing

**The Master maps a key to a node and segment. DataManager maps the key to
a local block.** A segment ID is unique only within its node. The Master
therefore identifies each replica location by the pair of client and segment
IDs. Moving a block within a segment leaves the global route unchanged.

| Metadata | What the Master tracks | Role in routing |
| --- | --- | --- |
| Client | Client ID, peer RPC endpoint, health, and service state | Identifies eligible nodes and how to reach them. |
| Segment | Owner, segment ID, medium, capacity, usage, priority, and tags | Describes a logical storage tier for policy filtering and placement. |
| Route | Object size and one or more `(Client ID, Segment ID)` pairs | Identifies the nodes and segments that hold replicas of the object. |

**Read routing.** The Master filters published replica locations by node
health, service readiness, and read policy. If several segments on one node
qualify, the Master returns only the highest-priority segment for that node,
along with the peer endpoint and object size.

**Write placement.** The Master selects candidate nodes based on the key's
existing owners, the write policy, and each node's reported free capacity.
The target node chooses a tier and allocates space. Concurrent writes can
consume space after the last capacity report, so placement does not guarantee
allocation.

**Replica locations and owners.** Each node that holds a replica counts as
one owner. By default, the Master allows one owner per key. If that node
holds a copy in DRAM and another on SSD, the route lists two locations for
the same owner. Raising the limit allows more owners but does not create
additional replicas.

## 4. Reads, Writes, and Transfers

**Writes.** Under the default policy, a Real Client writes locally when
utilization of eligible local storage is below the write threshold. Otherwise,
it asks the Master for candidates, which can include the requesting node.
The target commits the block locally and, by default, publishes the replica
location asynchronously.

**Reads.** A Real Client checks its local index first. On a local miss, an
online client uses a read route to contact an owner. A remote read fills the
requester's buffer without automatically adding a replica to its cache.

![A commits K locally and publishes its location asynchronously. After a local miss, B asks the Master for a route to K and sends a read request to A. A writes the data into B's buffer through TE.](read-path.svg)

*Figure 2. A local write and a remote read of key `K`. In reverse mode, B requests the read and A initiates the transfer.*

Peer RPC provides two APIs for remote transfers. Applications use the
same read and write calls in either mode.

- **Reverse (default).** The requester sends the key and buffer descriptors
  to the storage node in an RPC. The storage node initiates the TE transfer
  and returns the result in the same RPC.
- **Forward.** The requester obtains a remote buffer descriptor over RPC
  and initiates the TE transfer.
  - **Read.** The requester calls `pin_key` to pin the source block, then
    issues a TE `READ`. On success, the storage node releases the pin when
    the lease expires. If the transfer fails, the requester attempts to
    release the pin early with `unpin_key`.
  - **Write.** The requester calls `pre_write` to reserve space, then issues
    a TE `WRITE`. It calls `write_commit` on success or attempts to cancel
    the reservation with `write_revoke` if the transfer fails.

## 5. Event-Driven, Pluggable Storage Tiers

DataManager organizes local storage into logical tiers. Each tier has its
own access priority, block index, and storage pool. The Real Client registers
each tier with the Master as a segment. A DRAM pool can span several memory
regions, and an SSD pool can span multiple devices or files. The pool manages
the physical layout. The Master and peers identify replica locations by
node and segment.

![DRAM and SSD tiers publish events to EventCenter. The offload policy subscribes to commits and the promotion policy subscribes to accesses. When their conditions are met, the policies submit work to MigrationEngine to copy blocks between tiers.](tiered-storage.svg)

*Figure 3. Event delivery, policy decisions, and data movement between DRAM and SSD tiers.*

**Events separate policy decisions from migration.** Tiers publish events
when a block is committed or accessed. EventCenter delivers the events to
subscribers. Policies decide when to move data, which blocks to move, and
where to place them. MigrationEngine copies blocks between tiers and updates
local indexes.

When a tier runs low on space, the offload policy selects cold blocks to
move to the next slower tier. The promotion policy uses a key's read
frequency and the space available in the next faster tier to decide whether
to copy a hot block there. By default, promotion preserves the replica on the
slower tier. The Real Client reports changes in replica locations to the
Master.

DataManager exposes separate interfaces for policies and storage media.

- **Tiering policies.** A new policy subscribes to events through
  `EventConsumer` and can reuse existing storage pools and the migration
  engine.
- **Storage media.** A new storage backend implements `BlockPool` to allocate
  and reclaim space and provides a `Copier` implementation if needed. It can
  reuse existing block indexes, event delivery, and migration scheduling.

## 6. Node Lifecycle and Elastic Scaling

Each Real Client registers as a cluster member and reports its capacity.
The Master uses heartbeats and the service state reported by each node to
select candidates for reads and writes. A Real Client manages its own service
state and can continue to serve local requests if it loses contact with the
Master.

![The Master excludes disconnected nodes from routing and removes their records when it declares them failed. A Real Client enters local-only mode on explicit deregistration. After prolonged loss of connectivity, it can enter degraded mode and retry the connection in the background.](node-lifecycle.svg)

*Figure 4. Cluster membership at the Master and service state at a Real Client. Each side detects connectivity changes independently, so transitions can occur at different times.*

- **Scale out.** A new node can accept writes once it registers its segments
  and comes online. Adding a node does not automatically move existing
  objects to it.
- **Scale in.** When a node deregisters, the Master removes its segments
  and replica locations. If the departing node held the only replica of a
  key, other nodes can no longer read that key through cluster routing.

## 7. Consistency and Recovery

### Route Consistency

Global routes are eventually consistent. A write can complete before the
Master receives the location update. A route can also remain visible after
the owner evicts a replica. The owner checks its local index when a peer
requests the key and protects the block during the transfer.

- **Local visibility** begins when the owner commits the block to its index.
- **Route visibility** requires a published location. The owner and segment
  must also meet the read policy and availability requirements.
- **Remote reads succeed** once the owner confirms that the replica is valid
  and the transfer completes.

### Metadata Recovery

**Standalone mode.** A single Master receives metadata directly from Real
Clients. They register their nodes and segments, report service state and
storage usage in heartbeats, and publish or withdraw replica locations.
After a Master restart, the clients reconnect, register again, scan their
local indexes, and republish the locations of replicas they still hold.
The Master rebuilds the routing table as these reports arrive.

**High availability.** The primary Master serves cluster requests, and
standby Masters maintain copies of the metadata. In a deployment that uses
Redis for both leader election and the operation log (OpLog), the primary
records node registrations, segment changes, and route updates in Redis,
including both published and withdrawn locations. Each standby periodically
fetches new entries and replays them in order. When needed, a standby
restores a snapshot before resuming replay.

If the primary fails, eligible standbys participate in an election once the
primary's lease expires. The elected standby catches up on the log and
restores metadata before serving requests as the new primary. Clients discover
the new primary through Redis and register their nodes and segments again as
needed. With Redis discovery, clients skip per-key publication when they
rejoin, so existing routes depend on the metadata replicated to the standby.

In either mode, some routes may still be missing when the Master resumes
service. Clients may still be reporting locations, or an update may never
have reached the standby. Both mechanisms recover metadata. If a storage node
loses the only copy of an object, restoring its route cannot recover the data.

## 8. Related Design Documents

- **[Master and Routing](master-and-routing.md)** — membership, placement policies, and route updates
- **[Client](client/index.md)** — interprocess communication, peer RPC, and the forward and
  reverse transfer APIs
- **[DataManager](client/data-manager.md)** — tiered storage, block lifetimes, and migration policies

:::{toctree}
:maxdepth: 1
:hidden:

Master and Routing <master-and-routing>
Client <client/index>
:::
