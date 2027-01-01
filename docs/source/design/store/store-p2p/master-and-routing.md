# Store-P2P Master and Routing

The Master tracks cluster membership and maintains the global routing table.
A Real Client requests a **read route** to find a node and segment that can
serve a replica, or a **write route** to find candidate nodes for a write.
The requester contacts the target node directly. Object data bypasses the
Master.

## 1. Master Architecture and Metadata

The Master tracks node status separately from replica locations and combines
them at query time. When a node disconnects, the Master updates a single
membership record to exclude that node from read and write routes. The
routing table entries for individual keys stay intact.

- The **client manager** records each Real Client's peer RPC endpoint, health,
  and service state by client ID. Each segment represents a logical storage
  tier on that node. The Master tracks the medium, capacity, usage, priority,
  and tags of each segment.
- The **routing table** maps each key to its object size and replica locations.
  Segment IDs are unique only within a node, so the Master identifies each
  location by the pair `(Client ID, Segment ID)`. The node manages the physical
  addresses of blocks within the segment.

![The client manager indexes members by client ID. The Master combines member records with published locations to select read and write candidates. K is on A's S1 and S2. J is on B's S1.](master-routing.svg)

*Figure 1. Master components and metadata. A and B both use ID S1, but `(A, S1)` and `(B, S1)` identify different segments.*

In Figure 1, A holds one copy of `K` in DRAM and another on SSD. The key has
**two locations and one owner**. By default, the Master allows one owner per
key. Raising the limit allows other nodes to publish locations for the same
key. It does not automatically create replicas.

The routing table is sharded by key. Each shard maintains a reverse
index from locations to keys. When A unmounts S1, the Master uses these
indexes to find the affected keys and remove `(A, S1)` from their routes.
`K` still has a replica at `(A, S2)`, and `J` remains at `(B, S1)`.

## 2. Client Management and Node Health

### Cluster Membership

The Master keeps one membership record per Real Client. When several Dummy
Clients share the Real Client on node A in Figure 1, they send heartbeats
to A. The Real Client registers with the Master under its own client ID and
periodically reports its state.

**Registration and segments.** The client manager (`P2PClientManager`)
indexes membership records by client ID. Node A registers its peer RPC
endpoint and segments S1 and S2. Once online, A can mount or unmount
individual segments. The Master learns which keys each segment holds
when A publishes replica locations.

**Heartbeats and re-registration.** Each Real Client reports its service
state and per-segment usage in heartbeats. The Master replies with the
node's health status. If the client ID is unknown, the Master returns
`UNDEFINED` and the Real Client registers again. A Real Client also
re-registers if the Master reports a missing segment during a usage update.
In that case, the Master keeps the existing membership record and routes
and attempts to mount the missing segment.

### Health and Routing Eligibility

**The Master determines node health. Each Real Client reports its own
service state.** The client manager periodically checks how much time has
elapsed since each member's last heartbeat. A new member starts with health
status `HEALTH` and service state `INITIALIZING`. Only nodes with both
`HEALTH` and `ONLINE` qualify for read and write routes.

![The Master measures both timeouts from the last heartbeat. A disconnected node can recover before the Master declares it failed. A health check can also move a node directly from HEALTH to CRASHED if the failure timeout has elapsed.](master-node-health.svg)

*Figure 2. Node health state machine at the Master. The Master measures both timeouts from the last heartbeat. Until the first heartbeat arrives, it measures them from registration.*

**Disconnection and recovery.** When a node enters `DISCONNECTION`, the
Master temporarily excludes it from read and write routes but retains its
membership record and replica locations. If heartbeats resume and the node
reports `ONLINE` before the Master declares it failed, its existing locations
can qualify for reads again.

**Deregistration and failure.** When a node deregisters or the Master
declares it failed (`CRASHED`), the Master removes its membership record,
unmounts its segments, and clears the replica locations on those segments.
Locations on other nodes remain intact. A late heartbeat cannot restore a
removed membership record.

## 3. Read Routing

The Master considers only healthy, online owners and verifies that each
replica's segment is still mounted. The read policy can exclude segments
with specified tags and set a minimum priority (default 0). The Master
returns **at most one location per node**, choosing the highest-priority
eligible segment on that node.

Consider `K` in Figure 1. A is healthy and online. S1 has priority 10 and
S2 has priority 5.

| Read policy | Result for `K` |
| --- | --- |
| Both segments qualify. | S1 on A |
| S1 has an excluded tag and S2 still qualifies. | S2 on A |
| The minimum priority is 11, excluding both segments. | `REPLICA_IS_NOT_READY` |

By default, the Master returns all eligible owners. If the request limits
the number of candidates, the Master keeps those with the highest segment
priorities. Each read route includes the client ID, peer RPC endpoint,
segment ID, and object size.

For a single-key lookup, `OBJECT_NOT_FOUND` means the routing table has no
entry for the key. `REPLICA_IS_NOT_READY` means the entry exists but no
location qualifies. An owner may be disconnected, or the read policy may
exclude all of its segments.

## 4. Write Routing

The Master counts distinct owners across the key's published locations.
If the key has reached its owner limit, the Master returns
`REPLICA_NUM_EXCEEDED`. Otherwise, it excludes existing owners and selects
candidates from the remaining healthy, online nodes. The requester itself
can be a candidate.

**Capacity.** The Master filters segments by tag and minimum priority and
estimates free space from the latest usage reports. By default, it counts
only the highest-priority segments among those that qualify on each node.
The policy can also include all eligible segments. The Master skips nodes
with less free space than the object requires. If no candidates qualify,
it returns `NO_AVAILABLE_CANDIDATE`.

**Candidate selection.** The write policy determines the order in which
the Master visits nodes. By default, the Master visits nodes in random order
and can stop as soon as it finds two eligible candidates.

| Strategy | Node traversal order |
| --- | --- |
| `RANDOM` | Random order. |
| `ORDERED` | The client manager's iteration order, which can vary. |
| `CAPACITY_PRIORITY` | Most free space first, counting all segments on each node. |

The write policy controls the relative weights of local and remote nodes.
The Master skips nodes with zero weight. `RANDOM` preserves the shuffled
order. The other two strategies rank the candidates by the fraction of
eligible capacity that is free, adjusted by the local or remote weight.
Stopping early can reduce the number of nodes the Master evaluates, but
it can also leave a higher-scoring node out of the result.

**The Master reserves no space when it returns candidates.** Other writes
can consume space after the last usage report. The target node chooses a
tier and attempts to allocate a block when it receives the write request.

## 5. Route Updates and Eventual Consistency

A Real Client publishes a replica's location after committing it locally
and withdraws the location after deleting or evicting the replica. Real
Clients must report the same object size for all locations of a given key.

In Figure 1, A can create the second location for `K` by copying the object
from SSD to DRAM, keeping the SSD replica, and publishing `(A, S1)`. If A
later evicts the DRAM replica and withdraws `(A, S1)`, `K` remains readable
at `(A, S2)`. The Master removes the key from the routing table when the
last location is withdrawn.

Real Clients report location changes asynchronously by default. The
global routing table can therefore lag behind the local index.

- **Publication pending.** After A first writes `K`, A can read it locally
  while B may still find no route. If the update never reaches the Master,
  A must publish the location again.
- **Withdrawal pending.** A read route may still direct B to A after A has
  evicted the replica. A checks its local index when handling the request.
  If the replica is gone, A can ask the Master to withdraw the stale location.

**Disconnected nodes still count toward the owner limit.** In Figure 1,
`K` has already reached the default limit of one owner. While A is
disconnected, a read route lookup for `K` returns `REPLICA_IS_NOT_READY`,
and a write route lookup returns `REPLICA_NUM_EXCEEDED`. Once the Master
declares A failed and removes its locations, a read route lookup returns
`OBJECT_NOT_FOUND`. The Master can then select another eligible node,
such as B, for a write.
