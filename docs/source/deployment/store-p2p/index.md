# Store-P2P Deployment Guide

Store-P2P lets applications reuse cached objects on one host or across a
cluster. First decide which process should manage the local cache. Then
decide which hosts need to share data. A single host can run independently
without a Master. For cross-host access, a Master coordinates the nodes.

## 1. Choose a Deployment Model

### 1.1 How the Components Work Together

Applications store and retrieve objects by key. Suppose an application
writes an object under the key `demo`. The Real Client that stores the
object manages the data locally and reports its location to the Master.
Another node can ask the Master where to find the object and then read
it directly from the node that holds it.

| Component | Responsibility | Where it runs |
| --- | --- | --- |
| Real Client | Manages the local cache and serves requests from local applications and other nodes. In a cluster, it registers with the Master, sends heartbeats, and reports replica locations. | Inside an application or in a separate process |
| Dummy Client | Forwards requests to a Real Client on the same host so that multiple processes can share its cache and transfer resources. | In each application process that uses the shared service |
| Master | Tracks cluster membership and maintains the global routing table. Returns replica locations for reads and selects write candidates based on policy and available capacity. | In a separate process in the cluster |
| Peer RPC | Carries read and write requests, buffer descriptors, and operation results between Real Clients. | In the Real Client on each node |
| Transfer Engine (TE) | Moves object data directly between nodes. | In the Real Client on each node |

The Real Client starts peer RPC and TE automatically.

### 1.2 Single-Host Deployment

In `LOCAL_ONLY` mode, a Real Client serves reads and writes from its own
storage. You can give one application its own cache or share a cache across
processes on the same host.

![On the left, an application embeds a Real Client. On the right, two application processes each use a Dummy Client to connect to the same standalone Real Client. Both deployments use local DRAM.](single-host.svg)

*Figure 1. The application on the left owns its cache. The applications on
the right share a cache through one Real Client.*

**A private cache for one application.** Embed a Real Client in the application
process as shown in Section 3.2. A call to `put()` stores the object locally
and adds its key to the local index. A subsequent `get()` can read the object
directly. If two processes each create a Real Client, each manages a separate
cache. In this example, the DRAM cache is released when its process exits.

**A shared cache for multiple application processes.** Start
`mooncake_p2p_client` as a separate service and call `setup_dummy()` in each
application process as shown in Section 3.3. When process 1 writes an object,
the standalone Real Client stores it. Process 2 can read the object through
the same Real Client, even after process 1 closes its connection.

### 1.3 Multi-Host Deployment

To share cached objects across hosts, connect the Real Clients to the same
cluster as shown in Section 4. Applications can still use either access
model from Section 1.2. The Master treats each Real Client as a node and
registers each of its storage tiers as a segment. You can run one Master
or deploy multiple Masters for automatic failover. Section 5 explains how
each deployment recovers.

Consider a write on node A followed by a read on node B for the key `demo`.
Both nodes use the default policies, and DRAM utilization on A is below
the local write threshold.

1. Real Client A writes the object to local DRAM and publishes its location
   to the Master. When a write needs space on another node, A can also ask
   the Master for candidate nodes.
2. Real Client B checks its local index first. On a miss, B asks the Master
   for a read route and receives A's peer RPC address and the object size.
3. B requests the object from A over peer RPC. A uses TE to transfer the
   data into B's read buffer. The application on B receives the data, but
   the read does not automatically add a replica to B's cache.

## 2. Install Store-P2P

Install Mooncake with Python 3.10 or later on each Linux host that runs
a Master or a client. The installation provides the Python API and two
service commands, `mooncake_p2p_master` and `mooncake_p2p_client`.

The default `mooncake-transfer-engine` distribution does not include
Store-P2P. Choose one of the following installation methods. Use the same
version on every node.

**Option 1. Install from source**

Clone the `P2P-Mooncake-Store` branch and enter the repository root.
`dependencies.sh` installs system dependencies and initializes the Git
submodules. The last command builds and installs Mooncake in the current
Python environment.

```bash
git clone --branch P2P-Mooncake-Store https://github.com/kvcache-ai/Mooncake.git
cd Mooncake
sudo bash dependencies.sh
python -m pip install . -Ccmake.define.WITH_STORE_P2P=ON
```

The dot (`.`) refers to the current source directory. `WITH_STORE_P2P=ON`
enables the native P2P backend. For the Redis deployment in Section 5.2,
replace the last line with the installation command in that section.

**Option 2. Install a prebuilt P2P wheel**

Place a P2P wheel that matches your machine architecture and Python version
in an empty directory. Run this command from that directory.

```bash
python -m pip install ./*.whl
```

**Select the Python backend**

Set the following variable in the shell where you start the Python
application. Python selects the backend the first time it imports
`mooncake.store`. The two service commands always launch their respective
P2P binaries.

```bash
export MOONCAKE_STORE_BACKEND=p2p
```

The examples use the relative path `dram.json`. Save the file from
Section 3.1 in the working directory of each application or service that
runs a Real Client.

## 3. Deploy on a Single Host

### 3.1 Configure a DRAM Tier

Save the following configuration as `dram.json` in your working directory.
The `capacity` field specifies the size in bytes. This example configures
one 64 MiB DRAM tier. For multiple tiers, `priority` determines the access
order. Configure storage once for all applications that share the same
Real Client.

```json
{
  "tiers": [
    {"type": "DRAM", "capacity": 67108864, "priority": 100}
  ]
}
```

To configure DRAM and SSD tiers, see Section 3.2, {ref}`Tiered Storage Configuration <store-p2p-tiered-storage>`, in the [Store-P2P Configuration Reference](configuration.md).

### 3.2 Embed a Real Client in the Application

Call `setup()` to create a Real Client in the current process.
`start_local_only=True` lets it use local storage without connecting to a
Master. The examples use `P2PHANDSHAKE` for TE metadata exchange, so there
is no need to start a separate HTTP metadata server.

```python
from mooncake.store import MooncakeDistributedStore

store = MooncakeDistributedStore()
store.setup({
    "local_hostname": "127.0.0.1",
    "metadata_server": "P2PHANDSHAKE",
    "start_local_only": True,
    "tiered_backend_config": "dram.json",
})
store.put("hello", b"world")
value = store.get("hello")
store.close()
```

### 3.3 Share a Real Client Across Application Processes

Start a standalone Real Client on the host and leave it running in the
foreground. The command-line option `--p2p_start_local_only=true` has the
same effect as `start_local_only=True` in Section 3.2.

```bash
mooncake_p2p_client --host=127.0.0.1 \
  --metadata_server=P2PHANDSHAKE \
  --tiered_backend_config=dram.json \
  --p2p_start_local_only=true
```

In each application process, call `setup_dummy()` to connect to the
default local address, `127.0.0.1:50052`. The second argument, `16 << 20`,
allocates a 16 MiB shared memory buffer for the application to exchange
data with the Real Client. The buffer is separate from the object
storage configured in `dram.json`.

```python
from mooncake.store import MooncakeDistributedStore

store = MooncakeDistributedStore()
store.setup_dummy(0, 16 << 20, "127.0.0.1:50052")
```

After one process calls `store.put("shared", b"hello")`, another process can
read the object with `store.get("shared")`. Each process calls `store.close()`
when it has finished using the cache.

## 4. Deploy on Multiple Hosts

### 4.1 Two-Host Topology

Node A (`192.0.2.10`) runs a Master and a Real Client. Node B
(`192.0.2.20`) runs a second Real Client. The two nodes coordinate reads
and writes over peer RPC and transfer data directly through TE.

![Node A runs the Master and Real Client A. Node B runs Real Client B. Both Real Clients connect to the Master on port 50051 on A, coordinate requests on port 12345, and transfer object data directly through TE.](two-host.svg)

*Figure 2. The Master and the Real Client both default to HTTP port 9003.
This example moves the Master's HTTP service to port 9004 so both services
can run on A.*

### 4.2 Start the Cluster

Use `dram.json` from Section 3.1 on both hosts. Replace the example IP
addresses with the actual addresses of your nodes. Run each service in
a separate terminal.

**Start the Master on A.** Real Clients use the default RPC port `50051`
to register, send heartbeats, and query routes. The Master's HTTP service
uses port `9004`.

```bash
mooncake_p2p_master --rpc_address=192.0.2.10 \
  --metrics_host=127.0.0.1 --metrics_port=9004
```

**Start a Real Client in another terminal on A.** Set `--host` to a local
address that peers can reach. Set `--master_server_address` to the Master's
RPC address.

```bash
mooncake_p2p_client --host=192.0.2.10 \
  --master_server_address=192.0.2.10:50051 \
  --metadata_server=P2PHANDSHAKE \
  --tiered_backend_config=dram.json
```

**Start a Real Client on B.** Set `--host` to B's address and keep the
Master address pointing to A.

```bash
mooncake_p2p_client --host=192.0.2.20 \
  --master_server_address=192.0.2.10:50051 \
  --metadata_server=P2PHANDSHAKE \
  --tiered_backend_config=dram.json
```

Both Real Clients join the cluster at startup and use the default peer RPC
port `12345` to communicate with each other. With the classic TE and TCP
configuration used here, TE selects handshake and data transfer ports
dynamically from the default range `15000–17000`. Both hosts must be able
to reach each other on these ports.

### 4.3 Read and Write Across Nodes

Use either interface below to write on A and read on B. By default, the
Real Client publishes replica locations to the Master asynchronously.

#### Python API

On A and B, call `setup_dummy()` as shown in Section 3.3 to connect to the
Real Client on the same host.

```python
# Node A
store.put("demo", b"hello")
```

```python
# Node B
value = store.get("demo")
```

For an example of how to direct a write to a remote node, see
{ref}`Routed Writes <store-p2p-routed-writes>` in the [Store-P2P Python API](../../api-reference/python/store-p2p.md).

#### HTTP API

On each node, send the request to the local Real Client.

```bash
# Node A
curl --data-binary 'hello' 'http://127.0.0.1:9003/put?key=http-demo'
```

```bash
# Node B
curl 'http://127.0.0.1:9003/get?key=http-demo'
```

### 4.4 Join or Leave a Cluster at Runtime

You can add a running Real Client to a cluster or return it to local-only
mode. Send the request to the Real Client whose membership you want to
change. The change applies to all applications sharing it. Dummy Clients
stay connected throughout the transition.

Suppose B has joined the cluster and Real Client A starts in local-only
mode. Add `--p2p_start_local_only=true` to the Real Client command for A
in Section 4.2. Keep A's reachable IP address and
`--master_server_address=192.0.2.10:50051`. The `/register` endpoint uses
the addresses configured at startup. The loopback address `127.0.0.1`
from Section 3.3 works only for access from the same host.

A now writes `demo` locally and holds the only replica. Applications on A
can read it, but B cannot yet find it through the Master.

**Join the cluster from A.** Call the registration endpoint on Real Client A.

```bash
curl -X POST http://127.0.0.1:9003/register
```

A registers its peer RPC address and storage segments with the Master,
enters `ONLINE`, and starts sending heartbeats and reporting storage usage.
A can now look for replicas on other nodes when a local read misses.
The Master can also select A as a write target for other nodes.

**A node can come online before all its keys have routes.** With the
direct Master connection in Section 4.2, A scans its local index in the
background and republishes the locations of existing replicas. Once the
Master receives the location of `demo` and sees that A is ready to serve
requests, B can follow the route to A and read the object.

**Return A to local-only mode.** Call the deregistration endpoint on the
same Real Client.

```bash
curl -X POST http://127.0.0.1:9003/unregister
```

A enters `LOCAL_ONLY`, stops sending heartbeats and publishing replica
locations to the Master, and pauses automatic reconnection. The Master
removes A's segments and replica locations and stops selecting A for reads
and writes. Deregistration leaves the cache on A intact without moving
objects to B.

Applications on A can still read `demo`. New writes on A stay local.
B's earlier read of `demo` left no replica in B's cache. Because A held
the only replica, B can no longer find the key through the cluster. If
another node holds a replica, B can still read it from that node.

Call `/register` again to rejoin the cluster. With Redis primary discovery
as described in Section 5.2, a rejoining Real Client registers its node and
segments but skips per-key publication. Rejoining does not automatically
restore routes removed by deregistration or publish keys written in
local-only mode.

For endpoint details, see {ref}`Real Client Membership <store-p2p-real-client-membership>` in the
[Store-P2P HTTP API](../../api-reference/http/store-p2p.md).

## 5. Master Deployment and High Availability

After a Master failure, a remote read needs a Master that can accept
requests and identify the node holding the object. A standalone Master
restarts at its original address and rebuilds routes from Real Client
reports. In a high availability (HA) deployment, a standby Master takes
over and restores routes from the metadata it has replicated.

The two sections below describe alternative deployments. Both recovery
diagrams assume that Real Client A holds `demo`, only the Master process
fails, and the Real Clients on A and B keep running.

### 5.1 Standalone Master (Default)

#### Deploy a Single Master

Section 4.2 uses this deployment. The `enable_ha` option defaults to
`false`. Start one Master on A, then start the Real Clients on both hosts.
Set `--master_server_address=192.0.2.10:50051` on both Real Clients to
connect directly to the Master. No external election service is required.

A and B register their segments, send heartbeats, and publish replica
locations. The Master maintains the routing table in memory. When B asks
where to read `demo`, the Master looks up the key and directs B to A.

#### Restart the Master and Rebuild Routes

If the Master process exits, there is no standby to take over. Real Clients
retain their cached objects, but operations that need a route lookup or
write placement from the Master can fail. When a Real Client reaches its
limit for consecutive heartbeat failures, it enters `DEGRADED` mode.
It continues serving local reads and writes while trying to reconnect
in the background. A client that explicitly deregistered and entered
`LOCAL_ONLY` waits for a call to `/register`.

Keep both Real Clients running and restart the Master at its original
address on A.

```bash
mooncake_p2p_master --rpc_address=192.0.2.10 \
  --metrics_host=127.0.0.1 --metrics_port=9004
```

![Real Client A retains demo while the Master is down. When the Master restarts, A and B register again and scan their local indexes. After A republishes the location of demo, B can look up its route and read it from A.](standalone-recovery.svg)

*Figure 3. A standalone Master restarts at its original address. The
running Real Clients supply the information needed to rebuild the routing
table from their local indexes.*

1. **Register the nodes again.** A and B reconnect to the original RPC
   address, register their addresses and segments with the restarted Master,
   and resume heartbeats.
2. **Republish replica locations.** Each Real Client scans its local index
   and reports the key, size, and segment of each replica it still holds.
   Only metadata travels to the Master. Object data stays on its owner.
3. **Restore access one key at a time.** Once the Master has the location of
   `demo` and A is ready to serve it, B can read it from A without waiting
   for the other keys to be reported.

### 5.2 Primary and Standby Masters

Run multiple Masters on separate hosts. The elected primary serves cluster
requests while the standby Masters replicate metadata in the background.
This example uses two Masters and an existing Redis service. Redis stores
the primary's address and lease as well as the operation log (OpLog).

#### Host Layout

| Host | Services | Address |
| --- | --- | --- |
| A | Master A and Real Client A | `192.0.2.10` |
| B | Master B and Real Client B | `192.0.2.20` |
| C | Redis service accessible from A and B | `192.0.2.30:6379` |

Either Master can become primary. A and B must be able to reach each
other on Master RPC port `50051`. The Masters use Redis for election
and log storage, and the Real Clients use it to discover the primary.
Cached objects travel directly between Real Clients. This example uses
Redis database 0, omits authentication options, and assumes Redis remains
available throughout failover.

#### Step 1. Install Store-P2P with Redis Support

On A and B, download the source and install the dependencies as shown in
Section 2. From the repository root, install Mooncake with both
`WITH_STORE_P2P` and `STORE_USE_REDIS` enabled. If you use a prebuilt
wheel, choose one built with both options.

```bash
python -m pip install . \
  -Ccmake.define.WITH_STORE_P2P=ON \
  -Ccmake.define.STORE_USE_REDIS=ON
```

#### Step 2. Configure Both Masters

Save the following configuration as `master-ha.json` on both hosts.
The Masters share the cluster ID `p2p-demo`, Redis endpoint, and database.
Each Master gets its own RPC address on the command line.

```json
{
  "cluster_id": "p2p-demo",
  "rpc_port": 50051,
  "metrics_host": "127.0.0.1",
  "metrics_port": 9004,
  "enable_ha": true,
  "election_backend": "redis",
  "redis_endpoint": "192.0.2.30:6379",
  "redis_db_index": 0,
  "enable_oplog": true,
  "oplog_store_type": "redis",
  "standby_snapshot_service_port": 50053
}
```

These settings control election, log replication, and the snapshot service.

- **Primary election.** With `enable_ha` enabled and `election_backend` set
  to `redis`, the primary registers its RPC address in Redis and periodically
  renews its lease. The standby waits for an opportunity to take over.
- **Metadata replication.** Set `enable_oplog` to `true` and
  `oplog_store_type` to `redis`. The primary logs membership and segment
  changes in Redis along with updates that publish or withdraw replica
  locations. The standby replays entries in order to maintain a local copy
  of the metadata. Enabling election alone leaves log replication off.
- **Snapshot RPC port.** The default `standby_snapshot_service_port` value
  of `0` disables the snapshot service. This example enables port `50053`
  on both A and B so that other Masters in the same cluster can fetch
  metadata snapshots.

#### Step 3. Start Both Masters

On A, run the following command from the directory containing the
configuration file.

```bash
mooncake_p2p_master --config_path=master-ha.json --rpc_address=192.0.2.10
```

On B, run the following command from its configuration directory.

```bash
mooncake_p2p_master --config_path=master-ha.json --rpc_address=192.0.2.20
```

Both processes run the same binary. The election determines their roles.
If A becomes primary, it serves cluster RPCs at `192.0.2.10:50051` while
B reads and replays the log. If B wins, the roles are reversed.

#### Step 4. Configure Real Clients to Discover the Primary Through Redis

Prepare `dram.json` from Section 3.1 on each host. Open a separate terminal
on each host for the Real Client. Replace the fixed Master address from
Section 4.2 with `redis://192.0.2.30:6379`. Set `--redis_cluster_id` to
the same `cluster_id` used by both Masters.

On A, run the following command.

```bash
mooncake_p2p_client --host=192.0.2.10 \
  --master_server_address=redis://192.0.2.30:6379 \
  --redis_cluster_id=p2p-demo --redis_db_index=0 \
  --metadata_server=P2PHANDSHAKE --tiered_backend_config=dram.json
```

On B, run the following command.

```bash
mooncake_p2p_client --host=192.0.2.20 \
  --master_server_address=redis://192.0.2.30:6379 \
  --redis_cluster_id=p2p-demo --redis_db_index=0 \
  --metadata_server=P2PHANDSHAKE --tiered_backend_config=dram.json
```

Each Real Client queries Redis for the current primary's address, connects
to that Master, registers, and starts sending heartbeats. Applications
continue using the local Real Client as in Section 4.3. They do not need
to know which host runs the primary.

#### Failover and Route Recovery

![Master A logs the location of demo in Redis and standby Master B replays the log. After Master A fails and its lease expires, B wins the election and restores routes. The Real Clients find B through Redis. Real Client A still holds demo.](ha-recovery.svg)

*Figure 4. After failover, Master B serves routes in place of Master A.
Real Client A still stores the object under `demo`.*

1. **Elect a new primary.** Suppose the Master process on A exits and can
   no longer renew its lease. Once the lease expires, B can win the election
   if it meets the replication requirements. By default, a standby must
   catch up to the latest known log sequence number before it is eligible.
2. **Restore cluster service.** B makes a final attempt to catch up on
   the log, restores membership, segments, and routes from the metadata
   it has applied, and starts serving requests at `192.0.2.20:50051`.
   Local caches remain available during failover. Cross-node requests
   that depend on the Master may be interrupted.
3. **Reconnect the Real Clients.** The Real Clients on A and B discover
   the new primary through Redis and register their nodes and segments
   again as needed. With Redis discovery, they skip per-key publication
   when they rejoin. Master B can return a route for `demo` only if it has
   replicated the route and Real Client A can still serve the object.

**What recovery covers.** If the location of `demo` never reached the
shared log before the failure, the new primary may lack its route even
though applications on A can still read the object locally. If host A
itself fails and its DRAM held the only replica, restoring the route
cannot recover the object.

**Bring the standby back online.** Run the startup command from Step 3
again on A. As long as Master B holds the primary lease, Master A catches
up on the log as a standby. The primary role does not automatically
return to A.

#### Restore a New Master from a Snapshot

After the failover in Figure 4, suppose B is primary and A has returned
as a standby. You now want to add a Master on D (`192.0.2.40`). D can
fetch a metadata snapshot from an existing Master in the same cluster
and start replaying the OpLog from the snapshot's baseline. This avoids
replaying the log from its first entry.

Install the same Store-P2P version on D as in Step 1 and copy
`master-ha.json` from Step 2. D uses port `50053` to fetch a snapshot
from A or B. Start the new Master from the directory containing the
configuration file on D.

```bash
mooncake_p2p_master --config_path=master-ha.json --rpc_address=192.0.2.40
```

1. **Select a snapshot source.** D discovers snapshot services in the
   same cluster through Redis. It prefers standby A if A is ready to
   serve snapshots. If no standby qualifies, D can fetch a snapshot
   from primary B.
2. **Restore metadata.** D fetches node and segment information and
   replica locations in batches over the snapshot RPC service. For
   `demo`, the snapshot contains the route pointing to A. The object
   itself stays on Real Client A.
3. **Replay subsequent log entries.** The cluster continues serving reads
   and writes during the transfer. If the snapshot's baseline sequence
   number is `1000`, D replays the Redis OpLog starting at entry `1001`
   to incorporate changes made during the transfer. Once caught up, D
   continues following the log as a standby.

To select A explicitly, add `--standby_snapshot_sources=192.0.2.10:50053`
to D's startup command. This is A's snapshot RPC address. With an explicit
source, D must obtain a usable snapshot from that source to complete
initialization.

For Redis authentication, primary leases, snapshots, and other election
options, see Section 4, {ref}`Master High Availability Configuration <store-p2p-master-ha-configuration>`, in the
[Store-P2P Configuration Reference](configuration.md).

:::{toctree}
:maxdepth: 1
:hidden:

Configuration <configuration>
:::
