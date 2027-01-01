# Error Code Explanation

## Mooncake TransferEngine

TransferEngine may generate various types of errors during execution. For `int`-returning APIs, negative `ERR_*` codes indicate the error reason (see `mooncake-transfer-engine/include/error.h`). Newer C++ APIs such as `submitTransfer` and `freeBatchID` return `Status`, and their C API wrappers return positive `Status::Code` values (e.g., `kTooManyRequests`, `kBatchBusy`, `kBatchCleanupDeferred`).

| Group      | Return Value                 | Description                                                                                               |
|------------|-----------------------------|-----------------------------------------------------------------------------------------------------------|
| Normal     | 0                           | Normal execution                                                                                           |
| Error Args | ERR_INVALID_ARGUMENT (-1)   | Input parameters are incorrect (and cannot be detailed into other items in this group)                  |
|            | ERR_TOO_MANY_REQUESTS (-2)  | Legacy error code for submitting more requests than the allocated `BatchID` allows (`submitTransfer` returns `Status`) |
|            | ERR_ADDRESS_NOT_REGISTERED (-3) | The source address and/or target address in the request initiated by the user are not registered (including the situation where it has been registered locally but not uploaded to the metadata server) |
|            | ERR_BATCH_BUSY (-4)         | Legacy error code for reclaiming a `BatchID` with in-flight requests, or unregistering/submitting an RDMA local memory region that is still in flight or draining (`freeBatchID` returns `Status`) |
|            | ERR_BATCH_CLEANUP_DEFERRED (-5) | Batch cleanup could not complete immediately and was deferred                                        |
|            | ERR_DEVICE_NOT_FOUND (-6)   | No available RDMA device to execute the user's request                                                    |
|            | ERR_ADDRESS_OVERLAPPED (-7) | Registering overlapping memory areas multiple times                                                        |
| Handshake  | ERR_DNS (-101)              | Local server name is not a valid DNS hostname or IP address, preventing other nodes from handshaking with this node |
|            | ERR_SOCKET (-102)           | Errors related to TCP Socket during the handshake process                                             |
|            | ERR_MALFORMED_JSON (-103)   | Data format error during handshake exchange                                                                |
|            | ERR_REJECT_HANDSHAKE (-104) | Peer rejects the handshake due to peer's errors                             |
| Other      | ERR_METADATA (-200)         | Failed to communicate with metadata server                                                           |
|            | ERR_ENDPOINT (-201)         | Exceptions during the creation and use of `RdmaEndPoint` objects                                          |
|            | ERR_CONTEXT (-202)          | RDMA device context, MR, or CQ operation error                                                            |
|            | ERR_RPC_META_CONFLICT (-204) | Conflicting RPC metadata entry detected during `TransferEngine::init`                                    |
|            | ERR_NUMA (-300)             | The system does not support numa interface                                                                 |
|            | ERR_CLOCK (-301)            | The system does not support `clock_gettime` interface                                                         |
|            | ERR_MEMORY (-302)           | Out of memory                                                                            |
|            | ERR_NOT_IMPLEMENTED (-303)  | Requested feature or mode is not implemented (e.g., unsupported `MC_USE_RDMA_DC` build/NIC or transport operation) |

## Mooncake Store

Mooncake Store may generate various types of errors during execution. For most APIs, the return value indicates the error reason. For details, refer to `mooncake-store/include/types.h`.

| Group                    | Return Value                    | Description                                                                                               |
|--------------------------|--------------------------------|-----------------------------------------------------------------------------------------------------------|
| Normal                   | 0                              | Operation successful                                                                                       |
| Internal                 | INTERNAL_ERROR (-1)            | Internal error occurred                                                                                    |
| Buffer Allocation        | BUFFER_OVERFLOW (-10)          | Insufficient buffer space                                                                                  |
| Segment Selection        | SHARD_INDEX_OUT_OF_RANGE (-100)| Shard index is out of bounds                                                                              |
|                          | SEGMENT_NOT_FOUND (-101)       | No available segments found                                                                               |
|                          | SEGMENT_ALREADY_EXISTS (-102)  | Segment already exists                                                                                    |
| Handle Selection         | NO_AVAILABLE_HANDLE (-200)     | Memory allocation failed due to insufficient space                                                        |
| Version                  | INVALID_VERSION (-300)         | Invalid version                                                                                           |
| Key                      | INVALID_KEY (-400)             | Invalid key                                                                                              |
| Engine                   | WRITE_FAIL (-500)              | Write operation failed                                                                                    |
| Parameter                | INVALID_PARAMS (-600)          | Invalid parameters                                                                                        |
| Engine Operation         | INVALID_WRITE (-700)           | Invalid write operation                                                                                   |
|                          | INVALID_READ (-701)            | Invalid read operation                                                                                    |
|                          | INVALID_REPLICA (-702)         | Invalid replica operation                                                                                 |
| Object                   | REPLICA_IS_NOT_READY (-703)    | Replica is not ready                                                                                      |
|                          | OBJECT_NOT_FOUND (-704)        | Object not found                                                                                          |
|                          | OBJECT_ALREADY_EXISTS (-705)   | Object already exists                                                                                     |
|                          | OBJECT_HAS_LEASE (-706)        | Object has lease                                                                                          |
|                          | LEASE_EXPIRED (-707)           | Lease expired before data transfer completed                                                              |
| Transfer                 | TRANSFER_FAIL (-800)           | Transfer operation failed                                                                                 |
| Checksum                 | CHECKSUM_MISMATCH (-801)       | Retrieved object data does not match its stored checksum                                                  |
| RPC                      | RPC_FAIL (-900)                | RPC operation failed                                                                                      |
|                          | RPC_TIMEOUT (-901)             | RPC call timed out (client-side deadline hit)                                                             |
|                          | RPC_NOT_SUPPORTED (-902)       | RPC method is not registered on the peer (e.g. older server)                                              |
|                          | RPC_INCOMPATIBLE (-903)        | RPC argument or result layout is incompatible with the peer (e.g. client/server schema mismatch)          |
|                          | OFFLOAD_NOT_DISPATCHED (-904)  | The offload completion RPC could not run on the master                                                    |
| High Availability        | ETCD_OPERATION_ERROR (-1000)   | etcd operation failed                                                                                     |
|                          | ETCD_KEY_NOT_EXIST (-1001)     | Key not found in etcd                                                                                    |
|                          | ETCD_TRANSACTION_FAIL (-1002)  | etcd transaction failed                                                                                   |
|                          | ETCD_CTX_CANCELLED (-1003)     | etcd context cancelled                                                                                    |
|                          | UNAVAILABLE_IN_CURRENT_STATUS (-1010) | Request cannot be done in current status                                                      |
|                          | UNAVAILABLE_IN_CURRENT_MODE (-1011)   | Request cannot be done in current mode                                                           |
| File                     | FILE_NOT_FOUND (-1100)         | File not found                                                                                            |
|                          | FILE_OPEN_FAIL (-1101)         | Error opening file or writing to an existing file                                                        |
|                          | FILE_READ_FAIL (-1102)         | Error reading file                                                                                        |
|                          | FILE_WRITE_FAIL (-1103)        | Error writing file                                                                                        |
|                          | FILE_INVALID_BUFFER (-1104)    | File buffer is wrong                                                                                      |
|                          | FILE_LOCK_FAIL (-1105)         | File lock operation failed                                                                                |
|                          | FILE_INVALID_HANDLE (-1106)    | Invalid file handle                                                                                       |
| Task / Job               | TASK_NOT_FOUND (-1400)         | Task ID not found, or a completed task has already been pruned from the master's in-memory history       |
|                          | TASK_PENDING_LIMIT_EXCEEDED (-1401) | The master-side pending task queue is full and cannot accept another task                           |
|                          | JOB_NOT_FOUND (-1402)          | Job ID not found                                                                                          |
