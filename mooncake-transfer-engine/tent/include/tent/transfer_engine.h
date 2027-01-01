// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef TENT_API_H
#define TENT_API_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif  // __cplusplus

#define tent_batch_id_t uint64_t
#define tent_segment_id_t uint64_t

#ifndef LOCAL_SEGMENT_ID
#define LOCAL_SEGMENT_ID (0ull)
#endif

#define OPCODE_READ (0)
#define OPCODE_WRITE (1)

/* IMPORTANT: callers MUST zero-initialize this struct
 * (e.g. `tent_request_t r = {0};`). transport_hint relies on
 * UNSPEC == 0 for the no-hint default. */
struct tent_request {
    int opcode;
    void* source;
    tent_segment_id_t target_id;
    uint64_t target_offset;
    uint64_t length;
    int priority;       /* Request priority (0=HIGH, 1=MEDIUM, 2=LOW) */
    int transport_hint; /* TRANSPORT_UNSPEC=follow policy, else pin transport */
};

typedef struct tent_request tent_request_t;

#define STATUS_WAITING (0)
#define STATUS_PENDING (1)
#define STATUS_INVALID (2)
#define STATUS_CANCELED (3)
#define STATUS_COMPLETED (4)
#define STATUS_TIMEOUT (5)
#define STATUS_FAILED (6)

struct tent_status {
    int status;
    uint64_t transferred_bytes;
};

typedef struct tent_status tent_status_t;

typedef void* tent_engine_t;

/* Integer-returning operations return 0 on success or the negative native
 * mooncake::tent::Status::Code on failure (not errno). For example, -2 is
 * TooManyRequests and -134 is RpcConnectionError. Invalid arguments remain
 * -1; wrapper allocation failures return -199 (InternalError).
 * tent_available is a boolean query. Pointer/handle/void return values are
 * unchanged. Transfer state in tent_status_t is separate from the return code
 * of a status query: a successful query can report STATUS_FAILED.
 * An error code alone is not proof of physical quiescence or permission to
 * replay a batch: earlier accepted tasks may have taken effect. */

struct tent_buffer_info {
    uint64_t base, length;
    char location[64];
};

#define TYPE_MEMORY (0)
#define TYPE_FILE (1)

struct tent_segment_info {
    int type;
    int num_buffers;
    struct tent_buffer_info* buffers;
};

typedef struct tent_segment_info tent_segment_info_t;

struct tent_notifi_record {
    tent_segment_id_t handle;
    char name[256];
    char msg[4096];
};

typedef struct tent_notifi_record tent_notifi_record_t;

struct tent_notifi_info {
    int num_records;
    struct tent_notifi_record* records;
};

typedef struct tent_notifi_info tent_notifi_info;

#define PERM_LOCAL_READ_WRITE (0)
#define PERM_GLOBAL_READ_ONLY (1)
#define PERM_GLOBAL_READ_WRITE (2)

#define TRANSPORT_UNSPEC (0)
#define TRANSPORT_RDMA (1)
#define TRANSPORT_MNNVL (2)
#define TRANSPORT_SHM (3)
#define TRANSPORT_NVLINK (4)
#define TRANSPORT_GDS (5)
#define TRANSPORT_IOURING (6)
#define TRANSPORT_TCP (7)
#define TRANSPORT_ASCEND_DIRECT (8)
#define TRANSPORT_SUNRISE_LINK (9)
#define TRANSPORT_TPU (10)
#define TRANSPORT_UB (11)
#define TRANSPORT_MPCOMM (12)
#define TRANSPORT_HP_TCP (13)
#define TRANSPORT_XPU (14)
#define TRANSPORT_HYLINK (15)
#define TRANSPORT_FABRIC (16)
#define TRANSPORT_MLU (17)
#define TRANSPORT_MEMFABRIC (18)

/* Zero-initialize before use: fields are appended over releases, so an
 * uninitialized tail would be read as an enabled option. The struct carries no
 * size field, so consumers have to be rebuilt against this header. */
struct tent_memory_options {
    char location[64];
    int permission;     /* PERM_LOCAL_READ_WRITE, etc. */
    int transport_type; /* TRANSPORT_RDMA, etc. */
    char shm_path[256];
    size_t shm_offset;
    int internal;              /* 0 = false, nonzero = true */
    int require_remote_export; /* 0 = false; must publish a fabric export */
};

typedef struct tent_memory_options tent_memory_options_t;

void tent_load_config_from_file(const char* path);

void tent_set_config(const char* key, const char* value);

tent_engine_t tent_create_engine();

void tent_destroy_engine(tent_engine_t engine);

int tent_segment_name(tent_engine_t engine, char* buf, size_t buf_len);

int tent_rpc_server_addr_port(tent_engine_t engine, char* addr_buf,
                              size_t buf_len, uint16_t* port);

int tent_open_segment(tent_engine_t engine, tent_segment_id_t* handle,
                      const char* segment_name);

int tent_close_segment(tent_engine_t engine, tent_segment_id_t handle);

int tent_get_segment_info(tent_engine_t engine, tent_segment_id_t handle,
                          tent_segment_info_t* info);

void tent_free_segment_info(tent_segment_info_t* info);

int tent_allocate_memory(tent_engine_t engine, void** addr, size_t size,
                         const char* location);

int tent_free_memory(tent_engine_t engine, void* addr);

int tent_register_memory(tent_engine_t engine, void* addr, size_t size);

int tent_unregister_memory(tent_engine_t engine, void* addr, size_t size);

tent_batch_id_t tent_allocate_batch(tent_engine_t engine, size_t batch_size);

int tent_free_batch(tent_engine_t engine, tent_batch_id_t batch_id);

int tent_submit(tent_engine_t engine, tent_batch_id_t batch_id,
                tent_request_t* entries, size_t count);

int tent_submit_notif(tent_engine_t engine, tent_batch_id_t batch_id,
                      tent_request_t* entries, size_t count, const char* name,
                      const char* message);

int tent_send_notifs(tent_engine_t engine, tent_segment_id_t handle,
                     const char* name, const char* message);

/* Free the previous result before reusing info. Successful empty polls return
 * zero records and a null pointer. */
int tent_recv_notifs(tent_engine_t engine, tent_notifi_info* info);

/* Release records and reset info so it can be reused or freed again. */
void tent_free_notifs(tent_notifi_info* info);

int tent_task_status(tent_engine_t engine, tent_batch_id_t batch_id,
                     size_t task_id, tent_status_t* status);

int tent_cancel_task(tent_engine_t engine, tent_batch_id_t batch_id,
                     size_t task_id);

int tent_overall_status(tent_engine_t engine, tent_batch_id_t batch_id,
                        tent_status_t* status);

int tent_available(tent_engine_t engine);

int tent_register_memory_with_perm(tent_engine_t engine, void* addr,
                                   size_t size, int permission);

int tent_register_memory_batch(tent_engine_t engine, void** addrs,
                               size_t* sizes, size_t count, int permission);

int tent_unregister_memory_batch(tent_engine_t engine, void** addrs,
                                 size_t* sizes, size_t count);

int tent_allocate_memory_ex(tent_engine_t engine, void** addr, size_t size,
                            tent_memory_options_t* opts);

int tent_register_memory_ex(tent_engine_t engine, void* addr, size_t size,
                            tent_memory_options_t* opts);

int tent_register_memory_batch_ex(tent_engine_t engine, void** addrs,
                                  size_t* sizes, size_t count,
                                  tent_memory_options_t* opts);

int tent_task_status_list(tent_engine_t engine, tent_batch_id_t batch_id,
                          tent_status_t* statuses, size_t* count);

// Only NICs currently able to carry traffic are reported (see NicLoadStats).
struct tent_nic_load_stat {
    char device_name[64];
    uint64_t inflight_bytes;
    double ewma_bandwidth_bps;
};

typedef struct tent_nic_load_stat tent_nic_load_stat_t;

int tent_get_nic_load_stats(tent_engine_t engine, tent_nic_load_stat_t* stats,
                            size_t* count);

#ifdef __cplusplus
}
#endif  // __cplusplus

#ifdef __cplusplus
#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <chrono>
#include <span>
#include <functional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "tent/common/status.h"
#include "tent/common/types.h"

namespace mooncake {
class TransferEngine;
class TransferEngineImplTestPeer;
class BatchSubmitExecutor;
struct BatchTransferInfo;
namespace tent {
class TransferEngineImpl;
class Config;
class Topology;
class TransferEngine {
   public:
    TransferEngine();

    TransferEngine(const std::string config_path);

    TransferEngine(std::shared_ptr<Config> config);

    ~TransferEngine();

    TransferEngine(const TransferEngine&) = delete;

    TransferEngine& operator=(const TransferEngine&) = delete;

   public:
    bool available() const;

    // See TransferEngineImpl::isTcpOnly. False when the engine is unavailable.
    bool isTcpOnly() const;

    // Redacted, immutable startup settings. Requires a successful
    // initialization.
    Status getConfigReportJson(std::string& out) const;

    const std::string getSegmentName() const;

    const std::string getRpcServerAddress() const;

    uint16_t getRpcServerPort() const;

    // Returns the live local topology (nics/mems). Empty if engine unavailable.
    std::shared_ptr<Topology> getLocalTopology() const;

    // Native {"nics","mems"} JSON dump (includes rank0/1/2). "{}" if empty.
    std::string getLocalTopologyString() const;

   public:
    Status exportLocalSegment(std::string& shared_handle);

    Status importRemoteSegment(SegmentID& handle,
                               const std::string& shared_handle);

    Status openSegment(SegmentID& handle, const std::string& segment_name);

    Status closeSegment(SegmentID handle);

    Status getSegmentInfo(SegmentID handle, SegmentInfo& info);

   public:
    Status allocateLocalMemory(void** addr, size_t size,
                               Location location = kWildcardLocation);

    Status freeLocalMemory(void* addr);

    // Map the published GVA region starting at gva on the
    // caller's current device, at the same numeric address as its owner.
    // Both map and unmap take the published region base.
    // Success is idempotent and makes the region ready for direct kernel
    // access. NVLINK and MNNVL support CUDA VMM regions; POSIX FD import
    // uses pidfd_getfd and requires permission to access the exporting process.
    Status mapRemoteMemory(SegmentID peer, void* gva, size_t size,
                           TransportType type = UNSPEC);

    // gva must be the published region base. The application synchronizes
    // kernels and transfers using the region before unmapping it. The owner
    // unregisters/frees only after all peers have finished using it.
    Status unmapRemoteMemory(SegmentID peer, void* gva,
                             TransportType type = UNSPEC);

    // Stops all transfer progress: requests still waiting in the dispatcher
    // queue are canceled, because a transport drain cannot cover them, and
    // every transport is drained. Caller must prevent concurrent submissions
    // until memory is released; remote-initiated tasks are covered because
    // they are owned by the local transports.
    Status quiesce();

    // Drains only what carries [addr, addr + length) and rejects later
    // submissions overlapping it, leaving the rest of the engine usable.
    // Use it instead of quiesce() to release one range while other segments
    // keep transferring. The range stays registered; unregister it after.
    Status drainLocalMemoryRange(void* addr, size_t length);

    Status registerLocalMemory(void* addr, size_t size,
                               Permission permission = kGlobalReadWrite);

    Status unregisterLocalMemory(void* addr, size_t size = 0);

    Status registerLocalMemory(std::vector<void*> addr_list,
                               std::vector<size_t> size_list,
                               Permission permission = kGlobalReadWrite);

    Status unregisterLocalMemory(std::vector<void*> addr_list,
                                 std::vector<size_t> size_list = {});

    // GVA allocations require synchronization and local unregistration before
    // freeLocalMemory. Explicit transport uninstall requires them to be freed;
    // final engine destruction ends their lifetime.
    // advanced buffer allocate function
    Status allocateLocalMemory(void** addr, size_t size,
                               MemoryOptions& options);

    // advanced buffer register function
    Status registerLocalMemory(void* addr, size_t size, MemoryOptions& options);

    Status registerLocalMemory(std::vector<void*> addr_list,
                               std::vector<size_t> size_list,
                               MemoryOptions& options);

   public:
    BatchID allocateBatch(size_t batch_size);

    Status freeBatch(BatchID batch_id);

    Status submitTransfer(BatchID batch_id,
                          const std::vector<Request>& request_list);

    using SubBatchRequestBuilder =
        std::function<std::vector<Request>(size_t begin, size_t end)>;
    // Opt-in synchronous path for independent ranges to one peer.
    // nullopt means disabled, below threshold, or unsupported before publish.
    // The builder runs once per sub-batch and must return the requested range
    // as valid READ/WRITE requests to peer, preserving every request field.
    // The caller must ensure that all requests can execute independently;
    // these preconditions are not checked by scanning the built requests.
    // Only nullopt permits fallback. For both synchronous entries below,
    // Status::OK() alone does not imply that every transfer succeeded.
    // states[i] reports descriptor i in input order. For whole-batch success
    // pass &info and check status.ok() && info.allCompleted(states, COMPLETED).
    // Consult info.retryable before retrying. If !info.all_drained the
    // transport may still access the buffers, so do not reuse them.
    std::optional<Status> tryParallelBatchTransfer(
        SegmentID peer, size_t count, const SubBatchRequestBuilder& builder,
        std::chrono::steady_clock::time_point deadline,
        std::span<uint8_t> states, BatchTransferInfo* out_info = nullptr);

    // Same Status, states and BatchTransferInfo contract, one caller-thread
    // range without parallel admission or a nullopt return.
    Status transferSyncBatch(SegmentID peer, size_t count,
                             const SubBatchRequestBuilder& builder,
                             std::chrono::steady_clock::time_point deadline,
                             std::span<uint8_t> states,
                             BatchTransferInfo* out_info = nullptr);

    // Independent arrays use the same batch-submit executor. One timeout
    // covers preparation, admission and completion; zero is unbounded.
    // On OK inspect every state, including FAILED, CANCELED or INVALID.
    // A settled submit error maps to all INVALID. No whole-batch retry.
    // Transfers still in flight return an error warning against payload reuse.
    Status transferSyncArrays(std::span<const uint64_t> sources,
                              std::span<const uint64_t> destinations,
                              std::span<const uint64_t> lengths, SegmentID peer,
                              Request::OpCode opcode, std::span<uint8_t> states,
                              uint64_t timeout_ms = 0);

    Status submitTransfer(BatchID batch_id,
                          const std::vector<Request>& request_list,
                          const Notification& notifi);

    // Best-effort task cancellation. Work that has not reached the transport
    // is prevented from being submitted. Device work already posted may still
    // complete, so callers must continue polling for a terminal status.
    Status cancelTransfer(BatchID batch_id, size_t task_id);

    Status sendNotification(SegmentID target_id, const Notification& notifi);

    Status receiveNotification(std::vector<Notification>& notifi_list);

    Status probePeerAliveByID(SegmentID target_id);

    Status getTransferStatus(BatchID batch_id, size_t task_id,
                             TransferStatus& status);

    Status getTransferStatus(BatchID batch_id,
                             std::vector<TransferStatus>& status_list);

    Status getTransferStatus(BatchID batch_id, TransferStatus& overall_status);

    // Blocks until every task in the batch terminates. status_list gets one
    // entry per request; with a null status_list, a task that did not complete
    // fails the call. On timeout the queued tasks are canceled and in-flight
    // tasks are asked to stop; without status_list the call returns TimedOut,
    // so the caller must confirm the tasks stopped before reusing the buffers.
    // A PENDING entry means the engine may still touch that request's memory
    // (0 waits forever). The batch stays owned by the caller.
    Status waitTransfer(BatchID batch_id,
                        std::vector<TransferStatus>* status_list = nullptr,
                        uint64_t timeout_ms = 0);

    // Order a non-default device stream behind all submitted tasks.
    // Once a transport wait starts, the batch stays sealed even on error.
    // If the call fails, check completion on the host before reusing buffers.
    Status waitBatchOnStream(BatchID batch_id, void* stream);

    // Drive one progress step on a batch and return its aggregated status.
    // Unlike getTransferStatus, this always allows internal failover/resubmit
    // regardless of enable_auto_failover_on_poll. The call is non-blocking and
    // performs at most one state-machine step per task; callers that want to
    // wait for completion must invoke it in a loop. PENDING means "make
    // progress later"; terminal states (COMPLETED/FAILED) will not be revived.
    Status progressBatch(BatchID batch_id, TransferStatus& overall_status);

    Status getNicLoadStats(std::vector<NicLoadStats>& stats) const;

    bool supportsParallelBatchSubmit(SegmentID peer) const;

    bool isBatchSubmitEligible(size_t count) const;

   private:
    struct TentSubBatchAdapter;
    void initialize(std::shared_ptr<Config> config, bool loaded);
    Status runParentBatch(size_t count, const SubBatchRequestBuilder& builder,
                          std::chrono::steady_clock::time_point deadline,
                          std::span<uint8_t> states, BatchTransferInfo& info,
                          BatchSubmitExecutor* executor);
    Status submitTransferRequiringPostSubmitCancellation(
        BatchID batch_id, const std::vector<Request>& request_list);

    std::unique_ptr<TransferEngineImpl> impl_;
    std::shared_ptr<BatchSubmitExecutor> batch_submit_executor_;
    friend class ::mooncake::TransferEngine;
    friend class ::mooncake::TransferEngineImplTestPeer;
};
}  // namespace tent
}  // namespace mooncake
#endif

#endif
