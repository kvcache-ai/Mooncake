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

#ifndef MULTI_TRANSFER_ENGINE_H_
#define MULTI_TRANSFER_ENGINE_H_

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "memory_location.h"
#include "multi_transport.h"
#include "task_congestion_status.h"
#include "transfer_metadata.h"
#include "transport/transport.h"

namespace mooncake {
class ShutdownToken;
class TransferEngineImpl;
class BatchSubmitExecutor;
struct BatchTransferInfo;
namespace tent {
class Config;
class TransferEngine;
};  // namespace tent

namespace transfer_intent_values {
inline constexpr int kUnspecified = 0;
inline constexpr int kForegroundGet = 1;
inline constexpr int kBackgroundPrefetch = 2;
inline constexpr int kMigration = 3;
}  // namespace transfer_intent_values
#if (defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_MACA)) && \
    !defined(USE_CXI)
namespace device {
class P2pTransport;
class RdmaTransport;
}  // namespace device
#endif
#ifdef USE_NCCL_DEVICE
namespace device {
class NcclTransport;
}  // namespace device
#endif
using TransferRequest = Transport::TransferRequest;
using TransferStatus = Transport::TransferStatus;
using TransferStatusEnum = Transport::TransferStatusEnum;
using SegmentHandle = Transport::SegmentHandle;
using SegmentID = Transport::SegmentID;
using BatchID = Transport::BatchID;
const static BatchID INVALID_BATCH_ID = UINT64_MAX;
using BufferEntry = Transport::BufferEntry;
using NicLoadStats = Transport::NicLoadStats;

struct SegmentBufferInfo {
    uint64_t addr;
    uint64_t length;
    std::string location;
};

enum class PeerLiveness : uint8_t {
    Alive = 0,
    Unreachable = 1,
};

struct AutoDiscoverConfig {
    bool enabled = false;
    // Transport hint, read whether or not auto-discovery is enabled: "efa"
    // selects EFA, and on an Ascend Direct build the hint decides between
    // Ascend Direct and the host transports. Written by setAutoDiscover(), or
    // by the protocol argument of init() when that is not empty.
    std::string protocol;
};

class TransferEngine {
   public:
#ifdef ENABLE_MULTI_PROTOCOL
    struct RegisteredBuffer {
        void* addr;
        size_t length;
        std::string location;
        bool remote_accessible;
        bool update_metadata;

        RegisteredBuffer(void* addr, size_t length = 0,
                         std::string location = kWildcardLocation,
                         bool remote_accessible = true,
                         bool update_metadata = true)
            : addr(addr),
              length(length),
              location(location),
              remote_accessible(remote_accessible),
              update_metadata(update_metadata) {}
    };
#endif

    TransferEngine(bool auto_discover = false);

    TransferEngine(bool auto_discover, const std::vector<std::string>& filter);

    TransferEngine(TransferEngine&& other) noexcept;

    TransferEngine& operator=(TransferEngine&& other) noexcept;

    ~TransferEngine();

    int init(const std::string& metadata_conn_string,
             const std::string& local_server_name,
             const std::string& ip_or_host_name = "",
             uint64_t rpc_port = 12345);

    int init(const std::string& metadata_conn_string,
             const std::string& local_server_name,
             const std::string& ip_or_host_name, uint64_t rpc_port,
             const std::string& protocol);

    int freeEngine();

    Transport* installTransport(const std::string& proto, void** args);

    int uninstallTransport(const std::string& proto);

    std::string getLocalIpAndPort();

    int getRpcPort();

    bool isUsingTent() const { return use_tent_; }
    // Expose the internal TENT engine so callers (Store, TransferSubmitter)
    // can call tent::TransferEngine native API directly, bypassing the
    // compat-layer type conversion. Returns nullptr when not in TENT mode.
    std::shared_ptr<mooncake::tent::TransferEngine> getTentEngine() const {
        return use_tent_ ? impl_tent_ : nullptr;
    }

    // Configuration of the successfully initialized engine, for clients that
    // reuse it without repeating the metadata connection string.
    const std::string& getMetadataConnectionString() const {
        return metadata_conn_string_;
    }

    SegmentHandle openSegment(const std::string& segment_name);

    // Replace buffers with a snapshot of the segment's memory buffers.
    // Return 0 on success (including an empty segment), or a negative ERR_*.
    // On error, buffers is empty. Does not close the segment handle.
    int getSegmentBuffers(SegmentHandle handle,
                          std::vector<SegmentBufferInfo>& buffers);

    Status CheckSegmentStatus(SegmentID sid);

    int closeSegment(SegmentHandle handle);

    int removeLocalSegment(const std::string& segment_name);

    // Do not call concurrently with memory registration.
    int enableMemoryRegistrationReuse();

    // Register [addr, addr + length) for local and (when remote_accessible)
    // remote RDMA access.
    //
    // HugeTLB sub-views: RDMA transports that madvise the registered range
    // (RDMA transports call ibv_fork_init, whose MADV_DONTFORK the kernel
    // refuses to apply to a hugetlb VMA split inside a huge page) first try
    // the range as given. Only if that is rejected with EINVAL is the
    // registration retried over the enclosing huge pages. The resulting MR —
    // and the rkey/lkey handed to peers — therefore covers whole huge pages,
    // including padding outside [addr, addr + length). Access rights are
    // per-MR, not per-range: a peer that holds the key can address that
    // padding, which may contain application data that was never registered.
    // The published description advertises only the requested range, but that
    // is a cooperative boundary, not an enforced one. A caller unwilling to
    // expose neighbouring bytes must register the whole hugepage-aligned
    // mapping itself (whose sub-ranges it then owns exclusively) rather than
    // passing a sub-view.
    //
    // require_remote_export (TENT only) makes the registration fail unless the
    // range is published as a fabric export: no silent degradation to a
    // local-only buffer. The range is pinned to MNNVL, the only transport that
    // exports; every other registration keeps its normal routing. Removal of
    // such a range is staged: the range is drained first and a failed cleanup
    // is retried before the memory may be freed.
    //
    // This five-argument form is the long-standing exported symbol and stays
    // binary compatible: an already built native consumer keeps resolving it.
    int registerLocalMemory(void* addr, size_t length,
                            const std::string& location = kWildcardLocation,
                            bool remote_accessible = true,
                            bool update_metadata = true);

    // Remote-export registration. allocation_base/allocation_length describe
    // the VMM mapping that contains [addr, addr + length) as recorded by the
    // allocator that created it; pass zero for both to let the transport
    // discover the extent through the driver. A caller-owned HOST_NUMA VMM
    // mapping needs the recorded extent because cuMemGetAddressRange may not
    // report it.
    int registerLocalMemory(void* addr, size_t length,
                            const std::string& location, bool remote_accessible,
                            bool update_metadata, bool require_remote_export,
                            uint64_t allocation_base, size_t allocation_length);

    using OwnedBuffer = std::unique_ptr<void, void (*)(void*)>;
    // Takes ownership of an allocation after registerLocalMemory fails. Its
    // deleter runs immediately unless its base is still pending rollback.
    void releaseFailedRegistrationBuffer(OwnedBuffer buffer);

    // No new submissions may race quiesce/unregister/free. Requests still
    // waiting in the dispatcher queue are canceled rather than drained, and
    // every transport is quiesced, which is permanent for TCP and RDMA. Only
    // use it while tearing the engine down.
    int quiesce();

    // Drain only [addr, addr + length) for a live segment unmount: requests
    // touching the range are rejected, queued work for it is canceled, and
    // only the transport carrying it is drained. Other segments keep
    // transferring.
    int drainLocalMemoryRange(void* addr, size_t length);

    // Allocate shared memory that ShmTransport can export to same-host peers.
    // Requires ShmTransport (MC_FORCE_SHM=1 or installTransport("shm")).
    // Caller must registerLocalMemory before remote access. Returns nullptr
    // on failure. Default: POSIX /dev/shm. With
    // SharedMemoryOptions.use_hugepage and hugepage_size 2MB/512MB/1GB:
    // matching hugetlbfs (no silent tmpfs fallback).
    void* allocateSharedMemory(size_t length);
    void* allocateSharedMemory(size_t length, const SharedMemoryOptions& opt);

    int freeSharedMemory(void* addr);

    int unregisterLocalMemory(void* addr, bool update_metadata = true);

    // Strict WRITE submission that guarantees receiver-visible completion
    // (destination bytes are ready for the receiver to consume when the task
    // reports COMPLETED) and fails closed instead of silently downgrading.
    // Each routed transport validates whether it can provide this guarantee.
    // Currently classic TCP v2 opts in (its server applies payload bytes to
    // destination memory before sending the v2 completion ACK); other
    // transports (e.g. RDMA, SHM, NVLink) fail closed with
    // NotSupportedTransport until their visibility contracts are implemented
    // (see RFC #5768).
    //
    // Error taxonomy (all preflight errors return before mutating the batch):
    //   - NotImplemented: TENT backend or producer_event on classic TE.
    //   - NotSupportedTransport: any entry routes to a transport that does not
    //     support receiver-visible writes (or whose advertised transport is not
    //     installed locally).
    //   - ProtocolUnsupported: the routed transport supports receiver-visible
    //     writes, but the active protocol override (MC_TCP_PROTO=1) or a
    //     target peer's protocol version (tcp_proto_version < 2) does not. A
    //     legacy peer becomes eligible once upgraded and refreshed via
    //     syncSegmentCache().
    //   - InvalidArgument: invalid batch_id, non-WRITE opcode, missing/invalid
    //     target_id, or event-enabled batch constraint violation.
    //   - CompletionNotificationUnsupported: event-enabled batch when a routed
    //     transport does not publish batch completion counters.
    //   - TooManyRequests: batch capacity exceeded.
    //
    // Empty entries validate TENT, batch_id, and event-enabled constraints
    // before returning OK on a valid non-event classic batch without mutating
    // it (regardless of installed transports or MC_TCP_PROTO). Zero-length
    // entries still validate the route, WRITE opcode, and peer protocol
    // version, then complete locally (COMPLETED) without wire I/O. At dispatch
    // time, TcpTransport::startTransfer() re-checks peer protocol eligibility
    // and fails individual tasks (FAILED) if metadata downgraded after
    // preflight.
    Status submitReceiverVisibleWrite(
        BatchID batch_id, const std::vector<TransferRequest>& entries);

    Status submitTransfer(BatchID batch_id,
                          const std::vector<TransferRequest>& entries);

    using SubBatchRequestBuilder =
        std::function<std::vector<TransferRequest>(size_t begin, size_t end)>;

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

    struct ScatterTransferRange {
        TransferRequest::OpCode opcode;
        std::string remote_segment;
        uint64_t remote_base_offset;
        size_t remote_size;
        void* local_buffer;
        size_t local_capacity;
        std::span<const size_t> local_offsets;
        std::span<const size_t> remote_offsets;
        std::span<const size_t> lengths;
        std::function<void(size_t, const Status&)> on_fragment_complete;
        int intent_type = 0;
    };

    class ScatterTransferOperation {
       public:
        ScatterTransferOperation(ScatterTransferOperation&&) noexcept;
        ScatterTransferOperation& operator=(
            ScatterTransferOperation&&) noexcept;

        // Destruction waits for physical completion before releasing state.
        ~ScatterTransferOperation();

        ScatterTransferOperation(const ScatterTransferOperation&) = delete;
        ScatterTransferOperation& operator=(const ScatterTransferOperation&) =
            delete;

        // Single-consumer operation: do not wait concurrently or from a
        // fragment completion callback.
        Status wait();

        // A wait timeout does not cancel the transfer. Keep this operation and
        // its CPU/GPU buffers alive until a later wait reaches completion.
        Status waitFor(std::chrono::nanoseconds timeout);

       private:
        class Impl;
        explicit ScatterTransferOperation(std::unique_ptr<Impl> impl);
        std::unique_ptr<Impl> impl_;
        friend class TransferEngine;
    };

    // Under TENT, scatter pins a direct transport route that supports
    // post-submit cancellation. Non-cancellable and staged routes are
    // rejected before transport work is published; runtime queue admission
    // and automatic failover are not used for this operation.
    ScatterTransferOperation submitScatter(
        const std::vector<ScatterTransferRange>& ranges);
    Status transferScatter(const std::vector<ScatterTransferRange>& ranges);

    Status submitTransferWithNotify(BatchID batch_id,
                                    const std::vector<TransferRequest>& entries,
                                    TransferMetadata::NotifyDesc notify_msg);

#ifdef ENABLE_MULTI_PROTOCOL
    // Multi-protocol API
    // Supports registering memory for multiple protocols (CXL, TCP / RDMA)
    int mp_registerLocalMemory(
        std::unordered_map<std::string, std::vector<RegisteredBuffer>>&
            buffer_map);

    int mp_unregisterLocalMemory(
        std::unordered_map<std::string, std::vector<RegisteredBuffer>>&
            buffer_map);

    Status mp_submitTransfer(BatchID batch_id,
                             const std::vector<TransferRequest>& entries,
                             std::string& proto);

    Status mp_submitTransferWithNotify(
        BatchID batch_id, const std::vector<TransferRequest>& entries,
        TransferMetadata::NotifyDesc notify_msg, std::string& proto);
#endif

    int registerLocalMemoryBatch(const std::vector<BufferEntry>& buffer_list,
                                 const std::string& location);

    int unregisterLocalMemoryBatch(const std::vector<void*>& addr_list);

    BatchID allocateBatchID(size_t batch_size);

    // An OK or BatchCleanupDeferred return invalidates batch_id. A deferred
    // cleanup means in-flight transport work may still own transfer buffers.
    Status freeBatchID(BatchID batch_id);

    // Best-effort cancellation of a live batch. Classic TE returns OK and
    // closes the batch to new submissions. Only RDMA observes the flag:
    // unposted slices finish as FAILED and posted WRs can still complete.
    // Other transports continue normally. TENT returns NotImplemented.
    // Serialize with submit/free. Drain every task before reusing buffers
    // or calling freeBatchID. Repeated cancellation is safe.
    Status cancelBatch(BatchID batch_id);

    int getNotifies(std::vector<TransferMetadata::NotifyDesc>& notifies);

    // RDMA success means queued on the notification QP, not remote delivery.
    // Completion errors are processed asynchronously; TCP fallback is sync.
    int sendNotifyByID(SegmentID target_id,
                       TransferMetadata::NotifyDesc notify_msg);

    int sendNotifyByName(std::string remote_agent,
                         TransferMetadata::NotifyDesc notify_msg);

    PeerLiveness probePeerAliveByID(SegmentID target_id);

    Status getTransferStatus(BatchID batch_id, size_t task_id,
                             TransferStatus& status);

    Status getTaskCongestionState(BatchID batch_id, size_t task_id,
                                  TaskCongestionState& state) const;

    Status getTaskCongestionDetail(BatchID batch_id, size_t task_id,
                                   TaskCongestionDetail& detail) const;

    Status getBatchTransferStatus(BatchID batch_id, TransferStatus& status);

    // TENT only. Order a non-default device stream behind all submitted tasks.
    // Once a transport wait starts, the batch stays sealed even on error.
    // If the call fails, check completion on the host before reusing buffers.
    Status waitBatchOnStream(BatchID batch_id, void* stream);

    // Engine-owned counter-mode eventfd for batch completion. -1 on
    // non-Linux, when eventfd() failed, or when this engine is the TENT
    // runtime. The caller may dup the fd. Destroying the engine closes
    // the original.
    //
    // A non-negative fd means the engine has a notification facility. It
    // does not mean a particular batch can finish without polling. Call
    // enableBatchCompletionNotification after allocateBatchID and before
    // the single submitTransfer. Only that opted-in, counter-capable path
    // writes the fd. See RFC #5164. Timeout still requires
    // getTransferStatus; an application deadline ends the wait only.
    int completionFd() const;

    // Opt in before the first submitTransfer. Fails when the facility is
    // unavailable, when slice timeouts require foreground polling, or when
    // the batch already has submitted tasks. A second submitTransfer on an
    // event-enabled batch is rejected.
    Status enableBatchCompletionNotification(BatchID batch_id);

    // Non-blocking drain of terminal batches. See BatchCompletion.
    // Does not free batch handles and does not send peer notify.
    // One caller at a time. Concurrent calls race the queue tail and
    // split one wake. CompletionNotificationUnsupported when
    // completionFd() is -1.
    Status drainCompletions(std::vector<BatchCompletion>& out);

    Status getNicLoadStats(std::vector<NicLoadStats>& stats) const;

    Transport* getTransport(const std::string& proto);

#if (defined(USE_CUDA) || defined(USE_MUSA) || defined(USE_MACA)) && \
    !defined(USE_CXI)
    // Device transport accessors (P2P + IBGDA).  Lazily created on first
    // call and owned by the TransferEngine.  These allow EP (and future
    // CPU-proxy paths) to obtain device transports from an engine instance
    // instead of calling the global factory functions directly.
    device::P2pTransport* getOrCreateP2pTransport(int num_ranks);
    device::RdmaTransport* getOrCreateRdmaTransport(
        const std::vector<std::string>& device_filter = {});
#endif
#ifdef USE_NCCL_DEVICE
    // NCCL is CUDA-only and independent of the host network transport.
    device::NcclTransport* getOrCreateNcclTransport();
#endif

    /**
     * @brief Check if TCP is the only installed host transport.
     *
     * When only TCP is available (no RDMA, NVLink, etc.), local memcpy is
     * preferred over TCP loopback for same-host transfers. POSIX SHM is
     * intra-node only and does not change this classification.
     */
    bool isTcpOnly() const;

    int syncSegmentCache(const std::string& segment_name = "");

    std::shared_ptr<TransferMetadata> getMetadata();

    bool checkOverlap(void* addr, uint64_t length);

    void setAutoDiscover(bool auto_discover);
    void setAutoDiscover(const AutoDiscoverConfig& config);

    // Overrides MC_RDMA_NOTIFY_ENABLED for the rdma and rdma_twosided
    // transports of this engine; without a call they follow the variable.
    // Must be called before init(); a later call logs an error and changes
    // nothing. Has no effect with TENT.
    void setRdmaNotifyEnabled(bool enabled);

    void* getBaseAddr();

    void setWhitelistFilters(std::vector<std::string>&& filters);

    int numContexts() const;

    std::shared_ptr<Topology> getLocalTopology();

    // String dump of the live local topology. Under TENT this is the native
    // {"nics","mems"} JSON (with rank0/1/2). Under classic TE it is the
    // priority-matrix JSON.
    std::string getLocalTopologyString();

    void enableGracefulShutdown();
    std::string showLinks(bool json = false) const;

    bool supportsParallelBatchSubmit(SegmentID peer) const;

    bool isBatchSubmitEligible(size_t count) const;

   private:
    struct TESubBatchAdapter;
    Status runParentBatch(size_t count, const SubBatchRequestBuilder& builder,
                          std::chrono::steady_clock::time_point deadline,
                          std::span<uint8_t> states, BatchTransferInfo& info,
                          BatchSubmitExecutor* executor);

    Status submitScatterTransfer(BatchID batch_id,
                                 const std::vector<TransferRequest>& entries);

    std::shared_ptr<mooncake::tent::Config> buildTentConfig(
        const std::string& metadata_conn_string,
        const std::string& local_server_name) const;

    std::shared_ptr<TransferEngineImpl> impl_;
    std::shared_ptr<BatchSubmitExecutor> batch_submit_executor_;
    std::shared_ptr<mooncake::tent::TransferEngine> impl_tent_;
    std::unique_ptr<Transport> tent_compat_transport_;
    std::mutex tent_compat_transport_mutex_;
    std::once_flag tent_compat_log_once_;
    std::shared_ptr<ShutdownToken> shutdown_token_;
    // Classic callers provide this through TransferEngine(auto_discover,
    // filter) before init() creates the native TENT engine.
    std::vector<std::string> tent_device_filter_;
    std::optional<bool> tent_rdma_notify_enabled_;
    std::string metadata_conn_string_;
    bool use_tent_{false};
    friend class TransferEngineImplTestPeer;
};
}  // namespace mooncake

#endif
