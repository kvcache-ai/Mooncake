// Copyright 2025 Huawei Technologies Co., Ltd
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

#ifndef TRANSFER_EXECUTOR_BASE_H
#define TRANSFER_EXECUTOR_BASE_H

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include <acl/acl.h>
#include "hixl_compat.h"

#include "transport/transport.h"
#include "transport/ascend_transport/ascend_direct_transport/host_memory_pin.h"
#include "transfer_metadata.h"

namespace mooncake {

class LocalCopyEngine;
class SharedHostMapper;

/**
 * TransferExecutorBase: Base class with common ADXL logic shared by
 * sync and async transfer. Holds engines, connection state, memory
 * registration, and connect/disconnect.
 */
class TransferExecutorBase {
   public:
    struct ExecuteResult {
        int ret = 0;
        hixl::Status status = hixl::SUCCESS;
        bool retryable = false;
    };

    struct InitParams {
        std::shared_ptr<TransferMetadata> metadata;
        std::vector<std::string> local_adxl_engine_names;
        std::vector<aclrtContext> local_engine_contexts;
        std::vector<int32_t> local_engine_device_ids;
        int32_t base_port = 20000;
        int32_t connect_timeout = 10000;
        int32_t transfer_timeout = 10000;
        bool use_async_transfer = false;
        bool auto_connect = false;
        bool use_short_connection = false;
        bool use_buffer_pool = false;
        bool agent_mode = false;
        bool roce_mode = false;
        bool use_fabric_mem = false;
        bool client_server_mode = false;
    };

    explicit TransferExecutorBase(const InitParams& params);
    virtual ~TransferExecutorBase();

    static std::unique_ptr<TransferExecutorBase> Create(
        const InitParams& params);

    virtual int initialize() = 0;
    virtual void finalize() = 0;
    virtual ExecuteResult execute(
        size_t local_engine_idx, const std::string& target_adxl_engine_name,
        hixl::TransferOp operation, std::vector<Transport::Slice*>& slice_list,
        const std::shared_ptr<TransferMetadata::SegmentDesc>&
            target_segment_desc = nullptr) = 0;

    // Runs one group of slices that already share a target engine. Every
    // dispatcher splits by target engine before it queues a group, so this is
    // the single execution entry: a group is looked up and dispatched once,
    // on the worker that runs it.
    void processGroupedSliceList(std::vector<Transport::Slice*> slice_list,
                                 bool skip_local_copy_check = false);

    // Splits slices that share a target segment into one group per target
    // adxl engine. A store process that owns several NPUs publishes them all
    // under one segment, so a dispatcher that stops at the segment would drive
    // those engines one after another from a single thread.
    std::vector<std::vector<Transport::Slice*>> splitByTargetEngine(
        std::vector<Transport::Slice*> slice_list);

    struct LocalCopyBatch {
        size_t local_engine_idx = 0;
        Transport::TransferRequest::OpCode opcode =
            Transport::TransferRequest::READ;
        std::vector<Transport::Slice*> slices;
        std::vector<void*> dest_addrs;
    };

    // Partitions `slice_list` into merged local-copy batches (one per
    // (local_engine_idx, opcode, mapped_shm), combining slices across multiple
    // segments/endpoints so standalone SHMEM submits once instead of splitting
    // per target engine) and remaining remote slices that still need ADXL.
    void extractLocalCopyBatches(std::vector<Transport::Slice*>&& slice_list,
                                 std::vector<LocalCopyBatch>& local_batches,
                                 std::vector<Transport::Slice*>& remote_slices);

    // Executes one pre-merged LocalCopyBatch directly on LocalCopyEngine.
    void executeLocalCopyBatch(const LocalCopyBatch& batch);

    // Forwards to LocalCopyEngine::SetTaskRunner.
    void setLocalCopyTaskRunner(
        std::function<void(std::function<void()>)> runner,
        size_t worker_concurrency = 0);

    // Polls pending local-copy groups from the transport's status path.
    // Returns true if at least one engine had pending work and was polled.
    bool pollLocalCopies();

    int registerMem(void* addr, size_t length, hixl::MemType mem_type,
                    bool use_buffer_pool, bool remote_accessible,
                    const std::vector<size_t>& target_engine_indices = {});
    int deregisterMem(void* addr);
    // Drop every recorded Adxl peer. 0 means the table is empty afterward.
    // Non-zero means at least one Disconnect failed and that peer was kept.
    int disconnectAllPeers();

    const size_t getNumEngines() const { return adxl_engines_.size(); }
    const std::vector<aclrtContext>& getLocalEngineContexts() const {
        return local_engine_contexts_;
    }
    bool getUseBufferPool() const { return params_.use_buffer_pool; }

    static void ParseExecutorEnvIntoInitParams(InitParams& params);

   protected:
    int initEngines();
    void cleanupConnections();
    void finalizeEngines();
    void disconnectAllForEngine(size_t engine_idx);
    void recordConnectedSegment(size_t engine_idx, const std::string& remote);
    void forgetConnectedSegment(size_t engine_idx, const std::string& remote);

    int checkAndConnect(size_t engine_idx,
                        const std::string& target_adxl_engine_name);
    int disconnect(size_t engine_idx,
                   const std::string& target_adxl_engine_name,
                   int32_t timeout_in_millis);
    std::optional<size_t> resolveTargetEndpointIndex(
        const std::shared_ptr<TransferMetadata::SegmentDesc>& segment_desc,
        uint64_t dest_addr, size_t length, size_t local_engine_idx) const;
    std::string resolveTargetAdxlEngineName(
        const std::shared_ptr<TransferMetadata::SegmentDesc>& segment_desc,
        uint64_t dest_addr, size_t length, size_t local_engine_idx) const;
    std::vector<hixl::TransferOpDesc> buildMergedOpDescs(
        const std::vector<Transport::Slice*>& slice_list,
        const std::shared_ptr<TransferMetadata::SegmentDesc>&
            target_segment_desc = nullptr) const;
    // Fills `dest_addrs` with every slice's destination rebased onto this
    // process's address space, and returns true when all of them resolved.
    // On false the caller must use adxl: a partially translated group cannot
    // be copied, because the untranslated slices point into another process.
    bool resolveLocalCopyDestinations(
        const std::shared_ptr<TransferMetadata::SegmentDesc>& segment_desc,
        const std::vector<Transport::Slice*>& slice_list,
        std::vector<void*>& dest_addrs, void* acl_context = nullptr);

    // Async executor waits until every submitted task has finished and the
    // query thread has returned from its follow-up Disconnect. The sync
    // executor has no such work left once the active-sync count reaches 0.
    virtual void drainInFlightTransfers() {}

    InitParams params_;
    // One instance per local engine: it owns that engine's ACL context, copy
    // streams and in-flight groups, so Copy()/Poll() need no device lookup.
    std::vector<std::unique_ptr<LocalCopyEngine>> local_copy_engines_;
    // Imports host segments owned by other processes on this machine.
    // Installed for non-fabric engines. A transfer uses it only when the
    // destination buffer advertises a shared memfd handle.
    std::unique_ptr<SharedHostMapper> shared_host_mapper_;
    // ASCEND_USE_SHMEM is read once. When off, no buffer carries a memfd
    // handle, so the per-slice mapper probe can be skipped entirely.
    bool use_shmem_{false};
    std::vector<std::shared_ptr<hixl::Hixl>> adxl_engines_;
    std::vector<aclrtContext> local_engine_contexts_;
    // Captured during initialization; dispatch threads need no ACL context.
    std::vector<int32_t> local_engine_physical_ids_;
    std::string local_boot_id_;
    std::string local_host_ip_;
    mutable std::mutex mem_handle_mutex_;

    std::unordered_map<size_t, std::set<std::string>> connected_segments_;
    std::mutex connection_mutex_;

    // One disconnectAllPeers() at a time. finalize() takes it as well, so
    // teardown cannot stop the query thread or destroy engines until the
    // call returns.
    std::mutex disconnect_all_mutex_;

    // Bit 63 is set by quiesceSyncTransfers() and cleared by
    // resumeSyncTransfers() after the peer walk. The low 63 bits count
    // execute() and local Copy() calls still inside the caller. The hot path
    // claims a slot, or sees that new work must fail, with one load and a CAS.
    std::atomic<uint64_t> transfer_lifecycle_state_{0};
    // Held by disconnectAllPeers() while it waits for the count to reach 0.
    // The transfer that drops the count to 0 while the bit is set holds it
    // only long enough to notify.
    std::mutex transfer_lifecycle_cv_mutex_;
    std::condition_variable transfer_lifecycle_cv_;

    std::shared_ptr<TransferMetadata> metadata_;

   private:
    using EngineMemHandle = std::pair<size_t, hixl::MemHandle>;

    // False means peers are quiesced and the caller must fail the slices.
    // True owns one active-sync slot and must be paired with endSyncTransfer().
    bool beginSyncTransfer();
    void endSyncTransfer();
    void beginLocalCopyPollTrack();
    void endLocalCopyPollTrack();
    // Sets the quiesce bit and waits until every slot taken above is released.
    void quiesceSyncTransfers();
    void resumeSyncTransfers();

    void rollbackRegisteredMem(
        void* addr, const std::vector<EngineMemHandle>& registered_mem_handles);
    void pinHostMemoryForAddrLocked(void* addr, size_t length,
                                    void* acl_context);
    void releaseHostPinLocked(void* addr);
    void releaseAllHostPins();
    // Polls device-copy groups until none remain. Call only after every
    // Copy() counted in transfer_lifecycle_state_ has returned.
    void drainLocalCopies();
    void rebuildLocalRangesSnapshotLocked();
    std::map<void*, std::vector<EngineMemHandle>> addr_to_mem_handles_;
    std::unordered_map<void*, uint64_t> addr_to_mem_lengths_;
    std::shared_ptr<const std::vector<std::pair<uint64_t, uint64_t>>>
        local_ranges_snapshot_;
    std::map<void*, HostPinHandle> addr_to_host_pins_;
    // Tracks whether any LocalCopyEngine may have pending async work.
    // Bit 0: maybe_pending; bits 1..31: active Copy() calls; bits 32..63:
    // epoch.
    std::atomic<uint64_t> local_copy_poll_state_{0};
};

}  // namespace mooncake

#endif  // TRANSFER_EXECUTOR_BASE_H
