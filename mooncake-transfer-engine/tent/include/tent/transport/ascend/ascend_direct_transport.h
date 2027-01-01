// Copyright 2026 KVCache.AI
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

#ifndef ASCEND_DIRECT_TRANSPORT_H_
#define ASCEND_DIRECT_TRANSPORT_H_

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "tent/runtime/control_plane.h"
#include "tent/runtime/transport.h"
#include "tent/transport/ascend/hixl_engine.h"
#include "tent/transport/ascend/local_copy_engine.h"
#include "tent/transport/ascend/resource_config.h"
#include "tent/transport/ascend/shared_host_mapper.h"
#include "transport/ascend_transport/ascend_direct_transport/host_memory_pin.h"
#include "ascend_affinity.h"

namespace mooncake {
namespace tent {

struct HixlTask {
    Request request;
    // Published by a transfer worker and read by the poller. status_word,
    // transferred_bytes and req_handle are always accessed with the GCC
    // __atomic builtins (the generic __atomic_load/__atomic_store for the enum
    // field, the _n forms for the integer and pointer; the fields keep their
    // plain types so HixlTask stays movable inside std::vector): a worker
    // stores a terminal status with release ordering, the poller loads it with
    // acquire ordering, and the success path publishes req_handle last so the
    // fields written before it are visible when it is read.
    volatile TransferStatusEnum status_word = TransferStatusEnum::PENDING;
    volatile size_t transferred_bytes = 0;
    void* req_handle = nullptr;
    uint64_t batch_size = 0;
    // Index into HixlSubBatch::remote_names (0 = empty) so large batches do not
    // heap-allocate one std::string per slice.
    uint32_t remote_hixl_idx = 0;
    // Steady-clock nanoseconds. accepted_time_ns is taken by the submitter, so
    // a task that never reaches a transfer worker still times out.
    // start_time_ns is the start of the group deadline: the publisher stamps it
    // with accepted_time_ns so a submit that consumed most of the timeout does
    // not restart the budget once HIXL (or the copy engine) accepted the group.
    // Both use the same monotonic clock as the poll cache and the timeout
    // checks.
    int64_t accepted_time_ns = 0;
    int64_t start_time_ns = 0;
    size_t local_engine_idx = 0;
    bool local_copy = false;
    // Set (under req_mutex_) by a transfer worker or by startLocalCopy when the
    // task is claimed for an issued request, and cleared by submitTransferTasks
    // when the task slot is (re)used. While it is set the task is about to be
    // or already is part of a request that writes the caller's buffers, so the
    // queued-task timeout in getTransferStatus() must not publish a terminal
    // status for it: it stays PENDING until the group handle is published and
    // is then tracked like every other submitted task. Guarded by req_mutex_;
    // never read or written without it.
    bool submission_claimed = false;
    // Index into HixlSubBatch::completion_groups for native ACL records.
    static constexpr size_t kNoCompletionGroup = SIZE_MAX;
    size_t completion_group = kNoCompletionGroup;
    // Non-null for a transfer to a peer host buffer imported as a shared
    // memfd: the ACL local copy engine copies to/from this mapped address.
    void* mapped_remote_addr = nullptr;
    // Covering remote buffer bounds [remote_buf_addr, remote_buf_end) used by
    // issueGroup() so adjacent op coalescing never spans across two distinct
    // remote RegisterMem / MR boundaries.
    uint64_t remote_buf_addr = 0;
    uint64_t remote_buf_end = 0;
};

struct HixlSubBatch : public Transport::SubBatch {
    std::vector<HixlTask> task_list;
    // Each ACL submission owns one event per participating stream. Keep
    // them until freeSubBatch even after polling releases the copy request.
    struct CompletionGroup {
        // A batch can outlive uninstall and still needs the original context.
        std::shared_ptr<LocalCopyEngine> owner;
        std::vector<aclrtEvent> events;
    };
    std::vector<CompletionGroup> completion_groups;
    // Interned remote HIXL engine names referenced by HixlTask::remote_hixl_idx
    // (index 0 is always empty string).
    std::vector<std::string> remote_names;
    size_t max_size = 0;
    // Groups handed to a transfer worker that has not finished with them yet.
    std::atomic<int> pending_submits{0};
    // Groups currently tracked in groups_ whose GroupState::tasks holds
    // pointers into task_list. Must reach 0 (or be detached under req_mutex_)
    // before deallocating this sub-batch.
    std::atomic<int> active_groups{0};
    size_t size() const override { return task_list.size(); }

    uint32_t internRemoteName(const std::string& name) {
        if (name.empty()) {
            return 0;
        }
        if (remote_names.empty()) {
            remote_names.emplace_back();
        }
        for (size_t i = 1; i < remote_names.size(); ++i) {
            if (remote_names[i] == name) {
                return static_cast<uint32_t>(i);
            }
        }
        remote_names.push_back(name);
        return static_cast<uint32_t>(remote_names.size() - 1);
    }

    const std::string& remoteName(uint32_t idx) const {
        static const std::string kEmpty;
        return idx < remote_names.size() ? remote_names[idx] : kEmpty;
    }
};

class AscendDirectTransportTestPeer;

class AscendDirectTransport : public Transport {
   public:
    AscendDirectTransport();
    ~AscendDirectTransport() override;

    Status install(std::string& local_segment_name,
                   std::shared_ptr<ControlService> metadata,
                   std::shared_ptr<Topology> local_topology,
                   std::shared_ptr<Config> conf = nullptr) override;

    Status uninstall() override;
    Status quiesce() override;

    Status allocateSubBatch(SubBatchRef& batch, size_t max_size) override;
    Status freeSubBatch(SubBatchRef& batch) override;

    Status submitTransferTasks(
        SubBatchRef batch, const std::vector<Request>& request_list) override;

    Status getTransferStatus(SubBatchRef batch, int task_id,
                             TransferStatus& status) override;

    Status validateSubBatchStreamWait(SubBatchRef batch,
                                      void* stream) const override;
    Status waitSubBatchOnStream(SubBatchRef batch, void* stream) override;

    Status addMemoryBuffer(BufferDesc& desc,
                           const MemoryOptions& options) override;
    Status addMemoryBuffer(std::vector<BufferDesc>& desc_list,
                           const MemoryOptions& options) override;
    Status removeMemoryBuffer(BufferDesc& desc) override;

    const char* getName() const override { return "ascend_direct"; }
    bool supportNotification() const override { return false; }

   private:
    struct PreparedRequest {
        Request request;
        size_t local_engine_idx = 0;
        const std::string* remote_hixl = nullptr;
        // True when the remote target buffer is a shared memfd mapped into
        // this process, so the ACL local copy engine performs the copy.
        bool shm_local = false;
        void* mapped_remote_addr = nullptr;
        uint64_t remote_buf_addr = 0;
        uint64_t remote_buf_end = 0;
    };

    // Handles from HixlEngine (e.g. sequential RoCE TransferReq IDs 0x1, 0x2,
    // ...) and LocalCopyEngine (monotonic synthetic handles 0x1, 0x2, ...) live
    // in independent per-engine namespaces. Keying groups_ on (handle,
    // engine_idx, local_copy) prevents concurrent groups from colliding.
    struct GroupKey {
        void* handle = nullptr;
        size_t engine_idx = 0;
        bool local_copy = false;

        bool operator==(const GroupKey& other) const {
            return handle == other.handle && engine_idx == other.engine_idx &&
                   local_copy == other.local_copy;
        }
    };

    struct GroupKeyHash {
        size_t operator()(const GroupKey& key) const noexcept {
            size_t h = std::hash<void*>{}(key.handle);
            h ^= std::hash<size_t>{}(key.engine_idx) + 0x9e3779b97f4a7c15ULL +
                 (h << 6) + (h >> 2);
            h ^= static_cast<size_t>(key.local_copy) + 0x9e3779b97f4a7c15ULL +
                 (h << 6) + (h >> 2);
            return h;
        }
    };

    struct GroupState {
        TransferStatusEnum status = TransferStatusEnum::PENDING;
        size_t engine_idx = 0;
        std::string remote;
        bool counted = false;
        bool local_copy = false;
        // True while failEntireRoute(..., disconnect=true) is running
        // disconnectOnTimeout() outside req_mutex_. Keeps tasks PENDING and
        // inflight_ pinned until Disconnect finishes aborting device DMA.
        bool disconnecting = false;
        // Last HIXL status query on the steady clock in nanoseconds, used to
        // collapse the per-task polls of one request into one query per short
        // window. Must not come from CLOCK_REALTIME.
        int64_t last_poll_ns = 0;
        HixlSubBatch* owner_batch = nullptr;
        std::vector<HixlTask*> tasks;
    };

    Status initEngines();
    void finalizeEngines();
    void startPools(const std::vector<std::vector<int>>& engine_cpus);
    void stopPools();
    Status publishLocalEngines();
    size_t currentEngineIndex() const;
    bool isLocalRoute(size_t engine_idx, const std::string& remote_hixl) const;
    bool isSameHostSegment(const SegmentDesc& desc,
                           const HixlNameResolver& resolver) const;
    struct SegmentResolveCache {
        size_t last_remote_buf_idx = 0;
        size_t shm_local_engine_idx = 0;
        uint64_t shm_buf_addr = 0;
        uint64_t shm_buf_length = 0;
        void* shm_local_base = nullptr;
        size_t route_local_engine_idx = 0;
        uint64_t route_buf_addr = 0;
        uint64_t route_buf_length = 0;
        const std::string* route_remote_hixl = nullptr;
    };

    Status resolveRequestWithSegment(const Request& request,
                                     PreparedRequest& prepared,
                                     SegmentDesc* desc, size_t local_engine_idx,
                                     HixlNameResolver& resolver,
                                     bool& resolver_initialized,
                                     bool& same_host,
                                     std::vector<size_t>& candidate_scratch,
                                     SegmentResolveCache& cache) const;
    const std::string& selectRemoteHixl(const HixlNameResolver& resolver,
                                        uint64_t dest_addr, size_t length,
                                        size_t local_engine_idx,
                                        std::vector<size_t>& candidate_scratch,
                                        bool same_host = true) const;
    void startGroup(HixlSubBatch* batch, const std::string& remote_hixl,
                    size_t local_engine_idx, bool write,
                    std::vector<HixlTask*> tasks);
    void issueGroup(HixlSubBatch* batch, const std::string& remote_hixl,
                    size_t local_engine_idx, bool write,
                    const std::vector<HixlTask*>& tasks);
    void startLocalCopy(HixlSubBatch* batch, size_t local_engine_idx,
                        bool write, std::vector<HixlTask*> tasks,
                        bool use_mapped_remote = false);
    void failLocalCopyStream(size_t engine_idx, void* handle);
    void markGroupHandles(size_t engine_idx, const std::vector<void*>& handles,
                          TransferStatusEnum status);
    bool finalizeGroupLocked(const GroupKey& key,
                             TransferStatusEnum terminal_status,
                             void** local_release_handle = nullptr,
                             size_t* local_release_engine = nullptr,
                             bool allow_disconnecting = false);
    // Marks the tasks that are still PENDING as FAILED and gives the group
    // reservation back. Used when a transfer worker aborts before it publishes
    // its group (for example when issueGroup throws).
    void abandonGroup(const std::vector<HixlTask*>& tasks);
    // Marks every group of one route terminal. disconnect=true tears down the
    // HIXL session of that peer BEFORE publishing TIMEOUT or releasing
    // inflight_: a timed-out transfer has no cancel API, so Disconnect is what
    // aborts its in-flight DMA before callers can reuse buffers or uninstall()
    // can destroy engines_. FAILED and local-copy routes pass false.
    void failEntireRoute(size_t engine_idx, const std::string& remote,
                         TransferStatusEnum status, bool disconnect);
    void releaseInflight(int n = 1);

    friend class AscendDirectTransportTestPeer;

    // Monotonic instance ID used to key the thread-local poll cache without
    // ABA collisions if a destroyed transport's address is later reused.
    const uint64_t transport_id_;
    bool installed_{false};
    std::string local_segment_name_;
    std::string local_boot_id_;
    std::string local_machine_id_;
    std::string local_host_ip_;
    std::shared_ptr<Topology> local_topology_;
    std::shared_ptr<ControlService> metadata_;
    std::shared_ptr<Config> conf_;
    AscendDirectOptions options_;
    std::map<std::string, std::string> init_options_;
    int64_t transfer_timeout_ns_{0};

    std::vector<std::unique_ptr<HixlEngine>> engines_;
    std::vector<int32_t> engine_physical_ids_;
    std::vector<std::shared_ptr<LocalCopyEngine>> local_copies_;
    // Serialize publication, recovery and wait enqueue per device. Acquire
    // before either the engine lock or req_mutex_.
    std::deque<std::mutex> local_copy_mutexes_;
    // Indexed like engines_: workers that hand remote groups to HIXL, and the
    // workers a local copy spreads its streams over.
    std::vector<std::unique_ptr<AscendThreadPool>> transfer_pools_;
    std::vector<std::unique_ptr<AscendThreadPool>> copy_pools_;

    // Maps peer shared host segments on demand. Mutable because
    // resolveRequestWithSegment
    // is const: importing a mapping is a cache fill, not a logical change.
    mutable SharedHostMapper shared_host_mapper_;
    // ASCEND_USE_SHMEM is read once at install(); when off, no buffer can
    // carry a removable memfd handle, so skip the per-request mapper probe.
    bool use_shmem_{false};
    // ASCEND_STANDALONE_PAIRWISE, read once at install(). Default off.
    bool standalone_pairwise_{false};
    bool dual_engine_{false};
    // Test-only fault injection and inert unless the test peer sets it (no
    // production caller): startLocalCopy() then treats publishing the group as
    // failed (as if groups_.emplace() threw under memory pressure), so the
    // abort-before-release cleanup for a copy request whose handle was never
    // published stays covered. Set through
    // AscendDirectTransportTestPeer::failNextLocalCopyPublish().
    bool fail_local_copy_publish_{false};

    std::mutex req_mutex_;
    std::unordered_map<GroupKey, GroupState, GroupKeyHash> groups_;
    std::map<std::pair<size_t, std::string>, std::vector<void*>> route_groups_;

    struct LocalMemRange {
        uint64_t length = 0;
        bool is_host = false;
    };

    struct LocalRangeSnapshotEntry {
        uint64_t addr = 0;
        uint64_t length = 0;
        bool is_host = false;
    };

    mutable std::mutex local_mem_mutex_;
    std::unordered_map<uint64_t, LocalMemRange> local_mem_ranges_;
    std::shared_ptr<const std::vector<LocalRangeSnapshotEntry>>
        local_ranges_snapshot_;
    std::unordered_map<uint64_t, HostPinHandle> addr_to_host_pins_;

    void rebuildLocalRangesSnapshotLocked();
    std::shared_ptr<const std::vector<LocalRangeSnapshotEntry>>
    localRangesSnapshot() const;

    void pinHostMemoryForAddrLocked(void* addr, size_t length,
                                    void* acl_context);
    void releaseHostPinLocked(uint64_t addr);
    void releaseAllHostPins();

    std::mutex inflight_mu_;
    std::condition_variable inflight_cv_;
    std::atomic<int> inflight_{0};

    // Bounded pool of cleared HixlSubBatch instances so repeated large batches
    // reuse warm task_list capacity instead of triggering mmap/page-fault/
    // munmap churn on every allocateSubBatch/freeSubBatch cycle.
    static constexpr size_t kMaxRecycledSubBatches = 16;
    static constexpr size_t kMaxRecycledSubBatchCapacity = 262144;
    std::mutex sub_batch_pool_mutex_;
    bool sub_batch_pool_closed_{true};
    std::vector<HixlSubBatch*> free_sub_batches_;
    void clearSubBatchPool();
};

class AscendDirectTransportTestPeer {
   public:
    static const AscendDirectOptions& options(
        const AscendDirectTransport& transport) {
        return transport.options_;
    }

    static const std::map<std::string, std::string>& initOptions(
        const AscendDirectTransport& transport) {
        return transport.init_options_;
    }

    static size_t engineCount(const AscendDirectTransport& transport) {
        return transport.engines_.size();
    }

    static const std::string& engineName(const AscendDirectTransport& transport,
                                         size_t idx) {
        return transport.engines_.at(idx)->name();
    }

    static int inflight(const AscendDirectTransport& transport) {
        return transport.inflight_.load();
    }

    static bool installed(const AscendDirectTransport& transport) {
        return transport.installed_;
    }

    // Makes the next local copy group publication fail once.
    static void failNextLocalCopyPublish(AscendDirectTransport& transport) {
        transport.fail_local_copy_publish_ = true;
    }
};

}  // namespace tent
}  // namespace mooncake

#endif  // ASCEND_DIRECT_TRANSPORT_H_
