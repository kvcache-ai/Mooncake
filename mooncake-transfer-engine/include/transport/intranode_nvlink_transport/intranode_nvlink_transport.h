// Copyright 2024 KVCache.AI

#ifndef INTRANODE_NVLINK_TRANSPORT_H_
#define INTRANODE_NVLINK_TRANSPORT_H_

#include "cuda_alike.h"

#include <atomic>
#include <condition_variable>
#include <optional>
#include <thread>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <utility>

#include "common/hash_utils.h"
#include "topology.h"
#include "transfer_metadata.h"
#include "transport/intranode_nvlink_transport/alias_tracker.h"
#include "transport/transport.h"

namespace mooncake {

class TransferMetadata;

class IntraNodeNvlinkTransport : public Transport {
   public:
    IntraNodeNvlinkTransport();

    ~IntraNodeNvlinkTransport();

    // Caller must fence all transfers and prevent concurrent submissions.
    int resetPeerMappingsQuiescent(uint64_t peer_id);

    Status submitTransfer(BatchID batch_id,
                          const std::vector<TransferRequest>& entries) override;

    Status submitTransferTask(
        const std::vector<TransferTask*>& task_list) override;

    Status getTransferStatus(BatchID batch_id, size_t task_id,
                             TransferStatus& status) override;

    static void* allocatePinnedLocalMemory(size_t length);

    static void freePinnedLocalMemory(void* addr);

   protected:
    int install(std::string& local_server_name,
                std::shared_ptr<TransferMetadata> meta,
                std::shared_ptr<Topology> topo) override;

    int registerLocalMemory(void* addr, size_t length,
                            const std::string& location, bool remote_accessible,
                            bool update_metadata = true) override;

    int unregisterLocalMemory(void* addr, bool update_metadata = true) override;

    int unregisterLocalMemoryInternal(void* addr, bool update_metadata,
                                      bool defer_publish_to_caller);

    int registerLocalMemoryBatch(const std::vector<BufferEntry>& buffer_list,
                                 const std::string& location) override;

    int unregisterLocalMemoryBatch(
        const std::vector<void*>& addr_list) override;

    int relocateSharedMemoryAddress(uint64_t& dest_addr, uint64_t length,
                                    uint64_t target_id, int src_device = -1,
                                    Slice* slice = nullptr);

    const char* getName() const override { return "nvlink_intraNode"; }

   private:
    struct OpenedShmEntry {
        void* shm_addr;
        int device_id;
        std::atomic<uint64_t> pins{0};
        std::atomic<uint64_t> last_used_ns{0};
    };

    // The cache and retired list own the entries. A slice pins an entry
    // under remap_lock_ before taking its address out of the cache.
    struct PeerMapping {
        std::string shm_name;
        uint64_t length{0};
        std::unordered_map<int, std::unique_ptr<OpenedShmEntry>> by_device;
    };
    struct RetiredShmEntry {
        uint64_t target_id;
        std::unique_ptr<OpenedShmEntry> mapping;
    };
    using RemapKey = std::pair<uint64_t, uint64_t>;
    std::unordered_map<RemapKey, PeerMapping, PairHash> remap_entries_;
    RWSpinlock remap_lock_;
    // Serialize cache misses, retirement and close. Cache hits need only
    // remap_lock_, which is never held across a CUDA call.
    std::mutex import_mutex_;
    std::vector<RetiredShmEntry> retired_remap_entries_;

    Status submitCopies(const std::vector<TransferTask*>& tasks,
                        const TransferRequest* entries);
    static void releaseMapping(Slice* slice);
    bool reclaimMappings(uint64_t idle_ns, std::optional<uint64_t> peer_id);
    std::mutex reclaim_mutex_;
    std::condition_variable reclaim_cv_;
    bool stopping_{false};
    std::thread reclaim_thread_;

    std::mutex register_mutex_;
    SubAllocationAliasTracker alias_tracker_;
    // Local-only ranges retain the caller's address without an IPC handle.
    std::unordered_set<uint64_t> local_only_addrs_;
    // Aliases whose transport cleanup completed but whose engine-level retry
    // may still owe metadata publication. Keyed by the original alias, not by
    // the shared base, so siblings retain independent retry state.
    std::unordered_set<uint64_t> pending_republish_;
};

}  // namespace mooncake

#endif  // INTRANODE_NVLINK_TRANSPORT_H_
