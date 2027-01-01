// Copyright 2024 KVCache.AI

#ifndef NVLINK_TRANSPORT_H_
#define NVLINK_TRANSPORT_H_

#include "cuda_alike.h"

#include <atomic>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include <utility>
#include <optional>

#include "common/hash_utils.h"
#include "topology.h"
#include "transfer_metadata.h"
#include "transport/nvlink_transport/nvlink_host_numa_allocation.h"
#include "transport/transport.h"

namespace mooncake {

class TransferMetadata;
#ifdef USE_CUDA
namespace cuda_completion {
struct Completion;
}
#endif

// Backend-specific hooks for the CUDA-compatible IPC transport core.  The
// transfer bookkeeping and batched-copy algorithm stay in NvlinkTransport;
// vendors only decide which device owns an imported IPC mapping and which
// device stream submits a copy.
class GpuIpcTransportPolicy {
   public:
    virtual ~GpuIpcTransportPolicy() = default;

    virtual const char* protocol() const = 0;
    virtual const char* displayName() const = 0;

    virtual int selectStreamDevice(const void* local_buffer, const void* source,
                                   const void* destination) const = 0;

    // The legacy NVLink path submits one homogeneous batch on the stream
    // selected from its first local buffer.  MUSA can opt into per-device
    // grouping because its destination-owned stream rule may select a
    // different device for each entry.
    virtual bool groupTransfersByDevice() const { return false; }

    // CUDA's legacy path already runs with the caller's active device.  MUSA
    // needs an explicit guard around submit/query because the destination
    // stream can belong to another logical device.
    virtual bool requiresStreamDeviceGuard() const { return false; }

    // Classic CUDA opens peer IPC mappings on the local source buffer's device.
    // Policies with a different IPC ownership rule can retain their own guard.
    virtual bool useSourceDeviceForIpcOpen() const { return true; }

    // MUSA participates in the multi-protocol metadata format used alongside
    // TCP/RDMA.  Keep NVLink's legacy segment replacement behavior unchanged.
    virtual bool preserveExistingMetadata() const { return false; }

    // Resolve wildcard registrations to a vendor-specific location when the
    // runtime can identify the owning device. Legacy policies keep the
    // caller-provided location unchanged.
    virtual std::string normalizeMemoryLocation(
        const void* addr, const std::string& location) const {
        (void)addr;
        return location;
    }

    virtual cudaError_t openIpcMemHandle(void** address,
                                         cudaIpcMemHandle_t handle,
                                         const std::string& location,
                                         int& opened_device) const = 0;

    virtual cudaError_t closeIpcMemHandle(void* address,
                                          int opened_device) const = 0;

    // Return true when the policy submitted the whole copy group itself.  A
    // false return asks the shared core to use its CUDA-compatible fallback.
    // On a handled call, fail_index is count on success, an index when the
    // backend reports a partial parse failure, or SIZE_MAX for an unknown
    // failure.  Keeping this hook here lets MUSA use its low-CPU driver batch
    // API without duplicating the transfer bookkeeping in a second transport.
    virtual bool submitBatchCopies(const std::vector<void*>& srcs,
                                   const std::vector<void*>& dsts,
                                   const std::vector<size_t>& sizes,
                                   cudaStream_t stream,
                                   size_t& fail_index) const {
        (void)srcs;
        (void)dsts;
        (void)sizes;
        (void)stream;
        (void)fail_index;
        return false;
    }
};

class NvlinkTransport : public Transport {
   public:
    NvlinkTransport();

    ~NvlinkTransport();

    // Release active and retired peer mappings. The caller must fence all
    // transfers and prevent concurrent submissions or resets.
    // Returns -1 if a mapping is still pinned or failed to unmap. Retry
    // after draining copies. Successfully released mappings stay released.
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
    NvlinkTransport(std::shared_ptr<GpuIpcTransportPolicy> policy,
                    bool use_fabric_mem);

    // A peer buffer mapped into this process. Each slice pins the mapping it
    // copies through until the copy completes; reclaim skips pinned entries.
    struct OpenedShmEntry {
#ifdef USE_CUDA
        NvlinkTransport* owner{nullptr};
#endif
        void* shm_addr;
        uint64_t length;
        int device_id{-1};
        // Device whose context holds the mapping; unmapped from it too.
        int context_device{-1};
        std::atomic<uint64_t> last_used_ns{0};
        std::atomic<uint32_t> pin_count{0};
    };

    int install(std::string& local_server_name,
                std::shared_ptr<TransferMetadata> meta,
                std::shared_ptr<Topology> topo) override;

    int registerLocalMemory(void* addr, size_t length,
                            const std::string& location, bool remote_accessible,
                            bool update_metadata = true) override;

    // HOST_NUMA: false only removes the local descriptor. Complete cleanup
    // with true or a batch before releasing the owner. Drain transfers first.
    int unregisterLocalMemory(void* addr, bool update_metadata = true) override;

    int registerLocalMemoryBatch(const std::vector<BufferEntry>& buffer_list,
                                 const std::string& location) override;

    // Keep HOST_NUMA owners and their address ranges until the batch succeeds.
    int unregisterLocalMemoryBatch(
        const std::vector<void*>& addr_list) override;

    // On success *mapping is the peer mapping dest_addr now points into,
    // pinned until unpinMapping().
    int relocateSharedMemoryAddress(uint64_t& dest_addr, uint64_t length,
                                    uint64_t target_id, int src_device,
                                    OpenedShmEntry** mapping);

    static void unpinMapping(OpenedShmEntry* mapping);

    // Unmaps peer buffers that are unpinned and unused for at least idle_ns,
    // and replaced ones as soon as they are unpinned. A mapping keeps the
    // peer's memory allocated, so a peer that exits or unmounts a segment
    // gets it back only after every importer unmaps it.
    void reclaimIdleMappings(uint64_t idle_ns);

    const char* getName() const override { return policy_->protocol(); }

   private:
    friend class NvlinkTransportTestPeer;

    std::atomic_bool running_;

    using RemapKey = std::pair<uint64_t, uint64_t>;

    struct PeerMapping {
        std::string shm_name;
        uint64_t length{0};
        std::unordered_map<int, std::unique_ptr<OpenedShmEntry>> by_device;
    };

    struct RetiredShmEntry {
        uint64_t target_id;
        std::unique_ptr<OpenedShmEntry> mapping;
    };

    OpenedShmEntry* pinMapping(const RemapKey& key, const std::string& shm_name,
                               uint64_t length, int mapping_device);
    static void attachMapping(Slice* slice, OpenedShmEntry* mapping);
    static void unpinSliceMapping(Slice* slice);
    bool reclaimMappings(uint64_t idle_ns, std::optional<uint64_t> peer_id);
    // Returns false if the buffer is still mapped.
    bool unmapPeerBuffer(const OpenedShmEntry& entry);

    std::unordered_map<RemapKey, PeerMapping, PairHash> remap_entries_;
    // A replaced allocation leaves the lookup at once but stays mapped until
    // no copy pins it, so an in-flight copy never sees it unmapped.
    std::vector<RetiredShmEntry> retired_remap_entries_;
#ifdef USE_CUDA
    // A failed drain must outlive the slice, which is about to be reused.
    void retryPendingDrains(bool shutdown);
    std::mutex drain_mutex_;
    std::vector<std::pair<OpenedShmEntry*, cuda_completion::Completion*>>
        pending_drains_;
#endif
    RWSpinlock remap_lock_;
    // Serializes imports with reclaim, so their driver calls run outside
    // remap_lock_ and a buffer is never re-imported while it is unmapped.
    std::mutex import_mutex_;

    uint64_t remap_idle_ns_;
    std::thread reclaim_thread_;
    std::mutex reclaim_mutex_;
    std::condition_variable reclaim_cv_;
    bool reclaim_stop_{false};
    bool use_fabric_mem_;
    std::shared_ptr<GpuIpcTransportPolicy> policy_;

    std::mutex register_mutex_;
#if MOONCAKE_NVLINK_HOST_NUMA_ENABLED
    using AddLocalMemoryBufferOp = std::function<int(const BufferDesc&, bool)>;
    using RemoveLocalMemoryBufferOp = std::function<int(void*, bool)>;
    using UpdateLocalSegmentDescOp = std::function<int()>;

    struct HostNumaRegistration {
        CUmemGenericAllocationHandle handle{};
        NvlinkHostNumaAllocation::DriverApi api;
        size_t length = 0;
        bool registration_succeeded = false;
        bool handle_owned = false;
        bool metadata_removed_locally = true;
        bool metadata_cleanup_complete = true;
    };
    std::unordered_map<void*, HostNumaRegistration>
        host_numa_registration_handles_;

    // A missing result means the range belongs to the legacy path.
    std::optional<int> registerHostNumaMemoryLocked(
        void* addr, size_t length, const std::string& location,
        bool update_metadata, const AddLocalMemoryBufferOp& add_buffer,
        const RemoveLocalMemoryBufferOp& remove_buffer,
        const UpdateLocalSegmentDescOp& update_segment);
    int unregisterHostNumaMemoryBatchLocked(
        const std::vector<void*>& addr_list,
        const RemoveLocalMemoryBufferOp& remove_buffer,
        const UpdateLocalSegmentDescOp& update_segment);
    int unregisterHostNumaMemoryLocked(
        void* addr, bool update_metadata,
        const RemoveLocalMemoryBufferOp& remove_buffer,
        const UpdateLocalSegmentDescOp& update_segment);
#endif
};

}  // namespace mooncake

#endif  // NVLINK_TRANSPORT_H_
