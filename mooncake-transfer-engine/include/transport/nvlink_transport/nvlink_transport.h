// Copyright 2024 KVCache.AI

#ifndef NVLINK_TRANSPORT_H_
#define NVLINK_TRANSPORT_H_

#include "cuda_alike.h"

#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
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

    int relocateSharedMemoryAddress(uint64_t& dest_addr, uint64_t length,
                                    uint64_t target_id, int src_device = -1);

    const char* getName() const override { return policy_->protocol(); }

   private:
    friend class NvlinkTransportTestPeer;

    std::atomic_bool running_;

    struct OpenedShmEntry {
        void* shm_addr;
        uint64_t length;
        int device_id{-1};
    };

    struct PeerMapping {
        std::string shm_name;
        uint64_t length{0};
        std::unordered_map<int, OpenedShmEntry> by_device;
    };

    struct RetiredShmEntry {
        uint64_t target_id;
        void* shm_addr;
        int device_id{-1};
    };

    std::unordered_map<std::pair<uint64_t, uint64_t>, PeerMapping, PairHash>
        remap_entries_;
    // Replaced allocations stay mapped until quiescence/destruction so an
    // in-flight copy can never observe an unmapped old address.
    std::vector<RetiredShmEntry> retired_remap_entries_;
    RWSpinlock remap_lock_;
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
