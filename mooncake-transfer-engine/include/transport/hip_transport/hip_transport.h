// Copyright(C) 2025 Advanced Micro Devices, Inc. All rights reserved.

#ifndef HIP_TRANSPORT_H_
#define HIP_TRANSPORT_H_

#include <hip/hip_runtime.h>

#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <utility>

#include "common/hash_utils.h"
#include "topology.h"
#include "transfer_metadata.h"
#include "transport/transport.h"
#include "transport/hip_transport/event_pool.h"
#include "transport/hip_transport/hip_share_handle.h"
#include "transport/hip_transport/stream_pool.h"

namespace mooncake {

class TransferMetadata;

// GPU-to-GPU transport over mapped device memory. Each registered buffer is
// shared as one of (see hip_share_handle.h):
//   - HIP IPC handle (hipMalloc memory, same host),
//   - POSIX fd (VMM memory with MC_USE_HIP_IPC=0, same host),
//   - fabric handles (VMM memory on a UALink device), reachable from any
//     host in the same UALink vPOD.
class HipTransport : public Transport {
   public:
    HipTransport();

    ~HipTransport();

    Status submitTransfer(BatchID batch_id,
                          const std::vector<TransferRequest>& entries) override;

    Status submitTransferTask(
        const std::vector<TransferTask*>& task_list) override;

    Status getTransferStatus(BatchID batch_id, size_t task_id,
                             TransferStatus& status) override;

    static void* allocatePinnedLocalMemory(size_t length);

    static void freePinnedLocalMemory(void* addr);

    // True when shm_name is a fabric export from the vPOD of a local device,
    // i.e. the buffer is reachable even though it lives on another host.
    static bool isFabricReachable(const std::string& shm_name);

   protected:
    int install(std::string& local_server_name,
                std::shared_ptr<TransferMetadata> meta,
                std::shared_ptr<Topology> topo) override;

    int registerLocalMemory(void* addr, size_t length,
                            const std::string& location, bool remote_accessible,
                            bool update_metadata = true) override;

    int unregisterLocalMemory(void* addr, bool update_metadata = true) override;

    int registerLocalMemoryBatch(const std::vector<BufferEntry>& buffer_list,
                                 const std::string& location) override;

    int unregisterLocalMemoryBatch(
        const std::vector<void*>& addr_list) override;

    // The published buffer a relocated address fell in, and where it is
    // mapped here.
    struct RelocatedBuffer {
        uint64_t addr = 0;
        uint64_t length = 0;
        uint64_t mapped = 0;
    };

    int relocateSharedMemoryAddress(uint64_t& dest_addr, uint64_t length,
                                    uint64_t target_id,
                                    RelocatedBuffer* buffer = nullptr);

    const char* getName() const override { return "hip"; }

   private:
    friend class HipTransportTestPeer;

    struct OpenedShmEntry {
        void* shm_addr;
        uint64_t length;
        // Decides how the mapping is closed.
        hip_share::Kind kind;
        // Local devices granted access to a fabric mapping, one bit each.
        // IPC and POSIX fd mappings are accessible from every device.
        uint64_t access_mask = 0;
    };

    // One request, resolved to the device that runs it and the addresses it
    // copies between.
    struct Prepared {
        Slice* slice = nullptr;
        int device_id = -1;
        void* dst = nullptr;
        const void* src = nullptr;
        bool device_to_device = false;
    };

    // Lookups reused across the requests of one submission, which usually
    // share the same local and remote buffers.
    struct PrepareCache {
        uint64_t src_begin = 0;
        uint64_t src_end = 0;
        int src_device = -1;
        int current_device = -1;
        uint64_t target_id = UINT64_MAX;
        RelocatedBuffer target;
    };

    // Enqueue the copies without waiting for them; getTransferStatus() polls
    // the recorded events.
    Status submitTasks(
        const std::vector<std::pair<TransferTask*, const TransferRequest*>>&
            tasks);

    // Resolves one request without enqueuing anything.
    Status prepareRequest(const TransferRequest& request, Prepared& prepared,
                          PrepareCache& cache);

    // Device owning `source`, or -1 for host memory.
    int sourceDevice(const void* source, uint64_t length, PrepareCache& cache);

    // Enqueue one device's copies on one stream (hipMemcpyBatchAsync for the
    // device-to-device ones, hipMemcpyAsync for the rest), followed by one
    // event. Slices that could not be enqueued are failed and reported in
    // the returned status; the others stay tracked by the event.
    Status submitDeviceCopies(int device_id,
                              const std::vector<Prepared*>& items);

    // Body of registerLocalMemory; callers hold register_mutex_.
    int registerLocked(void* addr, size_t length, const std::string& location,
                       bool remote_accessible);

    // Publishes VMM memory on a UALink device as fabric handles. Returns 1,
    // leaving the buffer to the IPC or POSIX fd path, when it cannot be.
    int registerFabric(void* addr, size_t length, const std::string& location);

    // Callers hold remap_lock_ exclusively.
    int grantAccess(OpenedShmEntry& entry, int device);

    std::unordered_map<std::pair<uint64_t, uint64_t>, OpenedShmEntry, PairHash>
        remap_entries_;
    RWSpinlock remap_lock_;
    bool use_posix_fd_;
    bool memcpy_batch_;

    std::mutex register_mutex_;
    // Registered sub-range address → its hipMalloc base; base → live alias
    // count. One IPC registration per base, removed by the last unregister.
    struct BaseRegistration {
        size_t refs;
        // The IPC handle published for the base (IPC mode only), which keys
        // this engine's entry in the process-wide table of local exports.
        std::string shm_name;
        // The POSIX fd published for the base (POSIX fd mode only). Peers
        // duplicate it while it is open, and it keeps the allocation alive
        // until closed.
        int export_fd = -1;
        // Length of a fabric export, which can span several allocations.
        uint64_t fabric_length = 0;
    };
    std::unordered_map<uint64_t, uint64_t> registered_addr_to_base_;
    std::unordered_map<uint64_t, BaseRegistration> registered_base_refs_;
    // Addresses registerLocalMemory deliberately skipped (e.g. host memory
    // left to other transports), distinguishing them from never-registered
    // ones at unregister time.
    std::unordered_set<uint64_t> skipped_addrs_;
    // Registered device memory: begin -> (end, device).
    RWSpinlock local_regions_lock_;
    std::map<uint64_t, std::pair<uint64_t, int>> local_regions_;

    // Stream and event pools for async operations
    StreamPool stream_pool_;
    EventPool event_pool_;
};

}  // namespace mooncake

#endif  // HIP_TRANSPORT_H_
