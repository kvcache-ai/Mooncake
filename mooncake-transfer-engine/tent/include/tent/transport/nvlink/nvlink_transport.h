// Copyright 2025 KVCache.AI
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

#ifndef NVLINK_TRANSPORT_H_
#define NVLINK_TRANSPORT_H_

#include <atomic>
#include <deque>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <cuda.h>
#include <cuda_runtime.h>

#include "tent/common/concurrent/ticket_lock.h"
#include "tent/runtime/control_plane.h"
#include "tent/runtime/transport.h"
#include "tent/platform/cuda.h"

namespace mooncake {
namespace tent {

// One completion per device per submit. The runtime's per-batch progress
// lock serializes polling, stream waits and updates to the cached result.
struct NVLinkCompletion {
    cudaStream_t stream = nullptr;
    cudaEvent_t event = nullptr;
    TransferStatusEnum result = PENDING;
    bool needs_drain = false;

    NVLinkCompletion() = default;
    NVLinkCompletion(const NVLinkCompletion &) = delete;
    NVLinkCompletion &operator=(const NVLinkCompletion &) = delete;
    Status prepare(cudaStream_t stream, bool synchronous);
    ~NVLinkCompletion();
};

struct NVLinkTask {
    Request request;
    uint64_t target_addr = 0;
    NVLinkCompletion *completion = nullptr;  // owned by the sub-batch
};

struct NVLinkSubBatch : public Transport::SubBatch {
    std::vector<NVLinkTask> task_list;
    size_t max_size;
    struct DeviceStream {
        int device = -1;
        CUDAStreamHandle stream;
        bool synchronous = false;
        NVLinkCompletion *tail = nullptr;  // borrowed from completions
    };
    std::vector<DeviceStream> streams;
    // Appending a submission must leave existing task pointers valid.
    std::deque<NVLinkCompletion> completions;
    virtual size_t size() const { return task_list.size(); }
};

class NVLinkTransport : public Transport {
   public:
    NVLinkTransport();

    ~NVLinkTransport();

    virtual Status install(std::string &local_segment_name,
                           std::shared_ptr<ControlService> metadata,
                           std::shared_ptr<Topology> local_topology,
                           std::shared_ptr<Config> conf = nullptr);

    virtual Status uninstall();

    virtual Status allocateSubBatch(SubBatchRef &batch, size_t max_size);

    virtual Status freeSubBatch(SubBatchRef &batch);

    virtual Status submitTransferTasks(
        SubBatchRef batch, const std::vector<Request> &request_list);

    virtual Status getTransferStatus(SubBatchRef batch, int task_id,
                                     TransferStatus &status);

    Status validateSubBatchStreamWait(SubBatchRef batch,
                                      void *stream) const override;

    Status waitSubBatchOnStream(SubBatchRef batch, void *stream) override;

    virtual Status addMemoryBuffer(BufferDesc &desc,
                                   const MemoryOptions &options);

    virtual Status removeMemoryBuffer(BufferDesc &desc);

    virtual const char *getName() const { return "nvlink"; }
    bool supportsGlobalAddressing() const override { return true; }
    Status mapRemoteMemory(SegmentID peer, void *address, size_t size) override;
    Status unmapRemoteMemory(SegmentID peer, void *address) override;

    Status allocateLocalMemory(void **addr, size_t size,
                               MemoryOptions &options) override;
    Status freeLocalMemory(void *addr, size_t size) override;

   private:
    Status relocateSharedMemoryAddress(uint64_t &dest_addr, uint64_t length,
                                       uint64_t target_id, int src_device,
                                       bool fixed_address = false);

    void retireMissingLocked(SegmentID peer, const MemorySegmentDesc &segment);
    Status mapVmmLocked(const BufferDesc &buffer, SegmentID peer,
                        bool fixed_address, int device,
                        std::shared_ptr<CudaSharedMemory> &memory);

    Status setPeerAccess();

    friend class NVLinkTransportTestPeer;

   private:
    bool installed_;
    std::string local_segment_name_;
    std::shared_ptr<Topology> local_topology_;
    std::shared_ptr<ControlService> metadata_;
    CudaPlatform *platform_;

    struct OpenedShmEntry {
        void *shm_addr = nullptr;
        uint64_t length = 0;
        int cuda_id = -1;
        cudaIpcMemHandle_t handle{};
    };

    // OpenedShmEntry::shm_addr comes from cudaIpcOpenMemHandle, which is only
    // valid in the CUDA context of the device it was opened on. The same peer
    // buffer can therefore need independent mappings when reached from
    // different source devices, so the per-address map is keyed again by the
    // opening device (cuda_id).
    using HashMap = std::unordered_map<
        SegmentID,
        std::unordered_map<uint64_t, std::unordered_map<int, OpenedShmEntry>>>;

    // CUDA mapping operations can block. Never hold this mutex across RPC.
    std::mutex relocate_lock_;
    HashMap relocate_map_;
    // Superseded IPC mappings stay open until uninstall() so copies already
    // queued on copy streams never hit use-after-unmap.
    std::unordered_map<SegmentID, std::vector<OpenedShmEntry>>
        retired_shm_entries_;

    struct PeerState {
        std::atomic<uint64_t> generation{0};
        // Protected by relocate_lock_.
        std::weak_ptr<const SegmentDesc> snapshot;
    };
    std::unordered_map<SegmentID, std::shared_ptr<PeerState>> peer_states_;

    // Thread-local relocate caches (built inside
    // relocateSharedMemoryAddress) outlive the transport object: a cache a
    // thread built for a previous instance, or for this instance before an
    // uninstall(), must never be reused, or it hands out pointers to IPC
    // mappings that were already closed via cudaIpcCloseMemHandle in
    // uninstall(). instance_id_ tells caches apart across transport
    // objects; relocate_generation_ is bumped by uninstall() so a
    // re-installed instance does not trust a pre-uninstall cache either.
    static uint64_t nextInstanceId() {
        static std::atomic<uint64_t> counter{1};
        return counter.fetch_add(1, std::memory_order_relaxed);
    }

    const uint64_t instance_id_ = nextInstanceId();
    std::atomic<uint64_t> relocate_generation_{0};

    std::shared_ptr<Config> conf_;

    std::string machine_id_;
    uint64_t async_memcpy_threshold_;
    bool host_register_;

    std::mutex allocate_mutex_;
    // Only allocations explicitly requested through global_address live here.
    // Explicit uninstall requires callers to release these allocations first.
    std::unordered_map<void *, std::unique_ptr<CudaSharedMemory>>
        gva_allocations_;
    struct OpenedVmmEntry {
        std::shared_ptr<CudaSharedMemory> memory;
        std::string exported_handle;
        bool fixed_address;
    };
    using VmmMap =
        std::unordered_map<SegmentID,
                           std::unordered_map<uint64_t, OpenedVmmEntry>>;
    VmmMap vmm_mappings_;
    // Superseded VMM mappings stay mapped until uninstall() so copies already
    // queued on copy streams never hit use-after-unmap.
    std::vector<std::shared_ptr<CudaSharedMemory>> retired_vmm_entries_;

    struct RegisteredSegment {
        uint64_t alloc_size = 0;
        std::string encoded_attr;
        size_t ref_count = 0;
    };

    mutable std::mutex register_mutex_;
    std::unordered_map<uint64_t, RegisteredSegment> registered_base_addrs_;
};
}  // namespace tent
}  // namespace mooncake

#endif  // NVLINK_TRANSPORT_H_
