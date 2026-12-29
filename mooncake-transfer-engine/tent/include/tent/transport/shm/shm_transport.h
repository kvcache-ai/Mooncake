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

#ifndef SHM_TRANSPORT_H_
#define SHM_TRANSPORT_H_

#include <functional>
#include <iostream>
#include <memory>
#include <queue>
#include <string>

#include "tent/runtime/control_plane.h"
#include "tent/runtime/transport.h"

namespace mooncake {
namespace tent {

struct ShmTask {
    Request request;
    volatile TransferStatusEnum status_word;
    volatile size_t transferred_bytes;
    uint64_t target_addr = 0;
};

struct ShmSubBatch : public Transport::SubBatch {
    std::vector<ShmTask> task_list;
    size_t max_size;
    virtual size_t size() const { return task_list.size(); }
};

class ShmTransport : public Transport {
   public:
    ShmTransport();

    ~ShmTransport();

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

    virtual Status validateMemoryBuffer(const BufferDesc &desc,
                                        const MemoryOptions &options);

    virtual Status addMemoryBuffer(BufferDesc &desc,
                                   const MemoryOptions &options);

    virtual Status addMemoryBuffer(std::vector<BufferDesc> &desc_list,
                                   const MemoryOptions &options);

    virtual Status removeMemoryBuffer(BufferDesc &desc);

    virtual const char *getName() const { return "shm"; }

    virtual Status allocateLocalMemory(void **addr, size_t size,
                                       MemoryOptions &options);

    virtual Status freeLocalMemory(void *addr, size_t size);

    bool supportsParallelBatchSubmit() const override { return true; }

   private:
    friend class ShmTransportTestPeer;

    void startTransfer(ShmTask *task, ShmSubBatch *batch);

    void *createSharedMemory(const std::string &path, size_t size);

    Status findAllocationPath(const BufferDesc &desc, std::string &path);

    bool isAllocationPath(const std::string &path);

    Status resolveShmPath(const BufferDesc &desc, const MemoryOptions &options,
                          std::string &path);

    struct MappedBuffer {
        SegmentID target_id;
        uint64_t addr;
        uint64_t length;
        std::shared_ptr<void> mapping;

        bool contains(SegmentID segment_id, uint64_t start,
                      uint64_t size) const {
            return segment_id == target_id && start >= addr && size <= length &&
                   start - addr <= length - size;
        }

        uint64_t localAddress(uint64_t remote_addr) const {
            return remote_addr - addr +
                   reinterpret_cast<uint64_t>(mapping.get());
        }
    };

    Status mapRemoteBuffer(SegmentID target_id, uint64_t remote_addr,
                           uint64_t length, MappedBuffer &mapped);

    std::shared_ptr<void> findReusableMapping(SegmentID target_id,
                                              const BufferDesc &buffer);

    Status mapSharedMemory(const BufferDesc &buffer,
                           std::shared_ptr<void> &mapping);

   private:
    bool installed_;
    std::string local_segment_name_;
    std::shared_ptr<Topology> local_topology_;
    std::shared_ptr<ControlService> metadata_;

    struct OpenedShmEntry {
        std::shared_ptr<void> mapping;
        uint64_t length;
        std::string shm_path;
    };

    using RelocateMap = std::unordered_map<uint64_t, OpenedShmEntry>;
    using HashMap = std::unordered_map<SegmentID, RelocateMap>;

    RWSpinlock relocate_lock_;
    HashMap relocate_map_;
    std::shared_ptr<Config> conf_;

    std::string machine_id_;

    struct LocalAllocation {
        std::string path;  // Empty once the backing name has been removed.
        size_t size;
        bool releasing = false;
        bool release_pending = false;
    };

    // Protects the map and each allocation's cleanup state.
    std::mutex shm_path_mutex_;
    std::unordered_map<void *, std::shared_ptr<LocalAllocation>> shm_path_map_;

    std::string cxl_mount_path_;

    static constexpr int kShmCreateMaxRetries = 8;
};

}  // namespace tent
}  // namespace mooncake

#endif  // SHM_TRANSPORT_H_
