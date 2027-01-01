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
#include <unordered_map>

#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
#include <map>
#include <optional>
#include <sys/types.h>
#endif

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

    virtual Status addMemoryBuffer(BufferDesc &desc,
                                   const MemoryOptions &options);

    virtual Status removeMemoryBuffer(BufferDesc &desc);

    virtual const char *getName() const { return "shm"; }

    virtual Status allocateLocalMemory(void **addr, size_t size,
                                       MemoryOptions &options);

    virtual Status freeLocalMemory(void *addr, size_t size);

    bool supportsParallelBatchSubmit() const override { return true; }

   private:
    friend class ShmTransportTestPeer;

#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
    struct BackingFile {
        dev_t device;
        ino_t inode;

        bool operator==(const BackingFile &other) const {
            return device == other.device && inode == other.inode;
        }
    };

#endif
    struct ResolvedTarget {
        uint64_t addr;
#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
        std::optional<BackingFile> backing = std::nullopt;
#endif
    };

    void startTransfer(ShmTask *task, ShmSubBatch *batch,
                       const ResolvedTarget &target);

#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
    std::optional<BackingFile> localBackingFile(void *addr, size_t length);
    bool canCopyOnCpu(const Request &request, const ResolvedTarget &target);
#endif

    void *createSharedMemory(const std::string &path, size_t size);

    Status relocateSharedMemoryAddress(ResolvedTarget &dest, uint64_t length,
                                       uint64_t target_id);

   private:
    bool installed_;
    std::string local_segment_name_;
    std::shared_ptr<Topology> local_topology_;
    std::shared_ptr<ControlService> metadata_;

    struct OpenedShmEntry {
        void *shm_addr;
        uint64_t length;
#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
        BackingFile backing{};
#endif

        void resolve(uint64_t base, uint64_t bytes, ResolvedTarget &dest) const;
    };

    using RelocateMap = std::unordered_map<uint64_t, OpenedShmEntry>;
    using HashMap = std::unordered_map<SegmentID, RelocateMap>;

    static bool tryResolve(const RelocateMap &relocate_map,
                           ResolvedTarget &dest, uint64_t length);

    RWSpinlock relocate_lock_;
    HashMap relocate_map_;
    std::shared_ptr<Config> conf_;

    std::string machine_id_;

    struct LocalAllocation {
        std::string path;  // Empty once the backing name has been removed.
        size_t size;
#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
        std::optional<BackingFile> backing = std::nullopt;
#endif
        bool releasing = false;
        bool release_pending = false;
    };

    // Protects the map and each allocation's cleanup state.
    std::mutex shm_path_mutex_;
#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
    std::map<void *, std::shared_ptr<LocalAllocation>> shm_path_map_;
#else
    std::unordered_map<void *, std::shared_ptr<LocalAllocation>> shm_path_map_;
#endif

    std::string cxl_mount_path_;

    static constexpr int kShmCreateMaxRetries = 8;
};

}  // namespace tent
}  // namespace mooncake

#endif  // SHM_TRANSPORT_H_
