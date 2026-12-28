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

#include "tent/transport/rdma/buffers.h"
#include "tent/transport/rdma/context.h"

#ifdef USE_CUDA
#include "tent/platform/cuda_utils.h"
#endif

#include <algorithm>
#include <future>
#include <thread>
#include <utility>
#include <vector>
#include <unistd.h>

namespace mooncake {
namespace tent {

// MR warm-up is only beneficial for large buffers (>4GB) where the overhead
// of temp registration is amortized by faster actual registration.
const size_t kMrWarmupMinBytes = 4ull * 1024 * 1024 * 1024;

static unsigned pickMrWarmupThreads(unsigned hwc) {
    constexpr unsigned kMrWarmupMaxThreads = 8;
    constexpr unsigned kMrWarmupMaxThreadsHighCore = 16;
    constexpr unsigned kHighCoreCountThreshold = 64;
    if (hwc == 0) hwc = 1;
    if (hwc > kHighCoreCountThreshold) return kMrWarmupMaxThreadsHighCore;
    return std::min(hwc, kMrWarmupMaxThreads);
}

int warmupMrRegistrationParallel(RdmaContext* context, void* addr,
                                 size_t length) {
    if (!context || length == 0) return 0;
    unsigned hwc = std::thread::hardware_concurrency();
    unsigned num_threads = pickMrWarmupThreads(hwc);
    if (num_threads == 0) return 0;
    if (num_threads == 1) {
        return context->warmupMrRegistration(addr, length);
    }
    size_t chunk_size = (length + num_threads - 1) / num_threads;

    std::vector<std::thread> threads;
    threads.reserve(num_threads);
    std::vector<int> thread_results(num_threads, 0);

    for (unsigned thread_i = 0; thread_i < num_threads; ++thread_i) {
        size_t offset = thread_i * chunk_size;
        if (offset >= length) break;
        size_t block_len = std::min(chunk_size, length - offset);
        void* block_addr = static_cast<char*>(addr) + offset;
        threads.emplace_back(
            [context, thread_i, block_addr, block_len, &thread_results]() {
                thread_results[thread_i] =
                    context->warmupMrRegistration(block_addr, block_len);
            });
    }

    for (auto& thread : threads) {
        thread.join();
    }

    for (auto rc : thread_results) {
        if (rc != 0) return rc;
    }
    return 0;
}

LocalBufferManager::LocalBufferManager() {}

LocalBufferManager::~LocalBufferManager() { clear(); }

static inline int getAccessFlags(Permission perm,
                                 bool relaxed_ordering = false) {
    int access = IBV_ACCESS_LOCAL_WRITE;
    if (perm == kGlobalReadWrite) {
        access |= IBV_ACCESS_REMOTE_WRITE | IBV_ACCESS_REMOTE_READ;
    } else if (perm == kGlobalReadOnly) {
        access |= IBV_ACCESS_REMOTE_READ;
    }
    if (relaxed_ordering) {
        access |= IBV_ACCESS_RELAXED_ORDERING;
    }
    return access;
}

Status LocalBufferManager::addBuffer(BufferDesc& desc,
                                     const MemoryOptions& options) {
    return addBufferInternal(desc, options, false);
}

Status LocalBufferManager::addBufferInternal(BufferDesc& desc,
                                             const MemoryOptions& options,
                                             bool force_sequential) {
    AddressRange range((void*)desc.addr, desc.length);
    {
        std::lock_guard<std::mutex> guard(mutex_);
        const auto existing = buffer_list_.find(range);
        if (existing != buffer_list_.end()) {
            if (existing->second.removing)
                return Status::RdmaError(
                    "RDMA buffer removal is pending" LOC_MARK);
            return Status::InvalidArgument(
                "RDMA buffer already registered" LOC_MARK);
        }
    }
    BufferEntryForRdma staging;
    assert(desc.rkey.empty());
    size_t context_count = 0;
    for (auto* context : context_list_) {
        if (context) ++context_count;
    }

    // Share one export across NICs. In particular, repeated CNDrv exports
    // must not create a separate dma-buf mapping for each context.
    // When CUDA peer-memory is active, try ibv_reg_mr first and only export a
    // shared dma-buf if peer-memory rejects the buffer (e.g., CUDA VMM).
    bool defer_cuda_dmabuf = false;
#ifdef USE_CUDA
    if (useCudaPeerMemoryModule() &&
        Platform::getLoader().getMemoryType((void*)desc.addr) == MTYPE_CUDA) {
        defer_cuda_dmabuf = true;
    }
#endif

    DmabufExport handle;
    DmabufExportGuard export_guard{handle};
    auto export_shared_dmabuf = [&]() -> Status {
        for (auto* context : context_list_) {
            if (!context || !context->supportsDmabuf()) continue;
            return context->exportDmabuf((void*)desc.addr, desc.length, handle);
        }
        return Status::NotImplemented("No dma-buf capable RDMA context");
    };
    if (!defer_cuda_dmabuf) {
        auto status = export_shared_dmabuf();
        if (!status.ok() && !status.IsNotImplemented() &&
            !status.IsInvalidArgument())
            return status;
    }

    std::vector<RdmaContext::MemReg> mem_reg_list(context_list_.size(),
                                                  nullptr);
    bool use_parallel_reg = !force_sequential && context_count > 1;
    auto register_all_contexts = [&]() {
        if (use_parallel_reg) {
            std::vector<std::future<void>> tasks;
            tasks.reserve(context_count);
            void* addr = (void*)desc.addr;
            size_t length = desc.length;
            for (size_t id = 0; id < context_list_.size(); ++id) {
                auto* context = context_list_[id];
                if (!context) continue;
                int access = getAccessFlags(
                    options.perm, context->isRelaxedOrderingEnabled());
                tasks.emplace_back(std::async(
                    std::launch::async, [context, &mem_reg_list, &handle, id,
                                         addr, length, access]() {
                        mem_reg_list[id] = context->registerMemReg(
                            addr, length, access, &handle);
                    }));
            }
            for (auto& task : tasks) task.get();
        } else {
            for (size_t id = 0; id < context_list_.size(); ++id) {
                auto* context = context_list_[id];
                if (!context) continue;
                int access = getAccessFlags(
                    options.perm, context->isRelaxedOrderingEnabled());
                mem_reg_list[id] = context->registerMemReg(
                    (void*)desc.addr, range.length, access, &handle);
            }
        }
    };

    register_all_contexts();

    auto has_failed_context = [&]() {
        for (size_t id = 0; id < context_list_.size(); ++id) {
            if (context_list_[id] && !mem_reg_list[id]) return true;
        }
        return false;
    };
    auto rollback = [&]() {
        for (size_t id = 0; id < mem_reg_list.size(); ++id) {
            if (mem_reg_list[id])
                staging.mem_reg_map.emplace(context_list_[id],
                                            mem_reg_list[id]);
        }
        std::fill(mem_reg_list.begin(), mem_reg_list.end(), nullptr);
        if (staging.deregister()) return Status::OK();
        staging.removing = true;
        std::lock_guard<std::mutex> guard(mutex_);
        buffer_list_[range] = std::move(staging);
        return Status::RdmaError("Unable to roll back RDMA buffer" LOC_MARK);
    };

    if (defer_cuda_dmabuf && has_failed_context()) {
        CHECK_STATUS(rollback());
        auto status = export_shared_dmabuf();
        if (status.ok() && handle.fd >= 0) {
            register_all_contexts();
        } else if (!status.ok() && !status.IsNotImplemented() &&
                   !status.IsInvalidArgument()) {
            return status;
        }
    }
    // The buffer is usable only if every enabled NIC registered it: slice
    // dispatch may pick any of them. Roll back partial registration and keep
    // only failed deregistrations available for explicit cleanup.
    std::string failed_devices;
    for (size_t id = 0; id < context_list_.size(); ++id) {
        if (!context_list_[id] || mem_reg_list[id]) continue;
        if (!failed_devices.empty()) failed_devices += ", ";
        failed_devices += context_list_[id]->name();
    }
    if (!failed_devices.empty()) {
        CHECK_STATUS(rollback());
        return Status::RdmaError(
            "Unable to register buffer of local memory segment on " +
            failed_devices + LOC_MARK);
    }
    // NicID-keyed like context_list_, not compacted: slice dispatch subscripts
    // these with a dev_id from the topology, so gaps must stay in place.
    // Devices with no context contribute a zero key that is never selected.
    desc.lkey.assign(context_list_.size(), 0);
    desc.rkey.assign(context_list_.size(), 0);
    for (size_t id = 0; id < context_list_.size(); ++id) {
        if (!context_list_[id]) continue;
        staging.mem_reg_map[context_list_[id]] = mem_reg_list[id];
        auto keys = context_list_[id]->queryMemRegKey(mem_reg_list[id]);
        desc.lkey[id] = keys.first;
        desc.rkey[id] = keys.second;
    }
    staging.options = options;
    std::lock_guard<std::mutex> guard(mutex_);
    buffer_list_[range] = staging;
    return Status::OK();
}

Status LocalBufferManager::addBuffer(std::vector<BufferDesc>& desc_list,
                                     const MemoryOptions& options) {
    if (desc_list.empty()) return Status::OK();
    if (desc_list.size() == 1) {
        return addBufferInternal(desc_list.front(), options, false);
    }

    std::vector<std::future<Status>> tasks;
    tasks.reserve(desc_list.size());
    for (auto& desc : desc_list) {
        auto* desc_ptr = &desc;
        tasks.emplace_back(
            std::async(std::launch::async, [this, desc_ptr, options]() {
                return addBufferInternal(*desc_ptr, options, true);
            }));
    }
    Status first_error = Status::OK();
    for (auto& task : tasks) {
        auto status = task.get();
        if (!status.ok() && first_error.ok()) first_error = status;
    }
    if (first_error.ok()) return Status::OK();
    // All-or-nothing for the batch. The caller tags none of these descriptors
    // as RDMA-registered when this fails, so a descriptor that did register
    // would be tracked here and advertised nowhere.
    for (auto& desc : desc_list) {
        if (desc.rkey.empty()) continue;
        auto status = removeBuffer(desc);
        if (!status.ok()) LOG(WARNING) << status.ToString();
    }
    return first_error;
}

Status LocalBufferManager::removeBuffer(BufferDesc& desc) {
    std::lock_guard<std::mutex> guard(mutex_);
    AddressRange range((void*)desc.addr, desc.length);
    desc.lkey.clear();
    desc.rkey.clear();
    auto iter = buffer_list_.find(range);
    if (iter == buffer_list_.end()) return Status::OK();
    iter->second.removing = true;
    if (!iter->second.deregister())
        return Status::RdmaError("Unable to deregister RDMA buffer" LOC_MARK);
    buffer_list_.erase(iter);
    return Status::OK();
}

bool LocalBufferManager::isRemovalPending(const BufferDesc& desc) const {
    std::lock_guard<std::mutex> guard(mutex_);
    const auto entry =
        buffer_list_.find(AddressRange((void*)desc.addr, desc.length));
    return entry != buffer_list_.end() && entry->second.removing;
}

bool LocalBufferManager::BufferEntryForRdma::deregister() {
    for (auto mr = mem_reg_map.begin(); mr != mem_reg_map.end();) {
        if (mr->first->unregisterMemReg(mr->second) == 0) {
            mr = mem_reg_map.erase(mr);
        } else {
            ++mr;
        }
    }
    return mem_reg_map.empty();
}

Status LocalBufferManager::addDevice(RdmaContext* context) {
    std::lock_guard<std::mutex> guard(mutex_);
    assert(topology_ && context);
    int index = topology_->getNicId(context->name());
    if (index < 0) {
        LOG(ERROR) << "Device " << context->name()
                   << " not found in the local segment";
        return Status::DeviceNotFound(
            "Device not found in the local segment" LOC_MARK);
    }

    if (context_list_[index]) {
        LOG(WARNING) << "Device " << context->name()
                     << " already exists in the local segment";
    }
    context_list_[index] = context;
    for (auto& buffer : buffer_list_) {
        if (buffer.second.removing) continue;
        auto range = buffer.first;
        auto& options = buffer.second.options;
        auto access =
            getAccessFlags(options.perm, context->isRelaxedOrderingEnabled());
        if (buffer.second.mem_reg_map.count(context)) continue;
        auto mem_reg =
            context->registerMemReg(range.addr, range.length, access);
        if (!mem_reg)
            return Status::RdmaError(
                "Device cannot register memory buffer" LOC_MARK);
        buffer.second.mem_reg_map[context] = mem_reg;
    }
    return Status::OK();
}

Status LocalBufferManager::removeDevice(RdmaContext* context, bool do_unreg) {
    std::lock_guard<std::mutex> guard(mutex_);
    assert(topology_ && context);
    auto iter = std::find(context_list_.begin(), context_list_.end(), context);
    if (iter == context_list_.end()) return Status::OK();
    for (auto& buffer : buffer_list_) {
        if (!buffer.second.mem_reg_map.count(context)) continue;
        if (do_unreg)
            context->unregisterMemReg(buffer.second.mem_reg_map[context]);
        buffer.second.mem_reg_map.erase(context);
    }
    *iter = nullptr;
    return Status::OK();
}

Status LocalBufferManager::clear() {
    std::lock_guard<std::mutex> guard(mutex_);
    for (auto& buffer : buffer_list_) {
        for (auto& elem : buffer.second.mem_reg_map)
            elem.first->unregisterMemReg(elem.second);
    }
    buffer_list_.clear();
    context_list_.clear();
    return Status::OK();
}

}  // namespace tent
}  // namespace mooncake
