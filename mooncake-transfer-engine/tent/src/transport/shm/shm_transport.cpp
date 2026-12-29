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

#include "tent/transport/shm/shm_transport.h"

#include <bits/stdint-uintn.h>
#include <errno.h>
#include <fcntl.h>
#include <glog/logging.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <memory>
#include <utility>

#include "tent/common/status.h"
#include "tent/runtime/slab.h"
#include "tent/runtime/control_plane.h"
#include "tent/common/utils/random.h"
#include "tent/common/utils/string_builder.h"

namespace mooncake {
namespace tent {

ShmTransport::ShmTransport() : installed_(false) {}

ShmTransport::~ShmTransport() { uninstall(); }

Status ShmTransport::install(std::string &local_segment_name,
                             std::shared_ptr<ControlService> metadata,
                             std::shared_ptr<Topology> local_topology,
                             std::shared_ptr<Config> conf) {
    if (installed_) {
        return Status::InvalidArgument(
            "SHM transport has been installed" LOC_MARK);
    }

    metadata_ = metadata;
    local_segment_name_ = local_segment_name;
    local_topology_ = local_topology;
    conf_ = conf;
    machine_id_ = metadata->segmentManager().getLocal()->machine_id;
    installed_ = true;
    cxl_mount_path_ = conf_->get("transports/shm/cxl_mount_path", "");
    caps.dram_to_dram = true;
    return Status::OK();
}

Status ShmTransport::uninstall() {
    if (installed_) {
        RWSpinlock::WriteGuard guard(relocate_lock_);
        metadata_.reset();
        relocate_map_.clear();
        installed_ = false;
    }
    return Status::OK();
}

Status ShmTransport::allocateSubBatch(SubBatchRef &batch, size_t max_size) {
    auto shm_batch = Slab<ShmSubBatch>::Get().allocate();
    if (!shm_batch)
        return Status::InternalError("Unable to allocate SHM sub-batch");
    batch = shm_batch;
    shm_batch->task_list.reserve(max_size);
    shm_batch->max_size = max_size;
    return Status::OK();
}

Status ShmTransport::freeSubBatch(SubBatchRef &batch) {
    auto shm_batch = dynamic_cast<ShmSubBatch *>(batch);
    if (!shm_batch)
        return Status::InvalidArgument("Invalid SHM sub-batch" LOC_MARK);
    Slab<ShmSubBatch>::Get().deallocate(shm_batch);
    batch = nullptr;
    return Status::OK();
}

Status ShmTransport::submitTransferTasks(
    SubBatchRef batch, const std::vector<Request> &request_list) {
    auto shm_batch = dynamic_cast<ShmSubBatch *>(batch);
    if (!shm_batch)
        return Status::InvalidArgument("Invalid SHM sub-batch" LOC_MARK);
    if (request_list.size() + shm_batch->task_list.size() > shm_batch->max_size)
        return Status::TooManyRequests("Exceed batch capacity" LOC_MARK);
    // All-or-nothing submission (see Transport::submitTransferTasks):
    // relocate every request first so any error is reported before a single
    // transfer starts; otherwise a mid-batch relocate failure would leave the
    // earlier requests already copied, and the engine's failover retry would
    // execute them twice.
    std::vector<uint64_t> target_addrs;
    target_addrs.reserve(request_list.size());
    std::vector<MappedBuffer> mapped_buffers;
    for (const auto &request : request_list) {
        if (request.target_id == LOCAL_SEGMENT_ID) {
            target_addrs.push_back(request.target_offset);
            continue;
        }
        if (mapped_buffers.empty() ||
            !mapped_buffers.back().contains(
                request.target_id, request.target_offset, request.length)) {
            MappedBuffer mapped;
            CHECK_STATUS(mapRemoteBuffer(request.target_id,
                                         request.target_offset, request.length,
                                         mapped));
            mapped_buffers.push_back(std::move(mapped));
        }
        target_addrs.push_back(
            mapped_buffers.back().localAddress(request.target_offset));
    }
    for (size_t i = 0; i < request_list.size(); ++i) {
        shm_batch->task_list.push_back(ShmTask{});
        auto &task = shm_batch->task_list[shm_batch->task_list.size() - 1];
        task.target_addr = target_addrs[i];
        task.request = request_list[i];
        task.status_word = TransferStatusEnum::PENDING;
        startTransfer(&task, shm_batch);
    }
    return Status::OK();
}

void ShmTransport::startTransfer(ShmTask *task, ShmSubBatch *batch) {
    Status status;
    if (task->request.opcode == Request::READ)
        status = Platform::getLoader().copy(task->request.source,
                                            (void *)task->target_addr,
                                            task->request.length);
    else
        status = Platform::getLoader().copy((void *)task->target_addr,
                                            task->request.source,
                                            task->request.length);
    if (status.ok()) {
        task->transferred_bytes = task->request.length;
        task->status_word = TransferStatusEnum::COMPLETED;
    } else {
        task->status_word = TransferStatusEnum::FAILED;
    }
    batch->notifyProgress();
}

Status ShmTransport::getTransferStatus(SubBatchRef batch, int task_id,
                                       TransferStatus &status) {
    auto shm_batch = dynamic_cast<ShmSubBatch *>(batch);
    if (task_id < 0 || task_id >= (int)shm_batch->task_list.size()) {
        return Status::InvalidArgument("Invalid task id" LOC_MARK);
    }
    auto &task = shm_batch->task_list[task_id];
    status = TransferStatus{task.status_word, task.transferred_bytes};
    return Status::OK();
}

Status ShmTransport::findAllocationPath(const BufferDesc &desc,
                                        std::string &path) {
    const auto not_an_allocation = [] {
        return Status::InvalidArgument(
            "SHM registration must start at an address returned by "
            "allocateLocalMemory and stay within that allocation" LOC_MARK);
    };
    std::lock_guard<std::mutex> lock(shm_path_mutex_);
    auto it = shm_path_map_.find(reinterpret_cast<void *>(desc.addr));
    if (it != shm_path_map_.end()) {
        const auto &allocation = *it->second;
        if (allocation.releasing || allocation.release_pending ||
            allocation.path.empty())
            return Status::InvalidArgument(
                "SHM allocation is being released" LOC_MARK);
        if (desc.length > allocation.size) return not_an_allocation();
        path = allocation.path;
        return Status::OK();
    }
    for (const auto &[base, allocation] : shm_path_map_) {
        if (allocation->releasing) continue;
        const auto start = reinterpret_cast<uint64_t>(base);
        const bool overlaps = desc.addr < start
                                  ? start - desc.addr < desc.length
                                  : desc.addr - start < allocation->size;
        if (overlaps) return not_an_allocation();
    }
    return Status::OK();
}

bool ShmTransport::isAllocationPath(const std::string &path) {
    if (path.empty()) return false;
    std::lock_guard<std::mutex> lock(shm_path_mutex_);
    return std::any_of(
        shm_path_map_.begin(), shm_path_map_.end(),
        [&](const auto &entry) { return entry.second->path == path; });
}

Status ShmTransport::resolveShmPath(const BufferDesc &desc,
                                    const MemoryOptions &options,
                                    std::string &path) {
    CHECK_STATUS(findAllocationPath(desc, path));
    if (path.empty()) {
        if (isAllocationPath(options.shm_path))
            return Status::InvalidArgument(
                "SHM registration uses the shm_path of an allocation that "
                "does not contain the buffer" LOC_MARK);
        path = options.shm_path;
    }
    if (!path.empty() && options.shm_offset != 0)
        return Status::InvalidArgument(
            "SHM transport does not support a non-zero shm_offset" LOC_MARK);
    return Status::OK();
}

Status ShmTransport::validateMemoryBuffer(const BufferDesc &desc,
                                          const MemoryOptions &options) {
    std::string shm_path;
    return resolveShmPath(desc, options, shm_path);
}

Status ShmTransport::addMemoryBuffer(BufferDesc &desc,
                                     const MemoryOptions &options) {
    std::string shm_path;
    CHECK_STATUS(resolveShmPath(desc, options, shm_path));
    if (shm_path.empty()) return Status::OK();
    desc.shm_path = shm_path;
    desc.transports.push_back(TransportType::SHM);
    LOG(INFO) << "Registered shared memory: " << (void *)desc.addr << "--"
              << (void *)(desc.addr + desc.length);
    return Status::OK();
}

Status ShmTransport::addMemoryBuffer(std::vector<BufferDesc> &desc_list,
                                     const MemoryOptions &options) {
    const bool shm_required = options.type != UNSPEC;
    bool any_accepted = false;
    Status first_rejection = Status::OK();
    auto staged_descs = desc_list;
    for (auto &desc : staged_descs) {
        auto status = addMemoryBuffer(desc, options);
        if (status.ok()) {
            any_accepted = true;
            continue;
        }
        if (shm_required) return status;
        if (first_rejection.ok()) first_rejection = status;
        LOG(WARNING) << "Registering " << (void *)desc.addr
                     << " without SHM: " << status.ToString();
    }
    if (!any_accepted) return first_rejection;
    desc_list = std::move(staged_descs);
    return Status::OK();
}

Status ShmTransport::removeMemoryBuffer(BufferDesc &desc) {
    desc.shm_path.clear();
    return Status::OK();
}

static inline std::string randomFileName() {
    // Include pid so concurrent processes rarely collide and leftovers are
    // easier to attribute during debugging.
    std::string result =
        "mooncake_" + std::to_string(static_cast<long>(getpid())) + "_";
    for (int i = 0; i < 8; ++i) result += 'a' + SimpleRandom::Get().next(26);
    return result;
}

static inline std::string joinPath(const std::string &path,
                                   const std::string &filename) {
    if (path.empty()) return filename;
    if (path[path.size() - 1] == '/') return path + filename;
    return path + "/" + filename;
}

Status ShmTransport::allocateLocalMemory(void **addr, size_t size,
                                         MemoryOptions &options) {
    LocationParser location(options.location);
    if (location.type() != "cpu") {
        return Status::InvalidArgument("ShmTransport allocates DRAM only");
    }
    options.shm_offset = 0;
    for (int attempt = 0; attempt < kShmCreateMaxRetries; ++attempt) {
        options.shm_path = randomFileName();
        *addr = createSharedMemory(options.shm_path, size);
        if (*addr) {
            return Status::OK();
        }
        // createSharedMemory returns nullptr on EEXIST or other failures.
        // Only retry when the name collided with an existing object.
        if (errno != EEXIST) {
            break;
        }
    }
    return Status::InternalError("Failed to allocate shared memory");
}

Status ShmTransport::freeLocalMemory(void *addr, size_t size) {
    std::shared_ptr<LocalAllocation> allocation;
    std::string backing_name;
    const bool posix_shm = cxl_mount_path_.empty();
    {
        std::lock_guard<std::mutex> lock(shm_path_mutex_);
        auto it = shm_path_map_.find(addr);
        if (it == shm_path_map_.end() || it->second->size != size) {
            return Status::InvalidArgument(
                "Expected a complete SHM allocation");
        }
        allocation = it->second;
        if (allocation->releasing) {
            return Status::InvalidArgument(
                "SHM release is already in progress");
        }
        if (!allocation->path.empty()) {
            backing_name = posix_shm
                               ? allocation->path
                               : joinPath(cxl_mount_path_, allocation->path);
        }
        allocation->releasing = true;
        allocation->release_pending = true;
    }

    // Remove the name first so a failed unlink leaves the mapping reserved.
    if (!backing_name.empty()) {
        const int result = posix_shm ? shm_unlink(backing_name.c_str())
                                     : unlink(backing_name.c_str());
        if (result != 0 && errno != ENOENT) {
            PLOG(ERROR) << "Failed to unlink SHM backing " << backing_name
                        << " for allocation at " << addr << ", size=" << size;
            std::lock_guard<std::mutex> lock(shm_path_mutex_);
            allocation->releasing = false;
            return Status::InternalError("Failed to unlink shared memory");
        }
    }

    if (munmap(addr, size) != 0) {
        PLOG(ERROR) << "Failed to unmap SHM allocation at " << addr
                    << ", size=" << size;
        std::lock_guard<std::mutex> lock(shm_path_mutex_);
        allocation->path.clear();
        allocation->releasing = false;
        return Status::InternalError("Failed to unmap shared memory");
    }

    {
        std::lock_guard<std::mutex> lock(shm_path_mutex_);
        auto it = shm_path_map_.find(addr);
        // mmap can reuse the address before this release reacquires the lock.
        if (it != shm_path_map_.end() && it->second == allocation) {
            shm_path_map_.erase(it);
        }
    }
    return Status::OK();
}

void *ShmTransport::createSharedMemory(const std::string &path, size_t size) {
    auto allocation =
        std::make_shared<LocalAllocation>(LocalAllocation{path, size});
    int shm_fd = -1;
    // O_EXCL prevents silently opening and truncating an existing object that
    // another process may still be using (which would SIGBUS that peer).
    if (cxl_mount_path_.empty())
        shm_fd = shm_open(path.c_str(), O_CREAT | O_EXCL | O_RDWR, 0644);
    else {
        auto full_path = joinPath(cxl_mount_path_, path);
        shm_fd = open(full_path.c_str(), O_CREAT | O_EXCL | O_RDWR, 0644);
    }
    if (shm_fd == -1) {
        // Preserve errno for allocateLocalMemory retry decisions (EEXIST).
        if (errno != EEXIST) {
            PLOG(ERROR) << "Failed to open shared memory file";
        }
        return nullptr;
    }

    if (ftruncate64(shm_fd, size) == -1) {
        PLOG(ERROR) << "Failed to truncate shared memory file";
        close(shm_fd);
        if (cxl_mount_path_.empty())
            shm_unlink(path.c_str());
        else
            unlink(joinPath(cxl_mount_path_, path).c_str());
        return nullptr;
    }

    void *mapped_addr =
        mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, shm_fd, 0);
    if (mapped_addr == MAP_FAILED) {
        PLOG(ERROR) << "Failed to map shared memory file";
        close(shm_fd);
        if (cxl_mount_path_.empty())
            shm_unlink(path.c_str());
        else
            unlink(joinPath(cxl_mount_path_, path).c_str());
        return nullptr;
    }

    close(shm_fd);
    std::lock_guard<std::mutex> lock(shm_path_mutex_);
    shm_path_map_.insert_or_assign(mapped_addr, std::move(allocation));
    return mapped_addr;
}

std::shared_ptr<void> ShmTransport::findReusableMapping(
    SegmentID target_id, const BufferDesc &buffer) {
    auto target = relocate_map_.find(target_id);
    if (target == relocate_map_.end()) return nullptr;
    auto cached = target->second.find(buffer.addr);
    if (cached == target->second.end()) return nullptr;
    const auto &entry = cached->second;
    if (entry.shm_path != buffer.shm_path || entry.length < buffer.length)
        return nullptr;
    return entry.mapping;
}

Status ShmTransport::mapSharedMemory(const BufferDesc &buffer,
                                     std::shared_ptr<void> &mapping) {
    LocationParser location(buffer.location);
    if (location.type() == "cuda") {
        return Status::NotImplemented(
            "CUDA supported not enabled in this package " LOC_MARK);
    }
    int shm_fd = -1;
    // Consumer path must never create: a missing object means the peer
    // has not published (or has already unlinked) the shared memory.
    // Creating here would yield a 0-byte file and SIGBUS on access.
    if (cxl_mount_path_.empty())
        shm_fd = shm_open(buffer.shm_path.c_str(), O_RDWR, 0644);
    else {
        auto full_path = joinPath(cxl_mount_path_, buffer.shm_path);
        shm_fd = open(full_path.c_str(), O_RDWR, 0644);
    }
    if (shm_fd < 0) {
        return Status::InternalError(
            std::string("Failed to open shared memory file ") +
            buffer.shm_path + LOC_MARK);
    }
    // mmap can succeed even when the backing object is shorter than
    // buffer.length; accessing past EOF then SIGBUS. Reject early.
    struct stat st;
    if (fstat(shm_fd, &st) != 0) {
        close(shm_fd);
        return Status::InternalError(
            std::string("Failed to fstat shared memory file ") +
            buffer.shm_path + LOC_MARK);
    }
    if (st.st_size < 0 || static_cast<uint64_t>(st.st_size) < buffer.length) {
        close(shm_fd);
        return Status::InternalError(
            std::string("Shared memory file shorter than registered "
                        "buffer length: ") +
            buffer.shm_path + LOC_MARK);
    }
    void *shm_addr = mmap(nullptr, buffer.length, PROT_READ | PROT_WRITE,
                          MAP_SHARED, shm_fd, 0);
    close(shm_fd);
    if (shm_addr == MAP_FAILED)
        return Status::InternalError("Failed to map shared memory " LOC_MARK);
    mapping = std::shared_ptr<void>(
        shm_addr,
        [length = buffer.length](void *addr) { munmap(addr, length); });
    LOG(INFO) << "Original shared memory: " << (void *)buffer.addr << "--"
              << (void *)(buffer.addr + buffer.length);
    LOG(INFO) << "Remapped shared memory: " << shm_addr << "--"
              << (void *)((uintptr_t)shm_addr + buffer.length);
    return Status::OK();
}

Status ShmTransport::mapRemoteBuffer(SegmentID target_id, uint64_t remote_addr,
                                     uint64_t length, MappedBuffer &mapped) {
    BufferDesc *buffer;
    // Owning reference: `buffer` is used after the lambda returns.
    SegmentDescRef pin;
    std::shared_ptr<void> mapping;
    {
        RWSpinlock::ReadGuard guard(relocate_lock_);
        if (!metadata_) {
            return Status::InvalidArgument(
                "SHM transport is not installed" LOC_MARK);
        }
        CHECK_STATUS(metadata_->segmentManager().withCachedSegment(
            target_id, pin, [&](SegmentDesc *segment) {
                buffer = segment->findBuffer(remote_addr, length);
                if (!buffer || buffer->shm_path.empty())
                    return Status::NeedsRefreshCache(
                        "Requested address is not in registered "
                        "buffer" LOC_MARK);
                return Status::OK();
            }));
        mapping = findReusableMapping(target_id, *buffer);
    }
    if (!mapping) {
        RWSpinlock::WriteGuard guard(relocate_lock_);
        if (!metadata_) {
            return Status::InvalidArgument(
                "SHM transport is not installed" LOC_MARK);
        }
        // Another thread may have published this mapping while the writer lock
        // was pending. Recheck before mapping the same shared-memory file.
        mapping = findReusableMapping(target_id, *buffer);
        if (!mapping) {
            CHECK_STATUS(mapSharedMemory(*buffer, mapping));
            relocate_map_[target_id][buffer->addr] =
                OpenedShmEntry{mapping, buffer->length, buffer->shm_path};
        }
    }

    mapped = MappedBuffer{target_id, buffer->addr, buffer->length,
                          std::move(mapping)};
    return Status::OK();
}

}  // namespace tent
}  // namespace mooncake
