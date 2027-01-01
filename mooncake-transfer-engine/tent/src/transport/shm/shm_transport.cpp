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
#include <cstring>
#include <iomanip>
#include <iterator>
#include <memory>

#include "tent/common/status.h"
#include "tent/runtime/slab.h"
#include "tent/runtime/control_plane.h"
#include "tent/common/utils/random.h"
#include "tent/common/utils/string_builder.h"

namespace mooncake {
namespace tent {

#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
static bool containsRange(uint64_t base, uint64_t size, uint64_t addr,
                          uint64_t length) {
    if (addr < base) return false;
    const auto offset = addr - base;
    return offset <= size && length <= size - offset;
}
#endif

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
        for (auto &relocate_map : relocate_map_) {
            for (auto &entry : relocate_map.second) {
                munmap(entry.second.shm_addr, entry.second.length);
            }
        }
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
    std::vector<ResolvedTarget> targets;
    targets.reserve(request_list.size());
    for (auto &request : request_list) {
        ResolvedTarget target{request.target_offset};
        if (request.target_id != LOCAL_SEGMENT_ID) {
            auto status = relocateSharedMemoryAddress(target, request.length,
                                                      request.target_id);
            if (!status.ok()) return status;
        }
        targets.push_back(target);
    }
    for (size_t i = 0; i < request_list.size(); ++i) {
        shm_batch->task_list.push_back(ShmTask{});
        auto &task = shm_batch->task_list[shm_batch->task_list.size() - 1];
        task.target_addr = targets[i].addr;
        task.request = request_list[i];
        task.status_word = TransferStatusEnum::PENDING;
        startTransfer(&task, shm_batch, targets[i]);
    }
    return Status::OK();
}

#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
std::optional<ShmTransport::BackingFile> ShmTransport::localBackingFile(
    void *addr, size_t length) {
    std::lock_guard<std::mutex> lock(shm_path_mutex_);
    auto next = shm_path_map_.upper_bound(addr);
    if (next == shm_path_map_.begin()) return std::nullopt;
    const auto &[base, allocation] = *std::prev(next);
    if (allocation->release_pending ||
        !containsRange(reinterpret_cast<uintptr_t>(base), allocation->size,
                       reinterpret_cast<uintptr_t>(addr), length)) {
        return std::nullopt;
    }
    return allocation->backing;
}

bool ShmTransport::canCopyOnCpu(const Request &request,
                                const ResolvedTarget &target) {
    // A relocated peer address is backed by our mmap. For local addresses,
    // require a complete range from our own SHM allocator; a failed Tang
    // pointer query cannot prove a buffer is safe to access from the CPU.
    const auto local_backing = localBackingFile(request.source, request.length);
    if (!local_backing) return false;
    if (request.target_id == LOCAL_SEGMENT_ID) {
        return localBackingFile(reinterpret_cast<void *>(target.addr),
                                request.length)
            .has_value();
    }
    // A peer may map the very same file at another virtual address.
    return target.backing && !(*local_backing == *target.backing);
}
#endif

void ShmTransport::startTransfer(ShmTask *task, ShmSubBatch *batch,
                                 const ResolvedTarget &target) {
    const auto &request = task->request;
    auto *local = request.source;
    auto *remote = reinterpret_cast<void *>(target.addr);
    const bool read = request.opcode == Request::READ;
    auto *dst = read ? local : remote;
    auto *src = read ? remote : local;
    Status status;
#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
    if (canCopyOnCpu(request, target)) {
        std::memmove(dst, src, request.length);
    } else
#endif
    {
        status = Platform::getLoader().copy(dst, src, request.length);
    }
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

Status ShmTransport::addMemoryBuffer(BufferDesc &desc,
                                     const MemoryOptions &options) {
    {
        std::lock_guard<std::mutex> lock(shm_path_mutex_);
        auto it = shm_path_map_.find(reinterpret_cast<void *>(desc.addr));
        if (it != shm_path_map_.end() &&
            (it->second->releasing || it->second->release_pending ||
             it->second->path.empty())) {
            return Status::InvalidArgument("SHM allocation is being released");
        }
        desc.shm_path = options.shm_path;
        // The basic allocation API cannot return MemoryOptions to the caller.
        if (desc.shm_path.empty() && it != shm_path_map_.end()) {
            desc.shm_path = it->second->path;
        }
    }
    if (desc.shm_path.empty()) return Status::OK();
    desc.transports.push_back(TransportType::SHM);
    // desc.shm_offset = options.shm_offset;
    LOG(INFO) << "Registered shared memory: " << (void *)desc.addr << "--"
              << (void *)(desc.addr + desc.length);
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

#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
    struct stat st;
    if (fstat(shm_fd, &st) == 0) {
        allocation->backing = BackingFile{st.st_dev, st.st_ino};
    } else {
        PLOG(WARNING) << "Cannot identify SHM backing " << path;
    }
#endif
    close(shm_fd);
    std::lock_guard<std::mutex> lock(shm_path_mutex_);
    shm_path_map_.insert_or_assign(mapped_addr, std::move(allocation));
    return mapped_addr;
}

void ShmTransport::OpenedShmEntry::resolve(uint64_t base, uint64_t bytes,
                                           ResolvedTarget &dest) const {
#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
    // An existing mapping can be shorter than the current registration.
    if (containsRange(base, length, dest.addr, bytes)) dest.backing = backing;
#else
    (void)bytes;
#endif
    dest.addr = dest.addr - base + reinterpret_cast<uint64_t>(shm_addr);
}

bool ShmTransport::tryResolve(const RelocateMap &relocate_map,
                              ResolvedTarget &dest, uint64_t length) {
    for (const auto &[base, entry] : relocate_map) {
        if (base <= dest.addr && dest.addr + length <= base + entry.length) {
            entry.resolve(base, length, dest);
            return true;
        }
    }
    return false;
}

Status ShmTransport::relocateSharedMemoryAddress(ResolvedTarget &dest,
                                                 uint64_t length,
                                                 uint64_t target_id) {
    {
        RWSpinlock::ReadGuard guard(relocate_lock_);
        auto target = relocate_map_.find(target_id);
        if (target != relocate_map_.end() &&
            tryResolve(target->second, dest, length))
            return Status::OK();
    }

    RWSpinlock::WriteGuard guard(relocate_lock_);
    if (!metadata_) {
        return Status::InvalidArgument(
            "SHM transport is not installed" LOC_MARK);
    }
    // Another thread may have published this mapping while the writer lock was
    // pending. Recheck before opening and mapping the same shared-memory file.
    auto target = relocate_map_.find(target_id);
    if (target != relocate_map_.end() &&
        tryResolve(target->second, dest, length))
        return Status::OK();

    BufferDesc *buffer;
    // Owning reference: `buffer` is used after the lambda returns.
    SegmentDescRef pin;
    auto &segment_manager = metadata_->segmentManager();
    // Do not munmap relocate_map_ entries on NeedsRefreshCache: memcpy runs
    // after this lock is released, and there is no transfer-level refcount /
    // quiesce that proves no reader still holds a resolved address. POSIX
    // shm_unlink already keeps the object alive for existing mappings; keep
    // those mappings until uninstall().
    CHECK_STATUS(segment_manager.withCachedSegment(
        target_id, pin, [&](SegmentDesc *segment) {
            buffer = segment->findBuffer(dest.addr, length);
            if (!buffer || buffer->shm_path.empty())
                return Status::NeedsRefreshCache(
                    "Requested address is not in registered buffer" LOC_MARK);
            return Status::OK();
        }));

    const OpenedShmEntry *entry = nullptr;
    if (target != relocate_map_.end()) {
        auto mapping = target->second.find(buffer->addr);
        if (mapping != target->second.end()) {
            entry = &mapping->second;
        }
    }

    if (!entry) {
        LocationParser location(buffer->location);
        if (location.type() == "cuda") {
            return Status::NotImplemented(
                "CUDA supported not enabled in this package " LOC_MARK);
        } else {
            int shm_fd = -1;
            // Consumer path must never create: a missing object means the peer
            // has not published (or has already unlinked) the shared memory.
            // Creating here would yield a 0-byte file and SIGBUS on access.
            if (cxl_mount_path_.empty())
                shm_fd = shm_open(buffer->shm_path.c_str(), O_RDWR, 0644);
            else {
                auto full_path = joinPath(cxl_mount_path_, buffer->shm_path);
                shm_fd = open(full_path.c_str(), O_RDWR, 0644);
            }
            if (shm_fd < 0) {
                return Status::InternalError(
                    std::string("Failed to open shared memory file ") +
                    buffer->shm_path + LOC_MARK);
            }
            // mmap can succeed even when the backing object is shorter than
            // buffer->length; accessing past EOF then SIGBUS. Reject early.
            struct stat st;
            if (fstat(shm_fd, &st) != 0) {
                close(shm_fd);
                return Status::InternalError(
                    std::string("Failed to fstat shared memory file ") +
                    buffer->shm_path + LOC_MARK);
            }
            if (st.st_size < 0 ||
                static_cast<uint64_t>(st.st_size) < buffer->length) {
                close(shm_fd);
                return Status::InternalError(
                    std::string("Shared memory file shorter than registered "
                                "buffer length: ") +
                    buffer->shm_path + LOC_MARK);
            }
            void *shm_addr =
                mmap(nullptr, buffer->length, PROT_READ | PROT_WRITE,
                     MAP_SHARED, shm_fd, 0);
            if (shm_addr == MAP_FAILED) {
                close(shm_fd);
                return Status::InternalError(
                    "Failed to map shared memory " LOC_MARK);
            }
            close(shm_fd);
            LOG(INFO) << "Original shared memory: " << (void *)buffer->addr
                      << "--" << (void *)(buffer->addr + buffer->length);
            LOG(INFO) << "Remapped shared memory: " << (void *)shm_addr << "--"
                      << (void *)((uintptr_t)shm_addr + buffer->length);
            auto &mapped = relocate_map_[target_id][buffer->addr];
            mapped = {shm_addr, buffer->length};
#if defined(USE_SUNRISE) && !defined(USE_CUDA) && !defined(USE_HIP)
            mapped.backing = {st.st_dev, st.st_ino};
#endif
            entry = &mapped;
        }
    }

    entry->resolve(buffer->addr, length, dest);
    return Status::OK();
}

}  // namespace tent
}  // namespace mooncake
