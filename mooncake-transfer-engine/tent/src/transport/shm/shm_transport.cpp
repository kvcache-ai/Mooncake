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
        for (auto &relocate_map : relocate_map_) {
            for (auto &entry : relocate_map.second) {
                munmap(entry.second.shm_addr, entry.second.length);
            }
        }
        relocate_map_.clear();
        for (auto &mapping : outgrown_mappings_) {
            munmap(mapping.shm_addr, mapping.length);
        }
        outgrown_mappings_.clear();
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
    for (auto &request : request_list) {
        uint64_t target_addr = request.target_offset;
        if (request.target_id != LOCAL_SEGMENT_ID) {
            auto status = relocateSharedMemoryAddress(
                target_addr, request.length, request.target_id);
            if (!status.ok()) return status;
        }
        target_addrs.push_back(target_addr);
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
    std::lock_guard<std::mutex> lock(shm_path_mutex_);
    for (const auto &[base, allocation] : shm_path_map_) {
        const auto start = reinterpret_cast<uint64_t>(base);
        const bool before =
            desc.addr < start && start - desc.addr >= desc.length;
        const bool after =
            desc.addr >= start && desc.addr - start >= allocation.length;
        if (before || after) continue;
        if (desc.addr != start || desc.length > allocation.length)
            return Status::InvalidArgument(
                "SHM registration must start at an address returned by "
                "allocateLocalMemory and stay within that "
                "allocation" LOC_MARK);
        path = allocation.path;
        return Status::OK();
    }
    return Status::OK();
}

bool ShmTransport::isAllocationPath(const std::string &path) {
    std::lock_guard<std::mutex> lock(shm_path_mutex_);
    return std::any_of(
        shm_path_map_.begin(), shm_path_map_.end(),
        [&](const auto &entry) { return entry.second.path == path; });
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
    std::lock_guard<std::mutex> lock(shm_path_mutex_);
    if (!shm_path_map_.count(addr)) {
        return Status::InvalidArgument("Memory not allocated by ShmTransport");
    }
    munmap(addr, size);
    if (cxl_mount_path_.empty())
        shm_unlink(shm_path_map_[addr].path.c_str());
    else {
        auto full_path = joinPath(cxl_mount_path_, shm_path_map_[addr].path);
        unlink(full_path.c_str());
    }
    shm_path_map_.erase(addr);
    return Status::OK();
}

void *ShmTransport::createSharedMemory(const std::string &path, size_t size) {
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
    shm_path_map_[mapped_addr] = AllocatedShmEntry{path, size};
    return mapped_addr;
}

bool ShmTransport::tryResolve(const RelocateMap &relocate_map,
                              uint64_t &dest_addr, uint64_t length) {
    for (const auto &entry : relocate_map) {
        if (entry.first <= dest_addr &&
            dest_addr + length <= entry.first + entry.second.length) {
            dest_addr = dest_addr - entry.first +
                        reinterpret_cast<uint64_t>(entry.second.shm_addr);
            return true;
        }
    }
    return false;
}

Status ShmTransport::relocateSharedMemoryAddress(uint64_t &dest_addr,
                                                 uint64_t length,
                                                 uint64_t target_id) {
    {
        RWSpinlock::ReadGuard guard(relocate_lock_);
        auto target = relocate_map_.find(target_id);
        if (target != relocate_map_.end() &&
            tryResolve(target->second, dest_addr, length))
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
        tryResolve(target->second, dest_addr, length))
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
            buffer = segment->findBuffer(dest_addr, length);
            if (!buffer || buffer->shm_path.empty())
                return Status::NeedsRefreshCache(
                    "Requested address is not in registered buffer" LOC_MARK);
            return Status::OK();
        }));

    void *shm_addr = nullptr;
    bool mapping_found = false;
    if (target != relocate_map_.end()) {
        auto mapping = target->second.find(buffer->addr);
        if (mapping != target->second.end() &&
            mapping->second.length >= buffer->length) {
            shm_addr = mapping->second.shm_addr;
            mapping_found = true;
        }
    }

    if (!mapping_found) {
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
            shm_addr = mmap(nullptr, buffer->length, PROT_READ | PROT_WRITE,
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
            OpenedShmEntry shm_entry;
            shm_entry.shm_addr = shm_addr;
            shm_entry.length = buffer->length;
            auto [cached, inserted] =
                relocate_map_[target_id].try_emplace(buffer->addr, shm_entry);
            if (!inserted) {
                outgrown_mappings_.push_back(cached->second);
                cached->second = shm_entry;
            }
        }
    }

    dest_addr = dest_addr - buffer->addr + reinterpret_cast<uint64_t>(shm_addr);
    return Status::OK();
}

}  // namespace tent
}  // namespace mooncake
