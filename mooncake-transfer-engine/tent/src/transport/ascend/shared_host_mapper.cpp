// Copyright 2025 Huawei Technologies Co., Ltd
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

#include "tent/transport/ascend/shared_host_mapper.h"

#include <sys/mman.h>
#include <unistd.h>

#include <glog/logging.h>

#include "shared_segment/host_memfd.h"

namespace mooncake {
namespace tent {
namespace {

const BufferDesc* BufferContaining(const SegmentDesc& segment,
                                   uint64_t dest_addr, uint64_t length) {
    if (!std::holds_alternative<MemorySegmentDesc>(segment.detail)) {
        return nullptr;
    }
    const auto& buffers = std::get<MemorySegmentDesc>(segment.detail).buffers;
    for (const auto& buffer : buffers) {
        if (dest_addr < buffer.addr) {
            continue;
        }
        const uint64_t offset = dest_addr - buffer.addr;
        if (offset >= buffer.length || buffer.length - offset < length) {
            continue;
        }
        return &buffer;
    }
    return nullptr;
}

}  // namespace

SharedHostMapper::~SharedHostMapper() {
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto& entry : regions_) {
        auto& region = entry.second;
        ReleaseHostMemoryPin(region.pin);
        region.pin = HostPinHandle{};
        if (region.owns_mapping && region.local_base != nullptr) {
            (void)munmap(region.local_base, region.length);
        }
    }
    regions_.clear();
}

const SharedHostMapper::ImportedRegion* SharedHostMapper::ResolveHandle(
    const std::string& handle, uint64_t remote_base, uint64_t length,
    void* acl_context) {
    auto it = regions_.find(handle);
    if (it != regions_.end()) {
        if (it->second.local_base == nullptr) {
            return nullptr;
        }
        if (!it->second.pin_attempted && acl_context != nullptr) {
            it->second.pin_attempted = true;
            if (EnsureHostMemoryPinned(it->second.local_base, it->second.length,
                                       acl_context, &it->second.pin) &&
                it->second.pin.owned) {
                LOG(INFO) << "Host-pinned shared host segment " << handle
                          << " (" << it->second.length << " bytes) at "
                          << it->second.local_base;
            }
        }
        return &it->second;
    }

    // Anything this does not accept was exported on another machine, or is
    // missing a guard that would let it resolve to the wrong memory. Those go
    // out through HIXL.
    host_memfd::ParsedHandle parsed;
    if (!host_memfd::ParseLocalHandle(handle, parsed)) {
        regions_.emplace(handle, ImportedRegion{});
        return nullptr;
    }

    ImportedRegion region;
    region.length = length;

    if (parsed.owner_pid == static_cast<int>(getpid())) {
        if (!host_memfd::IsOwnHandle(parsed)) {
            // Same pid from another PID namespace on this host. Our fd of
            // that number names different memory, so keep using HIXL.
            LOG(INFO) << "Shared host segment " << handle
                      << " carries our pid but not our memfd; falling back "
                         "to HIXL";
            regions_.emplace(handle, ImportedRegion{});
            return nullptr;
        }
        // Our own allocation. The address is already valid here, so mapping it
        // a second time would only burn address space.
        region.local_base = reinterpret_cast<void*>(remote_base);
        region.owns_mapping = false;
    } else {
        void* window =
            host_memfd::ReserveAlignedWindow(length, host_memfd::Granularity());
        if (window == MAP_FAILED) {
            LOG(WARNING) << "Cannot reserve " << length
                         << " bytes to import shared host segment " << handle
                         << "; falling back to HIXL";
            regions_.emplace(handle, ImportedRegion{});
            return nullptr;
        }
        std::string error;
        if (!host_memfd::Import(handle, length, window, error)) {
            // Expected whenever the peer is on another machine or in another
            // PID namespace, so this is not an error for the transfer: the
            // caller simply keeps using HIXL.
            (void)munmap(window, length);
            LOG(INFO) << "Cannot import shared host segment " << handle << ": "
                      << error << "; falling back to HIXL";
            regions_.emplace(handle, ImportedRegion{});
            return nullptr;
        }
        region.local_base = window;
        region.owns_mapping = true;
        LOG(INFO) << "Imported shared host segment " << handle << " (" << length
                  << " bytes) at " << region.local_base
                  << ", transfers to it become local copies";
    }

    const bool pinned = EnsureHostMemoryPinned(region.local_base, region.length,
                                               acl_context, &region.pin);
    if (pinned || acl_context != nullptr) {
        region.pin_attempted = true;
    }
    if (pinned && region.pin.owned) {
        LOG(INFO) << "Host-pinned shared host segment " << handle << " ("
                  << region.length << " bytes) at " << region.local_base;
    }
    return &regions_.emplace(handle, region).first->second;
}

bool SharedHostMapper::Translate(const SegmentDesc& segment, uint64_t dest_addr,
                                 uint64_t length, void** local_addr,
                                 void* acl_context, uint64_t* out_buf_addr,
                                 uint64_t* out_buf_length,
                                 void** out_region_base) {
    if (local_addr == nullptr || length == 0) {
        return false;
    }
    const auto* buffer = BufferContaining(segment, dest_addr, length);
    if (buffer == nullptr || buffer->shm_path.empty()) {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    const auto* region = ResolveHandle(buffer->shm_path, buffer->addr,
                                       buffer->length, acl_context);
    if (region == nullptr) {
        return false;
    }
    // A handle is cached under the length it was first imported with. A
    // descriptor that now claims a longer buffer under the same handle would
    // translate past the end of the mapping.
    if (buffer->length > region->length) {
        return false;
    }
    if (out_buf_addr != nullptr) {
        *out_buf_addr = buffer->addr;
    }
    if (out_buf_length != nullptr) {
        *out_buf_length = buffer->length;
    }
    if (out_region_base != nullptr) {
        *out_region_base = region->local_base;
    }
    *local_addr =
        static_cast<char*>(region->local_base) + (dest_addr - buffer->addr);
    return true;
}

}  // namespace tent
}  // namespace mooncake
