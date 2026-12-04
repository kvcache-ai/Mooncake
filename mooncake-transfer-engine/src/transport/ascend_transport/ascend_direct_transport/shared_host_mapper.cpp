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

#include "transport/ascend_transport/ascend_direct_transport/shared_host_mapper.h"

#include <dlfcn.h>
#include <glog/logging.h>

#include <sys/mman.h>
#include <unistd.h>

#include "shared_segment/host_memfd.h"

namespace mooncake {
namespace {

constexpr uint32_t kAclHostRegisterMapped = 0U;

struct AclHostRegOps {
    int32_t (*host_register)(void*, uint64_t, uint32_t, void**) = nullptr;
    int32_t (*host_unregister)(void*) = nullptr;
    int32_t (*ctx_get)(void**) = nullptr;
    int32_t (*ctx_set)(void*) = nullptr;
};

const AclHostRegOps& GetAclHostRegOps() {
    static const AclHostRegOps ops = []() {
        AclHostRegOps resolved;
        void* acl_handle = dlopen("libascendcl.so", RTLD_LAZY | RTLD_NOLOAD);
        if (acl_handle == nullptr) {
            (void)dlerror();
        }
        auto load = [acl_handle](const char* name) -> void* {
            void* sym = dlsym(RTLD_DEFAULT, name);
            (void)dlerror();
            if (sym == nullptr && acl_handle != nullptr) {
                sym = dlsym(acl_handle, name);
                (void)dlerror();
            }
            return sym;
        };
        resolved.host_register =
            reinterpret_cast<decltype(resolved.host_register)>(
                load("aclrtHostRegister"));
        resolved.host_unregister =
            reinterpret_cast<decltype(resolved.host_unregister)>(
                load("aclrtHostUnregister"));
        resolved.ctx_get = reinterpret_cast<decltype(resolved.ctx_get)>(
            load("aclrtGetCurrentContext"));
        resolved.ctx_set = reinterpret_cast<decltype(resolved.ctx_set)>(
            load("aclrtSetCurrentContext"));
        return resolved;
    }();
    return ops;
}

const TransferMetadata::BufferDesc *BufferContaining(
    const std::vector<TransferMetadata::BufferDesc> &buffers,
    uint64_t dest_addr, uint64_t length) {
    for (const auto &buffer : buffers) {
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
    const auto& acl_ops = GetAclHostRegOps();
    for (auto& entry : regions_) {
        auto& region = entry.second;
        if (region.host_registered && region.local_base != nullptr &&
            acl_ops.host_unregister != nullptr) {
            void* saved_ctx = nullptr;
            bool ctx_changed = false;
            if (region.reg_ctx != nullptr && acl_ops.ctx_get != nullptr &&
                acl_ops.ctx_set != nullptr) {
                (void)acl_ops.ctx_get(&saved_ctx);
                if (saved_ctx != region.reg_ctx &&
                    acl_ops.ctx_set(region.reg_ctx) == 0) {
                    ctx_changed = true;
                }
            }
            (void)acl_ops.host_unregister(region.local_base);
            if (ctx_changed && saved_ctx != nullptr) {
                (void)acl_ops.ctx_set(saved_ctx);
            }
            region.host_registered = false;
        }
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
        return it->second.local_base != nullptr ? &it->second : nullptr;
    }

    // Anything this does not accept was exported on another machine, or is
    // missing a guard that would let it resolve to the wrong memory. Those go
    // out through adxl.
    host_memfd::ParsedHandle parsed;
    if (!host_memfd::ParseLocalHandle(handle, parsed)) {
        regions_.emplace(handle, ImportedRegion{});
        return nullptr;
    }

    ImportedRegion region;
    region.length = length;

    if (parsed.owner_pid == static_cast<int>(getpid())) {
        // Our own allocation. The address is already valid here, so mapping it
        // a second time would only burn address space.
        region.local_base = reinterpret_cast<void *>(remote_base);
        region.owns_mapping = false;
    } else {
        void *window =
            host_memfd::ReserveAlignedWindow(length, host_memfd::Granularity());
        if (window == MAP_FAILED) {
            LOG(WARNING) << "Cannot reserve " << length
                         << " bytes to import shared host segment " << handle
                         << "; falling back to adxl";
            regions_.emplace(handle, ImportedRegion{});
            return nullptr;
        }
        std::string error;
        if (!host_memfd::Import(handle, length, window, error)) {
            // Expected whenever the peer is on another machine or in another
            // PID namespace, so this is not an error for the transfer: the
            // caller simply keeps using adxl.
            (void)munmap(window, length);
            LOG(INFO) << "Cannot import shared host segment " << handle << ": "
                      << error << "; falling back to adxl";
            regions_.emplace(handle, ImportedRegion{});
            return nullptr;
        }
        region.local_base = window;
        region.owns_mapping = true;
        const auto& acl_ops = GetAclHostRegOps();
        if (acl_ops.host_register != nullptr) {
            void* saved_ctx = nullptr;
            bool ctx_changed = false;
            void* target_ctx = acl_context;
            if (acl_ops.ctx_get != nullptr) {
                if (acl_ops.ctx_get(&saved_ctx) != 0) {
                    saved_ctx = nullptr;
                }
                if (target_ctx == nullptr) {
                    target_ctx = saved_ctx;
                }
            }
            if (target_ctx != nullptr && acl_ops.ctx_set != nullptr &&
                saved_ctx != target_ctx && acl_ops.ctx_set(target_ctx) == 0) {
                ctx_changed = true;
            }
            void* dev_ptr = nullptr;
            const int32_t reg_ret = acl_ops.host_register(
                region.local_base, region.length, kAclHostRegisterMapped,
                &dev_ptr);
            if (reg_ret == 0) {
                region.host_registered = true;
                region.reg_ctx = target_ctx;
            } else {
                LOG(WARNING) << "aclrtHostRegister failed for imported shared "
                                "host segment "
                             << handle << " ret=" << reg_ret;
            }
            if (ctx_changed && saved_ctx != nullptr) {
                (void)acl_ops.ctx_set(saved_ctx);
            }
        }
        LOG(INFO) << "Imported shared host segment " << handle << " (" << length
                  << " bytes) at " << region.local_base
                  << (region.host_registered ? " (host-registered)" : "")
                  << ", transfers to it become local copies";
    }

    return &regions_.emplace(handle, region).first->second;
}

bool SharedHostMapper::Translate(
    const std::shared_ptr<SegmentDesc>& segment_desc, uint64_t dest_addr,
    uint64_t length, void** local_addr, void* acl_context) {
    if (!segment_desc || local_addr == nullptr || length == 0) {
        return false;
    }
    const auto* buffer =
        BufferContaining(segment_desc->buffers, dest_addr, length);
    if (buffer == nullptr || buffer->shm_name.empty()) {
        return false;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    const auto* region = ResolveHandle(buffer->shm_name, buffer->addr,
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
    *local_addr =
        static_cast<char *>(region->local_base) + (dest_addr - buffer->addr);
    return true;
}

}  // namespace mooncake
