// Copyright 2026 Huawei Co., Ltd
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

#include "transport/ascend_transport/ascend_direct_transport/host_memory_pin.h"

#include <acl/acl.h>
#include <dlfcn.h>
#include <glog/logging.h>

#include <atomic>
#include <mutex>

#include "ascend_device_index.h"

namespace mooncake {
namespace {

std::atomic<const HostPinOps*> g_test_pin_ops{nullptr};

constexpr const char* kLibAscendClSo = "libascendcl.so";
constexpr uint32_t kAclHostRegPinned = 0x10000000U;
constexpr int32_t kAclErrorHostMemAlreadyRegistered = 507910;

struct AclPinLoader {
    std::mutex mu;
    void* acl_handle = nullptr;
    bool probed = false;
    HostPinOps ops{};

    ~AclPinLoader() {
        if (acl_handle != nullptr) {
            (void)dlclose(acl_handle);
            acl_handle = nullptr;
        }
    }
};

AclPinLoader& GetAclPinLoader() {
    // Intentionally leaked so teardown paths (e.g. ~TransferExecutorBase /
    // ReleaseHostMemoryPin during static destruction) never lock a destroyed
    // mutex or call into an unloaded libascendcl.so handle.
    static auto* loader = new AclPinLoader();
    return *loader;
}

template <typename Fn>
Fn LoadSym(void* handle, const char* name) {
    Fn sym = reinterpret_cast<Fn>(dlsym(handle, name));
    (void)dlerror();
    return sym;
}

const HostPinOps* ResolveAclPinOps() {
    const HostPinOps* test_ops = g_test_pin_ops.load(std::memory_order_acquire);
    if (test_ops != nullptr) {
        return test_ops;
    }
    AclPinLoader& ldr = GetAclPinLoader();
    std::lock_guard<std::mutex> lock(ldr.mu);
    if (!ldr.probed) {
        ldr.probed = true;
        ldr.acl_handle = dlopen(kLibAscendClSo, RTLD_LAZY | RTLD_NOLOAD);
        if (ldr.acl_handle == nullptr) {
            (void)dlerror();
        }
        auto load = [&ldr](const char* name) -> void* {
            void* sym = LoadSym<void*>(RTLD_DEFAULT, name);
            if (sym == nullptr && ldr.acl_handle != nullptr) {
                sym = LoadSym<void*>(ldr.acl_handle, name);
            }
            return sym;
        };
        ldr.ops.acl_host_register_v2 =
            reinterpret_cast<decltype(ldr.ops.acl_host_register_v2)>(
                load("aclrtHostRegisterV2"));
        ldr.ops.acl_host_unregister =
            reinterpret_cast<decltype(ldr.ops.acl_host_unregister)>(
                load("aclrtHostUnregister"));
    }
    return &ldr.ops;
}

class ScopedAclContext {
   public:
    explicit ScopedAclContext(void* target_ctx) {
        if (aclrtGetCurrentContext(&saved_ctx_) != ACL_ERROR_NONE) {
            saved_ctx_ = nullptr;
        }
        if (target_ctx == nullptr) {
            active_ctx_ = saved_ctx_;
            return;
        }
        if (saved_ctx_ == target_ctx) {
            active_ctx_ = target_ctx;
            return;
        }
        if (aclrtSetCurrentContext(static_cast<aclrtContext>(target_ctx)) ==
            ACL_ERROR_NONE) {
            active_ctx_ = target_ctx;
            changed_ = true;
        } else {
            active_ctx_ = saved_ctx_;
            switch_failed_ = true;
        }
    }

    ~ScopedAclContext() {
        if (changed_ && saved_ctx_ != nullptr) {
            (void)aclrtSetCurrentContext(saved_ctx_);
        }
    }

    void* active_context() const { return active_ctx_; }
    bool switch_failed() const { return switch_failed_; }

   private:
    aclrtContext saved_ctx_ = nullptr;
    void* active_ctx_ = nullptr;
    bool changed_ = false;
    bool switch_failed_ = false;
};

}  // namespace

void SetHostPinOpsForTesting(const HostPinOps* ops) {
    g_test_pin_ops.store(ops, std::memory_order_release);
}

bool EnsureHostMemoryPinned(void* addr, uint64_t length, void* acl_context,
                            HostPinHandle* out_handle) {
    if (out_handle != nullptr) {
        *out_handle = HostPinHandle{};
    }
    if (addr == nullptr || length == 0U || !IsAscendA5Soc()) {
        return false;
    }

    ScopedAclContext ctx_guard(acl_context);
    if (ctx_guard.switch_failed()) {
        LOG(WARNING) << "aclrtSetCurrentContext failed before host pin addr="
                     << addr << " length=" << length;
        return false;
    }

    aclrtPtrAttributes attr{};
    if (aclrtPointerGetAttributes(addr, &attr) == ACL_ERROR_NONE &&
        attr.location.type != ACL_MEM_LOCATION_TYPE_UNREGISTERED) {
        return true;
    }

    const HostPinOps* ops = ResolveAclPinOps();
    if (ops == nullptr || ops->acl_host_register_v2 == nullptr) {
        return false;
    }

    const int32_t ret =
        ops->acl_host_register_v2(addr, length, kAclHostRegPinned);
    if (ret == kAclErrorHostMemAlreadyRegistered) {
        return true;
    }
    if (ret == 0) {
        if (out_handle != nullptr) {
            out_handle->addr = addr;
            out_handle->acl_context = ctx_guard.active_context();
            out_handle->owned = true;
        }
        return true;
    }

    LOG(WARNING) << "aclrtHostRegisterV2(ACL_HOST_REG_PINNED) failed addr="
                 << addr << " length=" << length << " ret=" << ret;
    return false;
}

void ReleaseHostMemoryPin(const HostPinHandle& handle) {
    if (!handle.owned || handle.addr == nullptr) {
        return;
    }
    const HostPinOps* ops = ResolveAclPinOps();
    if (ops == nullptr || ops->acl_host_unregister == nullptr) {
        return;
    }
    ScopedAclContext ctx_guard(handle.acl_context);
    (void)ops->acl_host_unregister(handle.addr);
}

}  // namespace mooncake
