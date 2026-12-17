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

#ifndef ASCEND_DIRECT_HOST_MEMORY_PIN_H
#define ASCEND_DIRECT_HOST_MEMORY_PIN_H

#include <cstdint>

namespace mooncake {

struct HostPinHandle {
    void* addr = nullptr;
    void* acl_context = nullptr;
    bool owned = false;
};

struct HostPinOps {
    int32_t (*acl_host_register_v2)(void* addr, uint64_t length,
                                    uint32_t flag) = nullptr;
    int32_t (*acl_host_unregister)(void* addr) = nullptr;
};

// Overrides ACL host register/unregister calls in unit tests; pass nullptr to
// restore runtime dlsym resolution.
void SetHostPinOpsForTesting(const HostPinOps* ops);

// Pins an unregistered host range [addr, addr + length) once for the whole
// process via aclrtHostRegisterV2(ACL_HOST_REG_PINNED) on Ascend A5 SoCs
// (IsAscendA5Soc()) without binding a device_id or creating device page tables,
// so aclrtMemcpyAsync avoids per-slice StreamSynchronize + synchronous copy
// degradation on A5. Non-A5 SoCs (e.g. A3 / 910C) return false immediately
// because ACL_HOST_REG_PINNED regresses async copy throughput there.
//
// Skips memory that is already SVM/ACL-registered (e.g. aclrtMallocHost).
// Returns true if the range is ready for async copy (setting
// `out_handle->owned` when this call created the registration so the caller
// pairs it with ReleaseHostMemoryPin).
bool EnsureHostMemoryPinned(void* addr, uint64_t length, void* acl_context,
                            HostPinHandle* out_handle);

// Releases a pin previously acquired by EnsureHostMemoryPinned.
void ReleaseHostMemoryPin(const HostPinHandle& handle);

}  // namespace mooncake

#endif  // ASCEND_DIRECT_HOST_MEMORY_PIN_H
