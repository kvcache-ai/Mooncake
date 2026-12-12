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

#ifndef ASCEND_DIRECT_TRANSPORT_ADXL_COMPAT_H
#define ASCEND_DIRECT_TRANSPORT_ADXL_COMPAT_H

#include <acl/acl.h>

#include <cstddef>
#include <cstdint>

#ifdef FUNC_VISIBILITY
#define ASCEND_FUNC_VISIBILITY __attribute__((visibility("default")))
#else
#define ASCEND_FUNC_VISIBILITY
#endif

// Minimal weak declarations for ADXL's fabric allocator helpers
// (MallocMem / ExportToShareableHandle / FreeMem). Transfer engine operations
// use hixl_compat.h directly against libcann_hixl.so.
namespace adxl {
using Status = uint32_t;

constexpr Status SUCCESS = 0U;
constexpr Status PARAM_INVALID = 103900U;
constexpr Status FAILED = 503900U;
constexpr Status RESOURCE_EXHAUSTED = 203900U;

enum MemType { MEM_DEVICE, MEM_HOST };

using ShareableHandle = aclrtMemFabricHandle;

class ASCEND_FUNC_VISIBILITY AdxlEngine {
   public:
    __attribute__((weak)) static Status MallocMem(MemType type, size_t size,
                                                  void** ptr);

    __attribute__((weak)) static Status ExportToShareableHandle(
        void* addr, ShareableHandle& handle);

    __attribute__((weak)) static Status FreeMem(void* ptr);
};
}  // namespace adxl

#endif  // ASCEND_DIRECT_TRANSPORT_ADXL_COMPAT_H
