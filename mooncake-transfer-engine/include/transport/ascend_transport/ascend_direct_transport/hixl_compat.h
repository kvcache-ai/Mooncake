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

#ifndef ASCEND_DIRECT_TRANSPORT_HIXL_COMPAT_H
#define ASCEND_DIRECT_TRANSPORT_HIXL_COMPAT_H

#include <graph/ascend_string.h>

#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <vector>

#ifdef FUNC_VISIBILITY
#define ASCEND_FUNC_VISIBILITY __attribute__((visibility("default")))
#else
#define ASCEND_FUNC_VISIBILITY
#endif

// Self-contained ABI-compatible HIXL declarations for classic Ascend Direct
// transport. Methods introduced after CANN 9.0 are declared weak so a binary
// built against newer CANN headers can still load and degrade gracefully on
// older CANN 9.x runtimes, and MemDesc::local_only stays writable when built
// on older CANN toolkits.
namespace hixl {
using Status = uint32_t;
using AscendString = ge::AscendString;
using TransferReq = void*;
using MemHandle = void*;

constexpr Status SUCCESS = 0U;
constexpr Status PARAM_INVALID = 103900U;
constexpr Status TIMEOUT = 103901U;
constexpr Status NOT_CONNECTED = 103902U;
constexpr Status ALREADY_CONNECTED = 103903U;
constexpr Status NOTIFY_FAILED = 103904U;
constexpr Status UNSUPPORTED = 103905U;
constexpr Status FAILED = 503900U;
constexpr Status RESOURCE_EXHAUSTED = 203900U;

// FeatureType values must be explicitly assigned. Append new capabilities at
// the end only.
enum FeatureType : int32_t {
    AUTO_CONNECT = 0,
    CLIENT_SERVER_COMM = 1,
    TRANSFER_COMPLETION_EVENT = 2,
};

enum MemType { MEM_DEVICE, MEM_HOST };

enum TransferOp { READ, WRITE };

// local_only reuses the first byte of the old reserved[128] so the struct
// stays 144 bytes and matches the hixl MemDesc ABI. Default false means the
// buffer may be exported. Mooncake's remote_accessible flag is the inverse:
// local_only = !remote_accessible.
struct MemDesc {
    uintptr_t addr;
    size_t len;
    bool local_only = false;
    uint8_t reserved[127] = {};
};

struct TransferOpDesc {
    uintptr_t local_addr;
    uintptr_t remote_addr;
    size_t len;
};

enum class TransferStatus { WAITING, COMPLETED, TIMEOUT, FAILED };

struct TransferArgs {
    const void* user_data = nullptr;
    // Optional output during submission. Stock HIXL ignores the reserved
    // bytes and leaves the caller's null event untouched.
    void** completion_event = nullptr;
    uint8_t reserved[120 - sizeof(void**)] = {};
};

class ASCEND_FUNC_VISIBILITY Hixl {
   public:
    Hixl();
    ~Hixl();

    Status Initialize(const AscendString& local_engine,
                      const std::map<AscendString, AscendString>& options);

    void Finalize();

    Status RegisterMem(const MemDesc& mem, MemType type, MemHandle& mem_handle);

    Status DeregisterMem(MemHandle mem_handle);

    Status Connect(const AscendString& remote_engine,
                   int32_t timeout_in_millis = 1000);

    Status Disconnect(const AscendString& remote_engine,
                      int32_t timeout_in_millis = 1000);

    Status TransferSync(const AscendString& remote_engine, TransferOp operation,
                        const std::vector<TransferOpDesc>& op_descs,
                        int32_t timeout_in_millis = 1000);

    __attribute__((weak)) Status
    TransferAsync(const AscendString& remote_engine, TransferOp operation,
                  const std::vector<TransferOpDesc>& op_descs,
                  const TransferArgs& optional_args, TransferReq& req);

    __attribute__((weak)) Status GetTransferStatus(const TransferReq& req,
                                                   TransferStatus& status);

    __attribute__((weak)) static Status GetCapability(FeatureType feature_type,
                                                      int32_t& value);

   private:
    class HixlImpl;
    std::unique_ptr<HixlImpl> impl_;
};

inline bool IsHixlFeatureSupported(FeatureType feature) {
    if (&Hixl::GetCapability == nullptr) {
        return false;
    }
    int32_t val = 0;
    const Status st = Hixl::GetCapability(feature, val);
    return st == SUCCESS && val == 1;
}
}  // namespace hixl

#endif  // ASCEND_DIRECT_TRANSPORT_HIXL_COMPAT_H
