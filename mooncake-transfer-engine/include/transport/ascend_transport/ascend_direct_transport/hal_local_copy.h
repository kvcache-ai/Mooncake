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

#ifndef HAL_LOCAL_COPY_H
#define HAL_LOCAL_COPY_H

#include <array>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "transport/ascend_transport/ascend_direct_transport/adxl_compat.h"

namespace mooncake {

enum class HalCopyMode {
    kUbDma,
    kHalBatch,
};

enum class HalCopyStatus {
    kSuccess,
    kUnsupported,
    kUnregisteredMem,
    kFailed,
};

// Pure-Host HAL local H2D/D2H batch copy engine for Ascend A5.
// Supports two HAL paths:
//  - kUbDma: allocates standalone TS SQ/CQ + UB DMA Jettys directly via
//    libascend_hal.so, fills Jetty WQEs in batches, and kicks UBDMA doorbell SQEs
//    from Host via halSqTaskSend (no AICPU kernel).
//  - kHalBatch: shards batches <= 4096 across parallel threads via halMemcpyBatch.
class HalLocalCopyEngine {
   public:
    static constexpr size_t kMaxParallelShards = 16;

    HalLocalCopyEngine() = default;
    ~HalLocalCopyEngine();

    HalLocalCopyEngine(const HalLocalCopyEngine&) = delete;
    HalLocalCopyEngine& operator=(const HalLocalCopyEngine&) = delete;

    HalCopyStatus CopySync(int32_t device_id, adxl::LocalCopyDirection direction,
                           adxl::TransferOp operation,
                           const std::vector<adxl::TransferOpDesc>& op_descs,
                           int32_t timeout_ms, HalCopyMode mode,
                           bool strict_mode = false);

    void Finalize();

   private:
    struct Slot;
    struct DeviceState;

    HalCopyStatus CopyWithUbDma(int32_t device_id,
                                adxl::LocalCopyDirection direction,
                                adxl::TransferOp operation,
                                const std::vector<adxl::TransferOpDesc>& op_descs,
                                int32_t timeout_ms, bool strict_mode);
    HalCopyStatus CopyWithHalBatch(
        int32_t device_id, adxl::TransferOp operation,
        const std::vector<adxl::TransferOpDesc>& op_descs, bool strict_mode);

    std::shared_ptr<DeviceState> GetOrCreateDeviceState(int32_t device_id);

    std::mutex mu_;
    std::shared_ptr<DeviceState> device_state_;
    int32_t device_id_{-1};
};

}  // namespace mooncake

#endif  // HAL_LOCAL_COPY_H
