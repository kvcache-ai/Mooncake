// Copyright 2026 Huawei Technologies Co., Ltd
// Copyright 2026 KVCache.AI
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

#ifndef UBDMA_COPY_H
#define UBDMA_COPY_H

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

namespace mooncake {

struct UbDmaCopyOp {
    uint64_t src = 0;
    uint64_t dst = 0;
    uint64_t len = 0;
};

struct UbDmaSlotTarget {
    size_t slot_idx = 0;
    uint64_t target_seq = 0;
};

enum class UbDmaSubmitResult : uint8_t {
    kSubmitted = 0,
    kFallbackAcl = 1,
    kFailed = 2,
};

enum class UbDmaPollResult : uint8_t {
    kPending = 0,
    kCompleted = 1,
    kFailed = 2,
};

// Pure-Host Ascend A5 (950) UB DMA asynchronous local copy engine shared by
// both Classic and TENT AscendDirectTransport LocalCopyEngine.
//
// Uses libascend_hal.so directly:
//   - Per-shard UB DMA Jetty + private ACL stream SQ + SVM-pinned WQE staging
//     buffer (allocated via aclrtMallocHost on the caller thread to avoid
//     per-fill DMA pin/unpin).
//   - Two-phase parallel submission: Phase 1 converts ops into 64-byte WQEs via
//     bounded halAsyncDmaWqeConvert(BATCH) calls and validates host memory with
//     zero doorbells kicked; Phase 2 fills each shard's Jetty ring and submits
//     one StarsV2 UBDMA doorbell SQE (halSqTaskSend) per SQ window.
//   - Non-blocking completion polling via SQ_HEAD + non-blocking CQE error
//     drain, with automatic fallback to ACL stream copy on unregistered memory.
class UbDmaCopyEngine {
   public:
    using TaskRunner = std::function<void(std::function<void()>)>;

    UbDmaCopyEngine();
    ~UbDmaCopyEngine();

    UbDmaCopyEngine(const UbDmaCopyEngine&) = delete;
    UbDmaCopyEngine& operator=(const UbDmaCopyEngine&) = delete;

    // True on Ascend 950 (A5) when HAL UB DMA symbols are available.
    static bool IsEnabledForCurrentSoc();
    static size_t MinOpsForUbDma();

    // Caller holds the owning LocalCopyEngine mutex and has bound the owning
    // device's ACL context.
    bool Initialize(int32_t device_id, int32_t transfer_timeout_ms);
    void Finalize();
    void ResetOnError();

    // Asynchronous submission. Caller holds the owning LocalCopyEngine mutex
    // and has bound the owning device's ACL context. `worker_concurrency` is
    // the guaranteed number of dedicated async worker threads backing
    // `task_runner` (0 if unknown). On kSubmitted, fills `out_targets` and
    // returns without waiting for hardware completion. On kFallbackAcl,
    // guarantees no doorbell was submitted to hardware for this call.
    UbDmaSubmitResult Submit(bool is_h2d, std::vector<UbDmaCopyOp>& ops,
                             const TaskRunner& task_runner,
                             std::vector<UbDmaSlotTarget>& out_targets,
                             size_t worker_concurrency = 0);

    // Non-blocking poll for one previously submitted group. Caller holds the
    // owning LocalCopyEngine mutex.
    UbDmaPollResult Poll(const std::vector<UbDmaSlotTarget>& targets);

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake

#endif  // UBDMA_COPY_H
