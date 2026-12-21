// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "config/cuda_vmm_staging_config.h"
#include "types.h"

namespace mooncake {
struct ReplicateConfig;
namespace device {

enum class VmmStageTier : uint8_t {
    None = 0,
    Tier1GpuDirect = 1,
    Tier2GpuToPinned = 2,
    Tier3PinnedHost = 3,
};

struct VmmKeySlices {
    const std::string* key = nullptr;
    void* const* buffers = nullptr;
    const size_t* sizes = nullptr;
    size_t count = 0;
};

// 3-tier CUDA VMM staging fallback for RealClient::register_buffer().
class CudaVmmStaging {
   public:
    using PutRes = std::vector<tl::expected<void, ErrorCode>>;
    using GetRes = std::vector<tl::expected<int64_t, ErrorCode>>;
    using NativePutFn =
        std::function<void(const std::vector<size_t>&, PutRes&)>;
    using NativeGetFn =
        std::function<void(const std::vector<size_t>&, GetRes&)>;
    using RegFn = std::function<tl::expected<void, ErrorCode>(void*, size_t)>;
    using UnregFn = std::function<tl::expected<void, ErrorCode>(void*)>;
    using BatchWriteFn = std::function<PutRes(
        const std::vector<std::string>&, const std::vector<void*>&,
        const std::vector<size_t>&, const ReplicateConfig&)>;
    using BatchPutFn = BatchWriteFn;
    using BatchGetFn = std::function<GetRes(const std::vector<std::string>&,
                                            const std::vector<void*>&,
                                            const std::vector<size_t>&)>;

    struct Backend {
        RegFn reg_native;
        UnregFn unreg_native;
        BatchWriteFn batch_put_native;
        BatchGetFn batch_get_native;
        BatchWriteFn batch_upsert_native = {};
    };

    explicit CudaVmmStaging(
        Backend backend,
        CudaVmmStagingConfig config = CudaVmmStagingConfig::FromEnvironment());
    ~CudaVmmStaging();
    CudaVmmStaging(const CudaVmmStaging&) = delete;
    CudaVmmStaging& operator=(const CudaVmmStaging&) = delete;

    bool HasVmmBuffers() const noexcept;
    tl::expected<void, ErrorCode> RegisterBuffer(void* buffer, size_t size);
    std::optional<tl::expected<void, ErrorCode>> UnregisterBuffer(void* buffer);
    std::optional<PutRes> TryBatchPut(const std::vector<VmmKeySlices>& keys,
                                      const ReplicateConfig& config,
                                      const NativePutFn& native_fn,
                                      const BatchWriteFn& staged_write_fn = {});
    std::optional<PutRes> TryBatchUpsert(
        const std::vector<VmmKeySlices>& keys, const ReplicateConfig& config,
        const NativePutFn& native_fn,
        const BatchWriteFn& staged_write_fn = {});
    std::optional<GetRes> TryBatchGet(const std::vector<VmmKeySlices>& keys,
                                      bool exact_size_match,
                                      const NativeGetFn& native_fn,
                                      const BatchGetFn& staged_get_fn = {});
    bool Reopen() noexcept;
    bool Shutdown() noexcept;
    VmmStageTier ActiveTierForDevice(int device_ordinal) const noexcept;
    void PoisonStageForTesting(int device_ordinal, bool is_put) noexcept;
    void SimulateGpuStageAllocFailureForTesting(bool fail) noexcept;

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace device
}  // namespace mooncake
