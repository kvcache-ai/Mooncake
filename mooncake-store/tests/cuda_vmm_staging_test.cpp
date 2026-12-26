// SPDX-License-Identifier: Apache-2.0
#include "device/cuda_vmm_staging.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <future>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "config/cuda_vmm_staging_config.h"
#include "environment_variables.h"
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-parameter"
#include "replica.h"
#pragma GCC diagnostic pop

#ifdef USE_CUDA
#include "cuda_driver.h"
#endif

namespace mooncake {
namespace {

class ScopedEnvVar {
   public:
    ScopedEnvVar(const EnvironmentVariable<std::string>& var, const char* value)
        : name_(var.name) {
        if (const char* prev = std::getenv(name_)) {
            had_prev_ = true;
            prev_ = prev;
        }
        if (value) {
            setenv(name_, value, 1);
        } else {
            unsetenv(name_);
        }
    }
    ~ScopedEnvVar() {
        if (had_prev_) {
            setenv(name_, prev_.c_str(), 1);
        } else {
            unsetenv(name_);
        }
    }

   private:
    const char* name_;
    bool had_prev_ = false;
    std::string prev_;
};

TEST(CudaVmmStagingConfigTest, DefaultsWhenUnset) {
    ScopedEnvVar e1(
        CudaVmmStagingEnvironmentVariables::MC_STORE_VMM_STAGING_BYTES,
        nullptr);
    ScopedEnvVar e2(CudaVmmStagingEnvironmentVariables::MC_STORE_VMM_FORCE_TIER,
                    nullptr);
    auto cfg = CudaVmmStagingConfig::FromEnvironment();
    EXPECT_EQ(cfg.staging_bytes, CudaVmmStagingConfig::kDefaultStagingBytes);
    EXPECT_EQ(cfg.force_tier, 0);
}

TEST(CudaVmmStagingConfigTest, ParsesValidAndClampsBounds) {
    {
        ScopedEnvVar e1(
            CudaVmmStagingEnvironmentVariables::MC_STORE_VMM_STAGING_BYTES,
            "16777216");
        ScopedEnvVar e2(
            CudaVmmStagingEnvironmentVariables::MC_STORE_VMM_FORCE_TIER, "2");
        auto cfg = CudaVmmStagingConfig::FromEnvironment();
        EXPECT_EQ(cfg.staging_bytes, 16ULL << 20);
        EXPECT_EQ(cfg.force_tier, 2);
    }
    {
        ScopedEnvVar e1(
            CudaVmmStagingEnvironmentVariables::MC_STORE_VMM_STAGING_BYTES,
            "1024");
        auto cfg = CudaVmmStagingConfig::FromEnvironment();
        EXPECT_EQ(cfg.staging_bytes, CudaVmmStagingConfig::kMinStagingBytes);
    }
    {
        ScopedEnvVar e1(
            CudaVmmStagingEnvironmentVariables::MC_STORE_VMM_STAGING_BYTES,
            "4294967296");
        auto cfg = CudaVmmStagingConfig::FromEnvironment();
        EXPECT_EQ(cfg.staging_bytes, CudaVmmStagingConfig::kMaxStagingBytes);
    }
}

TEST(CudaVmmStagingConfigTest, RejectsMalformedNegativeAndOverflow) {
    for (const char* bad :
         {"-1", "abc", "16mb", "", "9999999999999999999999"}) {
        ScopedEnvVar e1(
            CudaVmmStagingEnvironmentVariables::MC_STORE_VMM_STAGING_BYTES,
            bad);
        auto cfg = CudaVmmStagingConfig::FromEnvironment();
        EXPECT_EQ(cfg.staging_bytes,
                  CudaVmmStagingConfig::kDefaultStagingBytes);
    }
    for (const char* bad : {"0", "4", "-2", "tier1", ""}) {
        ScopedEnvVar e2(
            CudaVmmStagingEnvironmentVariables::MC_STORE_VMM_FORCE_TIER, bad);
        auto cfg = CudaVmmStagingConfig::FromEnvironment();
        EXPECT_EQ(cfg.force_tier, 0);
    }
}

#ifndef USE_CUDA

TEST(CudaVmmStagingStubTest, NonCudaPassesThroughCleanly) {
    int reg_calls = 0;
    device::CudaVmmStaging::Backend b{
        [&](void*, size_t) -> tl::expected<void, ErrorCode> {
            ++reg_calls;
            return {};
        },
        [](void*) -> tl::expected<void, ErrorCode> { return {}; },
        [](const std::vector<std::string>& k, const std::vector<void*>&,
           const std::vector<size_t>&, const ReplicateConfig&) {
            return device::CudaVmmStaging::PutRes(k.size());
        },
        [](const std::vector<std::string>& k, const std::vector<void*>&,
           const std::vector<size_t>&) {
            return device::CudaVmmStaging::GetRes(k.size(), 0);
        }};
    device::CudaVmmStaging s(std::move(b));
    int dummy = 0;
    EXPECT_TRUE(s.RegisterBuffer(&dummy, sizeof(dummy)).has_value());
    EXPECT_EQ(reg_calls, 1);
    EXPECT_FALSE(s.HasVmmBuffers());
    EXPECT_FALSE(s.UnregisterBuffer(&dummy).has_value());
    EXPECT_EQ(s.ActiveTierForDevice(0), device::VmmStageTier::None);
    EXPECT_TRUE(s.Shutdown());
    EXPECT_TRUE(s.Reopen());
}

#else  // USE_CUDA

#define CU(sym) MOONCAKE_CUDA_SYMBOL(sym)

uint64_t SplitMix64(uint64_t x) noexcept {
    x += 0x9E3779B97F4A7C15ULL;
    x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
    return x ^ (x >> 31);
}

// Generates a unique, non-repeating byte pattern keyed by (key_id, layer_id,
// word_index, salt) so any layer permutation, duplication, or offset error
// fails verification loudly.
void FillUniquePattern(uint8_t* dst, size_t n, uint64_t key_id,
                       uint64_t layer_id, uint64_t salt = 0) {
    size_t off = 0;
    uint64_t word = 0;
    while (off < n) {
        const uint64_t h =
            SplitMix64((key_id << 40) ^ (layer_id << 24) ^ (salt << 56) ^ word);
        const size_t chunk = std::min(sizeof(h), n - off);
        std::memcpy(dst + off, &h, chunk);
        off += chunk;
        ++word;
    }
}

struct ScopedCudaPrimaryCtx {
    CUdevice dev = 0;
    CUcontext ctx = nullptr;
    bool valid = false;

    bool Init(int ordinal = 0) {
        if (!isCudaDriverAvailable()) return false;
        if (CU(cuInit)(0) != CUDA_SUCCESS) return false;
        int count = 0;
        if (CU(cuDeviceGetCount)(&count) != CUDA_SUCCESS || count <= ordinal) {
            return false;
        }
        if (CU(cuDeviceGet)(&dev, ordinal) != CUDA_SUCCESS) return false;
        if (CU(cuDevicePrimaryCtxRetain)(&ctx, dev) != CUDA_SUCCESS || !ctx) {
            return false;
        }
        if (CU(cuCtxSetCurrent)(ctx) != CUDA_SUCCESS) {
            (void)CU(cuDevicePrimaryCtxRelease)(dev);
            ctx = nullptr;
            return false;
        }
        valid = true;
        return true;
    }

    ~ScopedCudaPrimaryCtx() {
        if (valid) {
            (void)CU(cuCtxSetCurrent)(nullptr);
            (void)CU(cuDevicePrimaryCtxRelease)(dev);
        }
    }
};

struct MockStore {
    CUcontext ctx = nullptr;
    std::mutex mu;
    std::unordered_map<void*, size_t> native_regs;
    std::unordered_map<std::string, std::vector<uint8_t> > kv;
    bool reject_gpu_reg = false;
    bool reject_host_reg = false;
    bool throw_on_gpu_reg = false;
    bool throw_on_host_reg = false;
    bool throw_on_next_reg = false;
    bool fail_unreg_native = false;
    bool fail_unreg_staging = false;
    ErrorCode vmm_reg_error = ErrorCode::TRANSFER_FAIL;
    std::string fail_transfer_key;
    bool poison_staging_on_get = true;
    int put_calls = 0;
    int upsert_calls = 0;
    std::vector<std::vector<std::string> > observed_group_ids;
    std::vector<std::vector<std::string> > observed_session_ids;
    std::vector<std::vector<std::string> > observed_write_keys;
    std::function<void()> on_put_hook;

    struct ScopedCtx {
        bool pushed = false;
        explicit ScopedCtx(CUcontext c) {
            CUcontext cur = nullptr;
            if (c && isCudaDriverAvailable() &&
                CU(cuCtxGetCurrent)(&cur) == CUDA_SUCCESS && !cur) {
                pushed = (CU(cuCtxPushCurrent)(c) == CUDA_SUCCESS);
            }
        }
        ~ScopedCtx() {
            if (pushed) {
                CUcontext popped = nullptr;
                (void)CU(cuCtxPopCurrent)(&popped);
            }
        }
    };

    bool IsDevicePtr(void* p) {
        if (!isCudaDriverAvailable()) return false;
        ScopedCtx sc(ctx);
        CUmemorytype mt = CU_MEMORYTYPE_HOST;
        return CU(cuPointerGetAttribute)(&mt, CU_POINTER_ATTRIBUTE_MEMORY_TYPE,
                                         reinterpret_cast<CUdeviceptr>(p)) ==
                   CUDA_SUCCESS &&
               mt == CU_MEMORYTYPE_DEVICE;
    }

    bool IsVmmPtr(void* p) {
        if (!isCudaDriverAvailable()) return false;
        ScopedCtx sc(ctx);
        CUmemGenericAllocationHandle h = 0;
        if (CU(cuMemRetainAllocationHandle)(&h, p) != CUDA_SUCCESS) {
            return false;
        }
        (void)CU(cuMemRelease)(h);
        return true;
    }

    device::CudaVmmStaging::PutRes DoWrite(bool is_upsert,
                                           const std::vector<std::string>& keys,
                                           const std::vector<void*>& bufs,
                                           const std::vector<size_t>& sizes,
                                           const ReplicateConfig& cfg) {
        if (on_put_hook) on_put_hook();
        {
            std::lock_guard lk(mu);
            if (is_upsert) {
                ++upsert_calls;
            } else {
                ++put_calls;
            }
            observed_write_keys.push_back(keys);
            if (cfg.group_ids) observed_group_ids.push_back(*cfg.group_ids);
            if (cfg.session_ids) {
                observed_session_ids.push_back(*cfg.session_ids);
            }
        }
        device::CudaVmmStaging::PutRes out(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            if (!fail_transfer_key.empty() && keys[i] == fail_transfer_key) {
                out[i] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
                continue;
            }
            std::vector<uint8_t> data(sizes[i]);
            if (sizes[i] > 0) {
                ScopedCtx sc(ctx);
                if (IsDevicePtr(bufs[i])) {
                    CUresult rc = CU(cuMemcpyDtoH)(
                        data.data(), reinterpret_cast<CUdeviceptr>(bufs[i]),
                        sizes[i]);
                    if (rc != CUDA_SUCCESS) {
                        out[i] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
                        continue;
                    }
                } else {
                    std::memcpy(data.data(), bufs[i], sizes[i]);
                }
            }
            std::lock_guard lk(mu);
            if (!is_upsert && kv.count(keys[i]) > 0) {
                out[i] = tl::unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
                continue;
            }
            kv[keys[i]] = std::move(data);
            out[i] = {};
        }
        return out;
    }

    device::CudaVmmStaging::Backend MakeBackend() {
        return {
            [this](void* buf, size_t sz) -> tl::expected<void, ErrorCode> {
                if (!buf || sz == 0) {
                    return tl::unexpected(ErrorCode::INVALID_PARAMS);
                }
                if (throw_on_next_reg) {
                    throw_on_next_reg = false;
                    throw std::runtime_error("simulated reg_native exception");
                }
                if (IsVmmPtr(buf)) {
                    return tl::unexpected(vmm_reg_error);
                }
                const bool is_dev = IsDevicePtr(buf);
                if (throw_on_gpu_reg && is_dev) {
                    throw std::runtime_error(
                        "simulated gpu reg_native exception");
                }
                if (throw_on_host_reg && !is_dev) {
                    throw std::runtime_error(
                        "simulated host reg_native exception");
                }
                if (reject_gpu_reg && is_dev) {
                    return tl::unexpected(ErrorCode::TRANSFER_FAIL);
                }
                if (reject_host_reg && !is_dev) {
                    return tl::unexpected(ErrorCode::TRANSFER_FAIL);
                }
                std::lock_guard lk(mu);
                if (!native_regs.emplace(buf, sz).second) {
                    return tl::unexpected(ErrorCode::INVALID_PARAMS);
                }
                return {};
            },
            [this](void* buf) -> tl::expected<void, ErrorCode> {
                std::lock_guard lk(mu);
                if (fail_unreg_native || fail_unreg_staging) {
                    return tl::unexpected(ErrorCode::INTERNAL_ERROR);
                }
                if (native_regs.erase(buf) == 0) {
                    return tl::unexpected(ErrorCode::NOT_REGISTERED);
                }
                return {};
            },
            [this](const std::vector<std::string>& keys,
                   const std::vector<void*>& bufs,
                   const std::vector<size_t>& sizes,
                   const ReplicateConfig& cfg) {
                return DoWrite(/*is_upsert=*/false, keys, bufs, sizes, cfg);
            },
            [this](const std::vector<std::string>& keys,
                   const std::vector<void*>& bufs,
                   const std::vector<size_t>& sizes)
                -> device::CudaVmmStaging::GetRes {
                device::CudaVmmStaging::GetRes out(keys.size());
                for (size_t i = 0; i < keys.size(); ++i) {
                    if (!fail_transfer_key.empty() &&
                        keys[i] == fail_transfer_key) {
                        out[i] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
                        continue;
                    }
                    std::vector<uint8_t> data;
                    {
                        std::lock_guard lk(mu);
                        auto it = kv.find(keys[i]);
                        if (it == kv.end()) {
                            out[i] =
                                tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
                            continue;
                        }
                        data = it->second;
                    }
                    if (data.size() > sizes[i]) {
                        out[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
                        continue;
                    }
                    if (poison_staging_on_get && sizes[i] > 0) {
                        ScopedCtx sc(ctx);
                        if (IsDevicePtr(bufs[i])) {
                            (void)CU(cuMemsetD8)(
                                reinterpret_cast<CUdeviceptr>(bufs[i]), 0xA5,
                                sizes[i]);
                        } else {
                            std::memset(bufs[i], 0xA5, sizes[i]);
                        }
                    }
                    if (!data.empty()) {
                        ScopedCtx sc(ctx);
                        if (IsDevicePtr(bufs[i])) {
                            CUresult rc = CU(cuMemcpyHtoD)(
                                reinterpret_cast<CUdeviceptr>(bufs[i]),
                                data.data(), data.size());
                            if (rc != CUDA_SUCCESS) {
                                out[i] =
                                    tl::unexpected(ErrorCode::INTERNAL_ERROR);
                                continue;
                            }
                        } else {
                            std::memcpy(bufs[i], data.data(), data.size());
                        }
                    }
                    out[i] = static_cast<int64_t>(data.size());
                }
                return out;
            },
            [this](const std::vector<std::string>& keys,
                   const std::vector<void*>& bufs,
                   const std::vector<size_t>& sizes,
                   const ReplicateConfig& cfg) {
                return DoWrite(/*is_upsert=*/true, keys, bufs, sizes, cfg);
            }};
    }
};

struct VmmAlloc {
    CUdeviceptr ptr = 0;
    size_t size = 0;
    size_t gran = 0;
    CUmemGenericAllocationHandle handle = 0;

    bool Create(
        int dev, size_t req_bytes,
        CUmemAccess_flags access_flags = CU_MEM_ACCESS_FLAGS_PROT_READWRITE) {
        CUmemAllocationProp prop{};
        prop.type = CU_MEM_ALLOCATION_TYPE_PINNED;
        prop.location.type = CU_MEM_LOCATION_TYPE_DEVICE;
        prop.location.id = dev;
        if (CU(cuMemGetAllocationGranularity)(
                &gran, &prop, CU_MEM_ALLOC_GRANULARITY_MINIMUM) !=
                CUDA_SUCCESS ||
            gran == 0) {
            return false;
        }
        size = ((req_bytes + gran - 1) / gran) * gran;
        if (CU(cuMemCreate)(&handle, size, &prop, 0) != CUDA_SUCCESS) {
            return false;
        }
        if (CU(cuMemAddressReserve)(&ptr, size, gran, 0, 0) != CUDA_SUCCESS) {
            (void)CU(cuMemRelease)(handle);
            handle = 0;
            return false;
        }
        if (CU(cuMemMap)(ptr, size, 0, handle, 0) != CUDA_SUCCESS) {
            (void)CU(cuMemAddressFree)(ptr, size);
            (void)CU(cuMemRelease)(handle);
            ptr = 0;
            handle = 0;
            return false;
        }
        CUmemAccessDesc access{};
        access.location = prop.location;
        access.flags = access_flags;
        if (CU(cuMemSetAccess)(ptr, size, &access, 1) != CUDA_SUCCESS) {
            Destroy();
            return false;
        }
        return true;
    }

    void Destroy() {
        if (ptr) {
            (void)CU(cuMemUnmap)(ptr, size);
            (void)CU(cuMemAddressFree)(ptr, size);
            ptr = 0;
        }
        if (handle) {
            (void)CU(cuMemRelease)(handle);
            handle = 0;
        }
        size = 0;
    }
    ~VmmAlloc() { Destroy(); }
};

TEST(CudaVmmRegistrationTableTest, RejectsAllOverlapGeometriesAndBadInputs) {
    MockStore store;
    device::CudaVmmStaging staging(store.MakeBackend());
    std::vector<uint8_t> arena(4096, 0);
    uint8_t* base = arena.data() + 1024;

    EXPECT_FALSE(staging.RegisterBuffer(nullptr, 64).has_value());
    EXPECT_FALSE(staging.RegisterBuffer(base, 0).has_value());
    EXPECT_FALSE(
        staging.RegisterBuffer(reinterpret_cast<void*>(~uintptr_t{0} - 15), 32)
            .has_value());

    ASSERT_TRUE(staging.RegisterBuffer(base, 1024).has_value());
    // 1. Identical range / same base
    EXPECT_FALSE(staging.RegisterBuffer(base, 1024).has_value());
    EXPECT_FALSE(staging.RegisterBuffer(base, 128).has_value());
    // 2. Prefix overlap [base - 128, base + 128)
    EXPECT_FALSE(staging.RegisterBuffer(base - 128, 256).has_value());
    // 3. Suffix overlap [base + 896, base + 1152)
    EXPECT_FALSE(staging.RegisterBuffer(base + 896, 256).has_value());
    // 4. Interior subset [base + 128, base + 512)
    EXPECT_FALSE(staging.RegisterBuffer(base + 128, 384).has_value());
    // 5. Enclosing superset [base - 128, base + 1152)
    EXPECT_FALSE(staging.RegisterBuffer(base - 128, 1280).has_value());

    // Adjacent non-overlapping ranges succeed.
    EXPECT_TRUE(staging.RegisterBuffer(base - 256, 256).has_value());
    EXPECT_TRUE(staging.RegisterBuffer(base + 1024, 256).has_value());

    // Failed native unregister keeps entry in Retiring (blocks overlapping
    // re-registration) and allows retry once native unreg heals.
    store.fail_unreg_native = true;
    auto u_fail = staging.UnregisterBuffer(base);
    ASSERT_TRUE(u_fail.has_value());
    EXPECT_FALSE(u_fail->has_value());
    EXPECT_FALSE(staging.RegisterBuffer(base, 1024).has_value());
    EXPECT_FALSE(staging.RegisterBuffer(base + 128, 256).has_value());

    store.fail_unreg_native = false;
    auto u_ok = staging.UnregisterBuffer(base);
    ASSERT_TRUE(u_ok.has_value());
    EXPECT_TRUE(u_ok->has_value());
    EXPECT_FALSE(staging.UnregisterBuffer(base).has_value());
    EXPECT_TRUE(staging.RegisterBuffer(base, 1024).has_value());
    EXPECT_TRUE(staging.Shutdown());
}

TEST(CudaVmmGpuIntegrationTest, FiftySevenLayerVmmRoundTripAllThreeTiers) {
    ScopedCudaPrimaryCtx cuda;
    if (!cuda.Init(0)) {
        GTEST_SKIP() << "No CUDA GPU available";
    }
    VmmAlloc vmm;
    if (!vmm.Create(0, 8ULL << 20)) {
        GTEST_SKIP() << "cuMemCreate VMM allocation unsupported on this GPU";
    }

    constexpr size_t kLayers = 57;
    constexpr size_t kSliceBytes = 32768;  // 57 * 32 KiB = 1.824 MiB
    std::vector<uint8_t> src(kLayers * kSliceBytes);

    for (int tier : {1, 2, 3}) {
        // Unique non-repeating per-(key, layer, word, tier) pattern.
        for (size_t l = 0; l < kLayers; ++l) {
            FillUniquePattern(src.data() + l * kSliceBytes, kSliceBytes,
                              /*key_id=*/100 + static_cast<uint64_t>(tier), l,
                              static_cast<uint64_t>(tier));
        }

        MockStore store;
        store.ctx = cuda.ctx;
        store.reject_gpu_reg = (tier == 2);
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        cfg.force_tier = tier;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        void* vmm_ptr = reinterpret_cast<void*>(vmm.ptr);
        ASSERT_TRUE(staging.RegisterBuffer(vmm_ptr, vmm.size).has_value())
            << "tier=" << tier;
        EXPECT_TRUE(staging.HasVmmBuffers());
        EXPECT_EQ(staging.ActiveTierForDevice(0),
                  static_cast<device::VmmStageTier>(tier));

        ASSERT_EQ(CU(cuMemcpyHtoD)(vmm.ptr, src.data(), src.size()),
                  CUDA_SUCCESS);
        std::vector<void*> put_bufs(kLayers);
        std::vector<void*> get_bufs(kLayers);
        std::vector<size_t> szs(kLayers, kSliceBytes);
        for (size_t i = 0; i < kLayers; ++i) {
            put_bufs[i] = reinterpret_cast<void*>(vmm.ptr + i * kSliceBytes);
            get_bufs[i] = reinterpret_cast<void*>(vmm.ptr + (4ULL << 20) +
                                                  i * kSliceBytes);
        }
        ASSERT_EQ(CU(cuMemsetD8)(vmm.ptr + (4ULL << 20), 0x00, src.size()),
                  CUDA_SUCCESS);

        std::string key = "vmm_57layer_t" + std::to_string(tier);
        ReplicateConfig rc{};
        std::vector<device::VmmKeySlices> pks = {
            {&key, put_bufs.data(), szs.data(), kLayers}};
        auto pres = staging.TryBatchPut(
            pks, rc, [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(pres.has_value());
        ASSERT_EQ(pres->size(), 1u);
        ASSERT_TRUE((*pres)[0].has_value()) << "tier=" << tier;

        std::vector<device::VmmKeySlices> gks = {
            {&key, get_bufs.data(), szs.data(), kLayers}};
        auto gres =
            staging.TryBatchGet(gks, /*exact_size_match=*/true,
                                [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(gres.has_value());
        ASSERT_EQ(gres->size(), 1u);
        ASSERT_TRUE((*gres)[0].has_value()) << "tier=" << tier;
        EXPECT_EQ(*(*gres)[0], static_cast<int64_t>(src.size()));

        std::vector<uint8_t> dst(src.size(), 0);
        ASSERT_EQ(
            CU(cuMemcpyDtoH)(dst.data(), vmm.ptr + (4ULL << 20), dst.size()),
            CUDA_SUCCESS);
        EXPECT_EQ(dst, src) << "Data mismatch on tier=" << tier;

        EXPECT_TRUE(staging.Shutdown());
        EXPECT_FALSE(staging.HasVmmBuffers());
    }
}

TEST(CudaVmmGpuIntegrationTest, AutoTierFallbackAndVmmValidation) {
    ScopedCudaPrimaryCtx cuda;
    if (!cuda.Init(0)) {
        GTEST_SKIP() << "No CUDA GPU available";
    }
    VmmAlloc vmm;
    if (!vmm.Create(0, 4ULL << 20)) {
        GTEST_SKIP() << "cuMemCreate VMM allocation unsupported on this GPU";
    }
    void* vmm_ptr = reinterpret_cast<void*>(vmm.ptr);

    // 1. Auto Tier 1 -> Tier 2 fallback (force_tier=0, reject GPU MR reg).
    {
        MockStore store;
        store.ctx = cuda.ctx;
        store.reject_gpu_reg = true;
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        cfg.force_tier = 0;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        ASSERT_TRUE(staging.RegisterBuffer(vmm_ptr, vmm.size).has_value());
        EXPECT_EQ(staging.ActiveTierForDevice(0),
                  device::VmmStageTier::Tier2GpuToPinned);

        std::vector<uint8_t> src(65536), dst(65536, 0);
        FillUniquePattern(src.data(), src.size(), 1, 0, 2);
        ASSERT_EQ(CU(cuMemcpyHtoD)(vmm.ptr, src.data(), src.size()),
                  CUDA_SUCCESS);
        std::string k = "auto_t2";
        void* pbuf = vmm_ptr;
        void* gbuf = reinterpret_cast<void*>(vmm.ptr + 131072);
        size_t sz = src.size();
        ReplicateConfig rc{};
        auto pr = staging.TryBatchPut({{&k, &pbuf, &sz, 1}}, rc,
                                      [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(pr && (*pr)[0].has_value());
        auto gr = staging.TryBatchGet({{&k, &gbuf, &sz, 1}}, true,
                                      [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(gr && (*gr)[0].has_value());
        ASSERT_EQ(CU(cuMemcpyDtoH)(dst.data(), vmm.ptr + 131072, dst.size()),
                  CUDA_SUCCESS);
        EXPECT_EQ(dst, src);
        EXPECT_TRUE(staging.Shutdown());
    }

    // 2. Auto Tier 2 -> Tier 3 fallback (force_tier=0, GPU stage alloc fails).
    {
        MockStore store;
        store.ctx = cuda.ctx;
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        cfg.force_tier = 0;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);
        staging.SimulateGpuStageAllocFailureForTesting(true);

        ASSERT_TRUE(staging.RegisterBuffer(vmm_ptr, vmm.size).has_value());
        EXPECT_EQ(staging.ActiveTierForDevice(0),
                  device::VmmStageTier::Tier3PinnedHost);

        std::vector<uint8_t> src(65536), dst(65536, 0);
        FillUniquePattern(src.data(), src.size(), 2, 0, 3);
        ASSERT_EQ(CU(cuMemcpyHtoD)(vmm.ptr, src.data(), src.size()),
                  CUDA_SUCCESS);
        std::string k = "auto_t3";
        void* pbuf = vmm_ptr;
        void* gbuf = reinterpret_cast<void*>(vmm.ptr + 131072);
        size_t sz = src.size();
        ReplicateConfig rc{};
        auto pr = staging.TryBatchPut({{&k, &pbuf, &sz, 1}}, rc,
                                      [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(pr && (*pr)[0].has_value());
        auto gr = staging.TryBatchGet({{&k, &gbuf, &sz, 1}}, true,
                                      [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(gr && (*gr)[0].has_value());
        ASSERT_EQ(CU(cuMemcpyDtoH)(dst.data(), vmm.ptr + 131072, dst.size()),
                  CUDA_SUCCESS);
        EXPECT_EQ(dst, src);
        EXPECT_TRUE(staging.Shutdown());
    }

    // 3. Reject both GPU & host reg -> all 3 tiers fail cleanly.
    {
        MockStore store;
        store.ctx = cuda.ctx;
        store.reject_gpu_reg = true;
        store.reject_host_reg = true;
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        EXPECT_FALSE(staging.RegisterBuffer(vmm_ptr, vmm.size).has_value());
        EXPECT_FALSE(staging.HasVmmBuffers());
        EXPECT_TRUE(staging.Shutdown());
    }

    // 4. Native INVALID_PARAMS must NOT trigger VMM fallback.
    {
        MockStore store;
        store.ctx = cuda.ctx;
        store.vmm_reg_error = ErrorCode::INVALID_PARAMS;
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        auto r = staging.RegisterBuffer(vmm_ptr, vmm.size);
        EXPECT_FALSE(r.has_value());
        EXPECT_EQ(r.error(), ErrorCode::INVALID_PARAMS);
        EXPECT_FALSE(staging.HasVmmBuffers());
        EXPECT_TRUE(staging.Shutdown());
    }

    // 5. Regular cuMemAlloc (NOT VMM) must NOT activate VMM fallback even when
    //    native reg returns TRANSFER_FAIL.
    {
        CUdeviceptr regular_gpu = 0;
        ASSERT_EQ(CU(cuMemAlloc)(&regular_gpu, 65536), CUDA_SUCCESS);
        MockStore store;
        store.ctx = cuda.ctx;
        store.reject_gpu_reg = true;
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        auto r =
            staging.RegisterBuffer(reinterpret_cast<void*>(regular_gpu), 65536);
        EXPECT_FALSE(r.has_value());
        EXPECT_FALSE(staging.HasVmmBuffers());
        EXPECT_TRUE(staging.Shutdown());
        (void)CU(cuMemFree)(regular_gpu);
    }

    // 6. Multi-mapping VMM range where granule 0 is PROT_READWRITE and granule
    // 1 is PROT_NONE must be rejected (proves VerifyVmmRange walks all
    // sub-mappings, not just base).
    {
        CUmemAllocationProp prop{};
        prop.type = CU_MEM_ALLOCATION_TYPE_PINNED;
        prop.location.type = CU_MEM_LOCATION_TYPE_DEVICE;
        prop.location.id = 0;
        size_t gran = 0;
        ASSERT_EQ(CU(cuMemGetAllocationGranularity)(
                      &gran, &prop, CU_MEM_ALLOC_GRANULARITY_MINIMUM),
                  CUDA_SUCCESS);
        ASSERT_TRUE(gran > 0u);
        size_t total_sz = 2 * gran;
        CUmemGenericAllocationHandle h0 = 0;
        CUmemGenericAllocationHandle h1 = 0;
        CUdeviceptr vp = 0;
        ASSERT_EQ(CU(cuMemCreate)(&h0, gran, &prop, 0), CUDA_SUCCESS);
        ASSERT_EQ(CU(cuMemCreate)(&h1, gran, &prop, 0), CUDA_SUCCESS);
        ASSERT_EQ(CU(cuMemAddressReserve)(&vp, total_sz, gran, 0, 0),
                  CUDA_SUCCESS);
        ASSERT_EQ(CU(cuMemMap)(vp, gran, 0, h0, 0), CUDA_SUCCESS);
        ASSERT_EQ(CU(cuMemMap)(vp + gran, gran, 0, h1, 0), CUDA_SUCCESS);
        CUmemAccessDesc rw{};
        rw.location = prop.location;
        rw.flags = CU_MEM_ACCESS_FLAGS_PROT_READWRITE;
        ASSERT_EQ(CU(cuMemSetAccess)(vp, gran, &rw, 1), CUDA_SUCCESS);
        // Second granule remains PROT_NONE.
        MockStore store;
        store.ctx = cuda.ctx;
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        auto r = staging.RegisterBuffer(reinterpret_cast<void*>(vp), total_sz);
        EXPECT_FALSE(r.has_value());
        EXPECT_FALSE(staging.HasVmmBuffers());
        EXPECT_TRUE(staging.Shutdown());
        (void)CU(cuMemUnmap)(vp, total_sz);
        (void)CU(cuMemAddressFree)(vp, total_sz);
        (void)CU(cuMemRelease)(h1);
        (void)CU(cuMemRelease)(h0);
    }
}

TEST(CudaVmmGpuIntegrationTest, Unaligned1ByteMixedHostSentinelsAndOversize) {
    ScopedCudaPrimaryCtx cuda;
    if (!cuda.Init(0)) {
        GTEST_SKIP() << "No CUDA GPU available";
    }
    // Register a 6 MiB VMM range with 4 MiB staging so a 5 MiB key passes
    // registration lookup and genuinely hits staging-capacity skip check!
    VmmAlloc vmm;
    if (!vmm.Create(0, 6ULL << 20)) {
        GTEST_SKIP() << "cuMemCreate VMM allocation unsupported on this GPU";
    }

    MockStore store;
    store.ctx = cuda.ctx;
    CudaVmmStagingConfig cfg;
    cfg.staging_bytes = 4ULL << 20;
    device::CudaVmmStaging staging(store.MakeBackend(), cfg);

    void* vmm_ptr = reinterpret_cast<void*>(vmm.ptr);
    ASSERT_TRUE(staging.RegisterBuffer(vmm_ptr, vmm.size).has_value());

    // Register a host buffer and keep an unregistered host buffer.
    std::vector<uint8_t> reg_host_src(128);
    FillUniquePattern(reg_host_src.data(), reg_host_src.size(), 9, 1);
    std::vector<uint8_t> reg_host_dst(128, 0xDE);  // Sentinel 0xDE
    std::vector<uint8_t> unreg_host(64, 0x3C);
    ASSERT_TRUE(staging.RegisterBuffer(reg_host_src.data(), reg_host_src.size())
                    .has_value());
    ASSERT_TRUE(staging.RegisterBuffer(reg_host_dst.data(), reg_host_dst.size())
                    .has_value());

    // Actual 1-byte slice + 7B + 13B + 17B (host) + 65537B = 65575 bytes.
    constexpr size_t kSrcArea = 131072;
    std::vector<uint8_t> dev_init(kSrcArea);
    FillUniquePattern(dev_init.data(), dev_init.size(), 9, 0);
    ASSERT_EQ(CU(cuMemcpyHtoD)(vmm.ptr, dev_init.data(), dev_init.size()),
              CUDA_SUCCESS);

    constexpr size_t kDstBase = 262144;
    ASSERT_EQ(CU(cuMemsetD8)(vmm.ptr + kDstBase, 0xDE, kSrcArea), CUDA_SUCCESS);

    std::string k_mix = "mix_unaligned_1b";
    void* put_bufs[5] = {reinterpret_cast<void*>(vmm.ptr + 1),
                         reinterpret_cast<void*>(vmm.ptr + 19),
                         reinterpret_cast<void*>(vmm.ptr + 501),
                         reg_host_src.data() + 3,
                         reinterpret_cast<void*>(vmm.ptr + 2049)};
    size_t mix_szs[5] = {1, 7, 13, 17, 65537};
    constexpr size_t kTotalMix = 1 + 7 + 13 + 17 + 65537;

    ReplicateConfig rc{};
    auto pres = staging.TryBatchPut({{&k_mix, put_bufs, mix_szs, 5}}, rc,
                                    [](const std::vector<size_t>&, auto&) {});
    ASSERT_TRUE(pres.has_value());
    ASSERT_TRUE((*pres)[0].has_value());

    // Round-trip GET into unaligned destinations surrounded by 0xDE sentinels.
    void* get_bufs[5] = {reinterpret_cast<void*>(vmm.ptr + kDstBase + 5),
                         reinterpret_cast<void*>(vmm.ptr + kDstBase + 31),
                         reinterpret_cast<void*>(vmm.ptr + kDstBase + 103),
                         reg_host_dst.data() + 11,
                         reinterpret_cast<void*>(vmm.ptr + kDstBase + 4099)};
    auto gres = staging.TryBatchGet({{&k_mix, get_bufs, mix_szs, 5}},
                                    /*exact_size_match=*/true,
                                    [](const std::vector<size_t>&, auto&) {});
    ASSERT_TRUE(gres.has_value());
    ASSERT_TRUE((*gres)[0].has_value());
    EXPECT_EQ(*(*gres)[0], static_cast<int64_t>(kTotalMix));

    // Verify EVERY reconstructed byte AND untouched sentinel tail bytes!
    std::vector<uint8_t> dev_dst(kSrcArea, 0);
    ASSERT_EQ(CU(cuMemcpyDtoH)(dev_dst.data(), vmm.ptr + kDstBase, kSrcArea),
              CUDA_SUCCESS);
    // Slice 0: 1B at dst+5 from src+1
    EXPECT_EQ(dev_dst[4], 0xDE);
    EXPECT_EQ(dev_dst[5], dev_init[1]);
    EXPECT_EQ(dev_dst[6], 0xDE);
    // Slice 1: 7B at dst+31 from src+19
    EXPECT_EQ(dev_dst[30], 0xDE);
    EXPECT_EQ(std::memcmp(dev_dst.data() + 31, dev_init.data() + 19, 7), 0);
    EXPECT_EQ(dev_dst[38], 0xDE);
    // Slice 2: 13B at dst+103 from src+501
    EXPECT_EQ(dev_dst[102], 0xDE);
    EXPECT_EQ(std::memcmp(dev_dst.data() + 103, dev_init.data() + 501, 13), 0);
    EXPECT_EQ(dev_dst[116], 0xDE);
    // Slice 3: 17B host at reg_host_dst+11 from reg_host_src+3
    EXPECT_EQ(reg_host_dst[10], 0xDE);
    EXPECT_EQ(
        std::memcmp(reg_host_dst.data() + 11, reg_host_src.data() + 3, 17), 0);
    EXPECT_EQ(reg_host_dst[28], 0xDE);
    // Slice 4: 65537B at dst+4099 from src+2049
    EXPECT_EQ(dev_dst[4098], 0xDE);
    EXPECT_EQ(std::memcmp(dev_dst.data() + 4099, dev_init.data() + 2049, 65537),
              0);
    EXPECT_EQ(dev_dst[4099 + 65537], 0xDE);

    // Mixed VMM + unregistered host slice MUST be rejected.
    std::string k_bad = "mix_unreg";
    void* bad_bufs[2] = {vmm_ptr, unreg_host.data()};
    size_t bad_szs[2] = {32, 32};
    auto bres = staging.TryBatchPut({{&k_bad, bad_bufs, bad_szs, 2}}, rc,
                                    [](const std::vector<size_t>&, auto&) {});
    ASSERT_TRUE(bres.has_value());
    EXPECT_FALSE((*bres)[0].has_value());
    EXPECT_EQ((*bres)[0].error(), ErrorCode::INVALID_PARAMS);

    // Exact-size multi-buffer GET rejects oversized buffers cleanly with
    // INVALID_PARAMS WITHOUT poisoning the GET stage, and a subsequent
    // correctly sized multi-buffer GET immediately succeeds.
    void* get_exact_bufs[2] = {reinterpret_cast<void*>(vmm.ptr + 524288),
                               reinterpret_cast<void*>(vmm.ptr + 655360)};
    size_t get_exact_szs[2] = {65536, 65536};  // > kTotalMix
    auto eg = staging.TryBatchGet({{&k_mix, get_exact_bufs, get_exact_szs, 2}},
                                  /*exact_size_match=*/true,
                                  [](const std::vector<size_t>&, auto&) {});
    ASSERT_TRUE(eg.has_value());
    ASSERT_FALSE((*eg)[0].has_value());
    EXPECT_EQ((*eg)[0].error(), ErrorCode::INVALID_PARAMS);

    // Also verify staged_get_fn rejecting dst_total_size != total_size with
    // INVALID_PARAMS (matching batch_get_into_multi_buffers_native exact mode)
    // leaves the GET stage healthy for a subsequent exact-size GET.
    auto exact_staged_get = [&](const std::vector<std::string>& ck,
                                const std::vector<void*>& cb,
                                const std::vector<size_t>& cs) {
        device::CudaVmmStaging::GetRes out(ck.size());
        for (size_t i = 0; i < ck.size(); ++i) {
            std::lock_guard lk(store.mu);
            auto it = store.kv.find(ck[i]);
            if (it == store.kv.end()) {
                out[i] = tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
            } else if (cs[i] != it->second.size()) {
                out[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
            } else {
                (void)cb[i];
                out[i] = static_cast<int64_t>(it->second.size());
            }
        }
        return out;
    };
    auto eg2 = staging.TryBatchGet(
        {{&k_mix, get_exact_bufs, get_exact_szs, 2}}, /*exact_size_match=*/true,
        [](const std::vector<size_t>&, auto&) {}, exact_staged_get);
    ASSERT_TRUE(eg2.has_value());
    ASSERT_FALSE((*eg2)[0].has_value());
    EXPECT_EQ((*eg2)[0].error(), ErrorCode::INVALID_PARAMS);

    // Subsequent correctly sized multi-buffer GET must immediately succeed!
    auto eg_ok = staging.TryBatchGet({{&k_mix, get_bufs, mix_szs, 5}},
                                     /*exact_size_match=*/true,
                                     [](const std::vector<size_t>&, auto&) {});
    ASSERT_TRUE(eg_ok.has_value());
    ASSERT_TRUE((*eg_ok)[0].has_value());
    EXPECT_EQ(*(*eg_ok)[0], static_cast<int64_t>(kTotalMix));

    // Single-buffer GET still allows short reads (exact_size_match=false).
    void* short_buf[1] = {reinterpret_cast<void*>(vmm.ptr + 786432)};
    size_t short_sz[1] = {131072};
    auto sg = staging.TryBatchGet({{&k_mix, short_buf, short_sz, 1}},
                                  /*exact_size_match=*/false,
                                  [](const std::vector<size_t>&, auto&) {});
    ASSERT_TRUE(sg.has_value());
    ASSERT_TRUE((*sg)[0].has_value());
    EXPECT_EQ(*(*sg)[0], static_cast<int64_t>(kTotalMix));

    // Malformed / overflowing multi-buffer slice sum rejected cleanly.
    void* ovf_bufs[2] = {vmm_ptr, vmm_ptr};
    size_t ovf_szs[2] = {std::numeric_limits<size_t>::max() - 15, 32};
    auto og = staging.TryBatchGet({{&k_mix, ovf_bufs, ovf_szs, 2}},
                                  /*exact_size_match=*/true,
                                  [](const std::vector<size_t>&, auto&) {});
    ASSERT_TRUE(og.has_value());
    EXPECT_FALSE((*og)[0].has_value());
    EXPECT_EQ((*og)[0].error(), ErrorCode::INVALID_PARAMS);

    // Oversized 5 MiB key INSIDE the registered 6 MiB VMM range passes lookup
    // and hits staging-capacity (4 MiB) skip check while siblings [0], [2] ok.
    std::string k0 = "idx0", k1 = "idx1_oversize_5m", k2 = "idx2";
    void* b0[1] = {reinterpret_cast<void*>(vmm.ptr + 64)};
    void* b1[1] = {vmm_ptr};
    void* b2[1] = {reinterpret_cast<void*>(vmm.ptr + 128)};
    size_t s0[1] = {64}, s1[1] = {5ULL << 20}, s2[1] = {64};
    auto ov = staging.TryBatchPut(
        {{&k0, b0, s0, 1}, {&k1, b1, s1, 1}, {&k2, b2, s2, 1}}, rc,
        [](const std::vector<size_t>&, auto&) {});
    ASSERT_TRUE(ov.has_value());
    ASSERT_EQ(ov->size(), 3u);
    EXPECT_TRUE((*ov)[0].has_value());
    EXPECT_FALSE((*ov)[1].has_value());
    EXPECT_EQ((*ov)[1].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE((*ov)[2].has_value());

    // Poisoned stage quarantine blocks PUT but leaves GET operational.
    staging.PoisonStageForTesting(0, /*is_put=*/true);
    auto poisoned_put = staging.TryBatchPut(
        {{&k0, b0, s0, 1}}, rc, [](const std::vector<size_t>&, auto&) {});
    ASSERT_TRUE(poisoned_put.has_value());
    EXPECT_FALSE((*poisoned_put)[0].has_value());
    EXPECT_EQ((*poisoned_put)[0].error(), ErrorCode::INTERNAL_ERROR);

    auto healthy_get =
        staging.TryBatchGet({{&k0, b0, s0, 1}}, /*exact_size_match=*/false,
                            [](const std::vector<size_t>&, auto&) {});
    ASSERT_TRUE(healthy_get.has_value());
    EXPECT_TRUE((*healthy_get)[0].has_value());

    // Shutdown returns false because PUT stage was poisoned & quarantined.
    EXPECT_FALSE(staging.Shutdown());
}

TEST(CudaVmmGpuIntegrationTest, UpsertPerKeyHintsAndQuarantineTests) {
    ScopedCudaPrimaryCtx cuda;
    if (!cuda.Init(0)) {
        GTEST_SKIP() << "No CUDA GPU available";
    }
    VmmAlloc vmm;
    if (!vmm.Create(0, 6ULL << 20)) {
        GTEST_SKIP() << "cuMemCreate VMM allocation unsupported on this GPU";
    }
    void* vmm_ptr = reinterpret_cast<void*>(vmm.ptr);

    // 1. UPSERT path (never forwards to PUT) + Per-key ReplicateConfig
    //    ForKeySubset remapping across native + multi-chunk VMM + oversized!
    {
        MockStore store;
        store.ctx = cuda.ctx;
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        std::vector<uint8_t> nat_buf(1024, 0x11);
        ASSERT_TRUE(staging.RegisterBuffer(vmm_ptr, vmm.size).has_value());
        ASSERT_TRUE(
            staging.RegisterBuffer(nat_buf.data(), nat_buf.size()).has_value());

        // Write v1 via TryBatchPut, then overwrite v2 via TryBatchUpsert.
        std::vector<uint8_t> v1(4096), v2(4096), out(4096, 0);
        FillUniquePattern(v1.data(), v1.size(), 50, 0, 1);
        FillUniquePattern(v2.data(), v2.size(), 50, 0, 2);
        ASSERT_EQ(CU(cuMemcpyHtoD)(vmm.ptr, v1.data(), v1.size()),
                  CUDA_SUCCESS);

        std::string kup = "upsert_key";
        size_t sz4k = v1.size();
        ReplicateConfig rc{};
        auto p1 = staging.TryBatchPut({{&kup, &vmm_ptr, &sz4k, 1}}, rc,
                                      [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(p1 && (*p1)[0].has_value());
        EXPECT_EQ(store.put_calls, 1);
        EXPECT_EQ(store.upsert_calls, 0);

        ASSERT_EQ(CU(cuMemcpyHtoD)(vmm.ptr, v2.data(), v2.size()),
                  CUDA_SUCCESS);
        auto u1 =
            staging.TryBatchUpsert({{&kup, &vmm_ptr, &sz4k, 1}}, rc,
                                   [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(u1 && (*u1)[0].has_value());
        EXPECT_EQ(store.put_calls, 1);     // Never forwarded to PUT!
        EXPECT_EQ(store.upsert_calls, 1);  // Routed to UPSERT!

        void* gdst = reinterpret_cast<void*>(vmm.ptr + 8192);
        auto gr = staging.TryBatchGet({{&kup, &gdst, &sz4k, 1}}, true,
                                      [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(gr && (*gr)[0].has_value());
        ASSERT_EQ(CU(cuMemcpyDtoH)(out.data(), vmm.ptr + 8192, out.size()),
                  CUDA_SUCCESS);
        EXPECT_EQ(out, v2);

        // Invalid per-key hints count must be rejected upfront before split.
        ReplicateConfig bad_rc{};
        bad_rc.group_ids = std::vector<std::string>{"only_one"};
        std::string ka = "hint_a", kb = "hint_b";
        auto bad_hint_res = staging.TryBatchPut(
            {{&ka, &vmm_ptr, &sz4k, 1}, {&kb, &vmm_ptr, &sz4k, 1}}, bad_rc,
            [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(bad_hint_res.has_value());
        ASSERT_EQ(bad_hint_res->size(), 2u);
        EXPECT_EQ((*bad_hint_res)[0].error(), ErrorCode::INVALID_PARAMS);
        EXPECT_EQ((*bad_hint_res)[1].error(), ErrorCode::INVALID_PARAMS);

        // Valid per-key hints across:
        // [0] native, [1] VMM 3 MiB (chunk 1), [2] VMM 5 MiB (oversized skip),
        // [3] VMM 3 MiB (chunk 2).
        store.observed_group_ids.clear();
        store.observed_session_ids.clear();
        store.observed_write_keys.clear();
        std::string k0 = "h_nat", k1 = "h_vmm1", k2 = "h_big", k3 = "h_vmm2";
        void* p0 = nat_buf.data();
        void* p1p = vmm_ptr;
        void* p2p = vmm_ptr;
        void* p3p = reinterpret_cast<void*>(vmm.ptr + (3ULL << 20));
        size_t s0 = 1024, s1 = 3ULL << 20, s2 = 5ULL << 20, s3 = 3ULL << 20;

        ReplicateConfig hint_rc{};
        hint_rc.group_ids = std::vector<std::string>{"g0", "g1", "g2", "g3"};
        hint_rc.session_ids = std::vector<std::string>{"s0", "s1", "s2", "s3"};
        std::vector<size_t> native_seen;
        auto hr = staging.TryBatchUpsert(
            {{&k0, &p0, &s0, 1},
             {&k1, &p1p, &s1, 1},
             {&k2, &p2p, &s2, 1},
             {&k3, &p3p, &s3, 1}},
            hint_rc,
            [&](const std::vector<size_t>& idxs,
                device::CudaVmmStaging::PutRes& out_res) {
                native_seen = idxs;
                for (size_t idx : idxs) out_res[idx] = {};
            });
        ASSERT_TRUE(hr.has_value());
        EXPECT_EQ(native_seen, (std::vector<size_t>{0}));
        EXPECT_TRUE((*hr)[0].has_value());
        EXPECT_TRUE((*hr)[1].has_value());
        EXPECT_FALSE((*hr)[2].has_value());
        EXPECT_EQ((*hr)[2].error(), ErrorCode::INVALID_PARAMS);
        EXPECT_TRUE((*hr)[3].has_value());

        // Chunk 1 got k1 with ("g1", "s1"), Chunk 2 got k3 with ("g3", "s3").
        ASSERT_EQ(store.observed_write_keys.size(), 2u);
        EXPECT_EQ(store.observed_write_keys[0],
                  (std::vector<std::string>{"h_vmm1"}));
        EXPECT_EQ(store.observed_group_ids[0],
                  (std::vector<std::string>{"g1"}));
        EXPECT_EQ(store.observed_session_ids[0],
                  (std::vector<std::string>{"s1"}));
        EXPECT_EQ(store.observed_write_keys[1],
                  (std::vector<std::string>{"h_vmm2"}));
        EXPECT_EQ(store.observed_group_ids[1],
                  (std::vector<std::string>{"g3"}));
        EXPECT_EQ(store.observed_session_ids[1],
                  (std::vector<std::string>{"s3"}));

        EXPECT_TRUE(staging.Shutdown());
    }

    // 2. TRANSFER_FAIL on PUT immediately quarantines PUT stage.
    {
        MockStore store;
        store.ctx = cuda.ctx;
        store.fail_transfer_key = "rdma_timeout_put";
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        ASSERT_TRUE(staging.RegisterBuffer(vmm_ptr, vmm.size).has_value());
        std::string kt = "rdma_timeout_put";
        std::string kn = "after_timeout_put";
        size_t sz = 4096;
        ReplicateConfig rc{};
        auto r1 = staging.TryBatchPut({{&kt, &vmm_ptr, &sz, 1}}, rc,
                                      [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(r1 && !(*r1)[0].has_value());
        EXPECT_EQ((*r1)[0].error(), ErrorCode::TRANSFER_FAIL);

        // Subsequent PUT must be refused because PUT stage is quarantined!
        store.fail_transfer_key.clear();
        auto r2 = staging.TryBatchPut({{&kn, &vmm_ptr, &sz, 1}}, rc,
                                      [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(r2 && !(*r2)[0].has_value());
        EXPECT_EQ((*r2)[0].error(), ErrorCode::INTERNAL_ERROR);
        EXPECT_FALSE(staging.Shutdown());
    }

    // 3. TRANSFER_FAIL on GET immediately quarantines GET stage.
    {
        MockStore store;
        store.ctx = cuda.ctx;
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        ASSERT_TRUE(staging.RegisterBuffer(vmm_ptr, vmm.size).has_value());
        std::string kt = "rdma_timeout_get";
        size_t sz = 4096;
        ReplicateConfig rc{};
        auto p = staging.TryBatchPut({{&kt, &vmm_ptr, &sz, 1}}, rc,
                                     [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(p && (*p)[0].has_value());

        store.fail_transfer_key = kt;
        auto g1 = staging.TryBatchGet({{&kt, &vmm_ptr, &sz, 1}}, true,
                                      [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(g1 && !(*g1)[0].has_value());
        EXPECT_EQ((*g1)[0].error(), ErrorCode::TRANSFER_FAIL);

        // Subsequent GET must be refused because GET stage is quarantined!
        store.fail_transfer_key.clear();
        auto g2 = staging.TryBatchGet({{&kt, &vmm_ptr, &sz, 1}}, true,
                                      [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(g2 && !(*g2)[0].has_value());
        EXPECT_EQ((*g2)[0].error(), ErrorCode::INTERNAL_ERROR);
        EXPECT_FALSE(staging.Shutdown());
    }

    // 4. Failed staging deregistration on Shutdown() quarantines cleanly and
    //    returns false without freeing still-registered staging memory.
    {
        MockStore store;
        store.ctx = cuda.ctx;
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        ASSERT_TRUE(staging.RegisterBuffer(vmm_ptr, vmm.size).has_value());
        store.fail_unreg_staging = true;
        EXPECT_FALSE(staging.Shutdown());
    }
}

TEST(CudaVmmGpuIntegrationTest,
     ContextlessWorkerNativePassthroughAndLeaseWait) {
    ScopedCudaPrimaryCtx cuda;
    if (!cuda.Init(0)) {
        GTEST_SKIP() << "No CUDA GPU available";
    }
    VmmAlloc vmm;
    if (!vmm.Create(0, 4ULL << 20)) {
        GTEST_SKIP() << "cuMemCreate VMM allocation unsupported on this GPU";
    }
    CUdeviceptr native_gpu = 0;
    ASSERT_EQ(CU(cuMemAlloc)(&native_gpu, 65536), CUDA_SUCCESS);

    MockStore store;
    store.ctx = cuda.ctx;
    CudaVmmStagingConfig cfg;
    cfg.staging_bytes = 4ULL << 20;
    device::CudaVmmStaging staging(store.MakeBackend(), cfg);

    void* vmm_ptr = reinterpret_cast<void*>(vmm.ptr);
    void* nat_ptr = reinterpret_cast<void*>(native_gpu);
    ASSERT_TRUE(staging.RegisterBuffer(vmm_ptr, vmm.size).has_value());
    ASSERT_TRUE(staging.RegisterBuffer(nat_ptr, 65536).has_value());

    // Native cuMemAlloc passes straight through with std::nullopt.
    std::string kn = "native_zero_copy";
    size_t nsz = 4096;
    ReplicateConfig rc{};
    auto np = staging.TryBatchPut({{&kn, &nat_ptr, &nsz, 1}}, rc,
                                  [](const std::vector<size_t>&, auto&) {});
    EXPECT_FALSE(np.has_value());

    // Context-less worker thread runs PUT+GET without leaking a CUDA context.
    // Timeout-safe sync + RAII join guards prevent std::terminate on failure.
    struct ScopedJoin {
        std::thread& t;
        ~ScopedJoin() {
            if (t.joinable()) t.join();
        }
    };
    struct ScopedRelease {
        std::function<void()> fn;
        ~ScopedRelease() {
            if (fn) fn();
        }
    };

    std::promise<bool> worker_done;
    auto worker_fut = worker_done.get_future();
    std::thread worker([&]() {
        bool ok = false;
        struct Fulfill {
            std::promise<bool>& p;
            bool& ok;
            ~Fulfill() { p.set_value(ok); }
        } fulfill{worker_done, ok};

        CUcontext before = nullptr;
        if (CU(cuCtxGetCurrent)(&before) != CUDA_SUCCESS || before != nullptr) {
            return;
        }
        std::string kw = "ctxless_key";
        size_t wsz = 1024;
        auto wp = staging.TryBatchPut({{&kw, &vmm_ptr, &wsz, 1}}, rc,
                                      [](const std::vector<size_t>&, auto&) {});
        if (!wp.has_value() || !(*wp)[0].has_value()) return;
        CUcontext after = nullptr;
        if (CU(cuCtxGetCurrent)(&after) != CUDA_SUCCESS || after != nullptr) {
            return;
        }
        ok = true;
    });
    ScopedJoin worker_join{worker};
    ASSERT_EQ(worker_fut.wait_for(std::chrono::seconds(10)),
              std::future_status::ready);
    worker.join();
    EXPECT_TRUE(worker_fut.get());

    // Concurrent UnregisterBuffer waits until an in-flight VMM PUT lease exits.
    std::promise<void> entered_put, release_put;
    auto entered_fut = entered_put.get_future();
    auto release_fut = release_put.get_future();
    std::atomic<bool> unreg_finished{false};
    std::atomic<bool> release_signaled{false};
    auto ensure_release = [&]() {
        if (!release_signaled.exchange(true)) release_put.set_value();
    };
    store.on_put_hook = [&]() {
        entered_put.set_value();
        (void)release_fut.wait_for(std::chrono::seconds(10));
    };

    std::atomic<bool> putter_ok{false};
    std::thread putter([&]() {
        std::string kl = "lease_key";
        size_t lsz = 1024;
        auto r = staging.TryBatchPut({{&kl, &vmm_ptr, &lsz, 1}}, rc,
                                     [](const std::vector<size_t>&, auto&) {});
        putter_ok.store(r.has_value() && (*r)[0].has_value(),
                        std::memory_order_release);
    });
    ScopedJoin putter_join{putter};
    std::thread unreg;
    ScopedJoin unreg_join{unreg};
    ScopedRelease release_guard{ensure_release};
    ASSERT_EQ(entered_fut.wait_for(std::chrono::seconds(10)),
              std::future_status::ready);

    std::atomic<bool> unreg_ok{false};
    unreg = std::thread([&]() {
        auto u = staging.UnregisterBuffer(vmm_ptr);
        unreg_ok.store(u.has_value() && u->has_value(),
                       std::memory_order_release);
        unreg_finished.store(true, std::memory_order_release);
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_FALSE(unreg_finished.load(std::memory_order_acquire));
    ensure_release();
    putter.join();
    unreg.join();
    EXPECT_TRUE(putter_ok.load(std::memory_order_acquire));
    EXPECT_TRUE(unreg_ok.load(std::memory_order_acquire));
    EXPECT_TRUE(unreg_finished.load(std::memory_order_acquire));

    EXPECT_TRUE(staging.Shutdown());
    (void)CU(cuMemFree)(native_gpu);
}

TEST(CudaVmmGpuIntegrationTest,
     FlexibleReplicaReopenRefusalAndRegExceptionQuarantine) {
    ScopedCudaPrimaryCtx cuda;
    if (!cuda.Init(0)) {
        GTEST_SKIP() << "No CUDA GPU available";
    }
    VmmAlloc vmm;
    if (!vmm.Create(0, 4ULL << 20)) {
        GTEST_SKIP() << "cuMemCreate VMM allocation unsupported on this GPU";
    }
    void* vmm_ptr = reinterpret_cast<void*>(vmm.ptr);

    // 1. FLEXIBLE_DUAL_REPLICA write is rejected with NOT_SUPPORTED without
    //    poisoning the PUT stage, and clean Shutdown() allows Reopen().
    {
        MockStore store;
        store.ctx = cuda.ctx;
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        ASSERT_TRUE(staging.RegisterBuffer(vmm_ptr, vmm.size).has_value());
        std::string kf = "flex_dual_key";
        std::string ks = "single_ok_key";
        size_t sz = 4096;
        ReplicateConfig flex_rc{};
        flex_rc.replica_num = 1;
        flex_rc.nof_replica_num = 1;
        auto rf = staging.TryBatchPut({{&kf, &vmm_ptr, &sz, 1}}, flex_rc,
                                      [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(rf.has_value());
        ASSERT_FALSE((*rf)[0].has_value());
        EXPECT_EQ((*rf)[0].error(), ErrorCode::NOT_SUPPORTED);
        EXPECT_EQ(store.put_calls, 0);

        // PUT stage must remain healthy for normal SINGLE_REPLICA write.
        ReplicateConfig single_rc{};
        auto rs = staging.TryBatchPut({{&ks, &vmm_ptr, &sz, 1}}, single_rc,
                                      [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(rs.has_value());
        EXPECT_TRUE((*rs)[0].has_value());

        // Clean Shutdown() resets vmm_count to 0 and allows Reopen().
        EXPECT_TRUE(staging.Shutdown());
        EXPECT_FALSE(staging.HasVmmBuffers());
        EXPECT_TRUE(staging.Reopen());
        EXPECT_TRUE(staging.RegisterBuffer(vmm_ptr, vmm.size).has_value());
        EXPECT_TRUE(staging.Shutdown());
    }

    // 2. Quarantined Shutdown() keeps HasVmmBuffers() true and refuses Reopen.
    {
        MockStore store;
        store.ctx = cuda.ctx;
        store.fail_transfer_key = "quarantine_reopen_key";
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        ASSERT_TRUE(staging.RegisterBuffer(vmm_ptr, vmm.size).has_value());
        std::string kq = "quarantine_reopen_key";
        size_t sz = 4096;
        ReplicateConfig rc{};
        auto r = staging.TryBatchPut({{&kq, &vmm_ptr, &sz, 1}}, rc,
                                     [](const std::vector<size_t>&, auto&) {});
        ASSERT_TRUE(r && !(*r)[0].has_value());
        EXPECT_EQ((*r)[0].error(), ErrorCode::TRANSFER_FAIL);

        EXPECT_FALSE(staging.Shutdown());
        EXPECT_TRUE(staging.HasVmmBuffers());
        EXPECT_FALSE(staging.Reopen());
    }

    // 3. Exception during Tier 1 GPU staging reg_native quarantines rather
    //    than freeing and refuses Reopen().
    {
        MockStore store;
        store.ctx = cuda.ctx;
        store.throw_on_gpu_reg = true;
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        cfg.force_tier = 1;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        auto r = staging.RegisterBuffer(vmm_ptr, vmm.size);
        EXPECT_FALSE(r.has_value());
        EXPECT_FALSE(staging.Shutdown());
        EXPECT_TRUE(staging.HasVmmBuffers());
        EXPECT_FALSE(staging.Reopen());
    }

    // 4. Exception during host staging reg_native quarantines rather than
    //    freeing and refuses Reopen().
    {
        MockStore store;
        store.ctx = cuda.ctx;
        store.throw_on_host_reg = true;
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        cfg.force_tier = 3;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        auto r = staging.RegisterBuffer(vmm_ptr, vmm.size);
        EXPECT_FALSE(r.has_value());
        EXPECT_FALSE(staging.Shutdown());
        EXPECT_TRUE(staging.HasVmmBuffers());
        EXPECT_FALSE(staging.Reopen());
    }

    // 5. Exception during user RegisterBuffer reg_native quarantines the
    //    registration entry, blocks overlapping re-registration, and refuses
    //    Reopen().
    {
        MockStore store;
        store.ctx = cuda.ctx;
        store.throw_on_next_reg = true;
        CudaVmmStagingConfig cfg;
        cfg.staging_bytes = 4ULL << 20;
        device::CudaVmmStaging staging(store.MakeBackend(), cfg);

        std::vector<uint8_t> user_buf(1024, 0);
        auto r = staging.RegisterBuffer(user_buf.data(), user_buf.size());
        EXPECT_FALSE(r.has_value());
        EXPECT_EQ(r.error(), ErrorCode::INTERNAL_ERROR);
        EXPECT_FALSE(staging.RegisterBuffer(user_buf.data(), user_buf.size())
                         .has_value());
        EXPECT_FALSE(staging.Shutdown());
        EXPECT_TRUE(staging.HasVmmBuffers());
        EXPECT_FALSE(staging.Reopen());
    }
}

#endif  // USE_CUDA

}  // namespace
}  // namespace mooncake
