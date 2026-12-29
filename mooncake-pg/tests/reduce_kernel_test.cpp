#include <cuda_bf16.h>
#include <cuda_fp16.h>
#include <cuda_runtime.h>
#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <vector>

#include "common_types.h"
#include "mooncake_worker_kernels.cuh"

namespace {

bool hasCudaDevice() {
    int count = 0;
    return cudaGetDeviceCount(&count) == cudaSuccess && count > 0;
}

template <typename T, typename LaunchFn>
std::vector<T> runReduce(const std::vector<T>& src_host, size_t num_elements,
                         size_t num_ranks, mooncake::ReduceOp op,
                         const std::vector<uint8_t>& active_ranks_host,
                         LaunchFn launch_fn) {
    T* d_src = nullptr;
    T* d_dst = nullptr;
    bool* d_active = nullptr;

    EXPECT_EQ(cudaMalloc(&d_src, src_host.size() * sizeof(T)), cudaSuccess);
    EXPECT_EQ(cudaMalloc(&d_dst, num_elements * sizeof(T)), cudaSuccess);
    EXPECT_EQ(cudaMalloc(&d_active, num_ranks * sizeof(bool)), cudaSuccess);

    std::vector<uint8_t> active_bool_bytes(num_ranks);
    for (size_t i = 0; i < num_ranks; ++i) {
        active_bool_bytes[i] = active_ranks_host[i] ? 1 : 0;
    }

    EXPECT_EQ(cudaMemcpy(d_src, src_host.data(), src_host.size() * sizeof(T),
                         cudaMemcpyHostToDevice),
              cudaSuccess);
    EXPECT_EQ(cudaMemcpy(d_active, active_bool_bytes.data(),
                         num_ranks * sizeof(bool), cudaMemcpyHostToDevice),
              cudaSuccess);

    launch_fn(d_dst, d_src, num_elements, num_ranks, static_cast<int>(op),
              d_active, nullptr);
    EXPECT_EQ(cudaGetLastError(), cudaSuccess);
    EXPECT_EQ(cudaDeviceSynchronize(), cudaSuccess);

    std::vector<T> dst_host(num_elements);
    EXPECT_EQ(cudaMemcpy(dst_host.data(), d_dst, num_elements * sizeof(T),
                         cudaMemcpyDeviceToHost),
              cudaSuccess);

    cudaFree(d_active);
    cudaFree(d_dst);
    cudaFree(d_src);
    return dst_host;
}

}  // namespace

TEST(ReduceKernelTest, FP16SumAvoidsIntermediateOverflow) {
    if (!hasCudaDevice()) {
        GTEST_SKIP() << "CUDA device unavailable";
    }
    // Exercise more than one grid stride (64 * 256 = 16384 threads).
    constexpr size_t kNumElements = 17000;
    constexpr size_t kNumRanks = 4;
    const float rank_vals[kNumRanks] = {40000.0f, 40000.0f, -40000.0f,
                                        -40000.0f};

    std::vector<__half> src(kNumRanks * kNumElements);
    for (size_t r = 0; r < kNumRanks; ++r) {
        const __half h = __float2half_rn(rank_vals[r]);
        for (size_t i = 0; i < kNumElements; ++i) {
            src[r * kNumElements + i] = h;
        }
    }
    std::vector<uint8_t> active(kNumRanks, 1);

    auto dst = runReduce(src, kNumElements, kNumRanks, mooncake::ReduceOp::Sum,
                         active, mooncake::launchReduceKernel_fp16);
    for (size_t i = 0; i < kNumElements; ++i) {
        EXPECT_FLOAT_EQ(__half2float(dst[i]), 0.0f) << "at index " << i;
    }
}

TEST(ReduceKernelTest, FP16ProductAvoidsIntermediateOverflow) {
    if (!hasCudaDevice()) {
        GTEST_SKIP() << "CUDA device unavailable";
    }
    constexpr size_t kNumElements = 2;
    constexpr size_t kNumRanks = 3;
    std::vector<__half> src = {
        __float2half_rn(300.0f), __float2half_rn(512.0f),
        __float2half_rn(300.0f), __float2half_rn(512.0f),
        __float2half_rn(0.01f),  __float2half_rn(1.0f / 256.0f),
    };
    std::vector<uint8_t> active(kNumRanks, 1);

    auto dst =
        runReduce(src, kNumElements, kNumRanks, mooncake::ReduceOp::Product,
                  active, mooncake::launchReduceKernel_fp16);
    const float expected0 = __half2float(__float2half_rn(
        300.0f * 300.0f * __half2float(__float2half_rn(0.01f))));
    EXPECT_FALSE(std::isinf(__half2float(dst[0])));
    EXPECT_FLOAT_EQ(__half2float(dst[0]), expected0);
    EXPECT_FLOAT_EQ(__half2float(dst[1]), 1024.0f);
}

TEST(ReduceKernelTest, BF16SumAvoidsStagnation) {
    if (!hasCudaDevice()) {
        GTEST_SKIP() << "CUDA device unavailable";
    }
    constexpr size_t kNumElements = 128;
    constexpr size_t kNumRanks = 65;
    std::vector<__nv_bfloat16> src(kNumRanks * kNumElements);
    const __nv_bfloat16 base = __float2bfloat16(256.0f);
    const __nv_bfloat16 one = __float2bfloat16(1.0f);
    for (size_t i = 0; i < kNumElements; ++i) {
        src[i] = base;
    }
    for (size_t r = 1; r < kNumRanks; ++r) {
        for (size_t i = 0; i < kNumElements; ++i) {
            src[r * kNumElements + i] = one;
        }
    }
    std::vector<uint8_t> active(kNumRanks, 1);

    auto dst = runReduce(src, kNumElements, kNumRanks, mooncake::ReduceOp::Sum,
                         active, mooncake::launchReduceKernel_bf16);
    for (size_t i = 0; i < kNumElements; ++i) {
        EXPECT_FLOAT_EQ(__bfloat162float(dst[i]), 320.0f) << "at index " << i;
    }
}

TEST(ReduceKernelTest, FP16AndBF16MinMaxAndPartialActiveRanks) {
    if (!hasCudaDevice()) {
        GTEST_SKIP() << "CUDA device unavailable";
    }
    constexpr size_t kNumElements = 4;
    constexpr size_t kNumRanks = 4;
    // Rank 0 and rank 2 are inactive with extreme sentinel values.
    const std::vector<uint8_t> active = {0, 1, 0, 1};
    const float vals[kNumRanks][kNumElements] = {
        {60000.0f, -60000.0f, 60000.0f, -60000.0f},
        {-3.5f, 12.0f, 4.0f, -8.0f},
        {-60000.0f, 60000.0f, -60000.0f, 60000.0f},
        {5.5f, -2.0f, 4.0f, -1.0f},
    };

    std::vector<__half> src_fp16(kNumRanks * kNumElements);
    std::vector<__nv_bfloat16> src_bf16(kNumRanks * kNumElements);
    for (size_t r = 0; r < kNumRanks; ++r) {
        for (size_t i = 0; i < kNumElements; ++i) {
            src_fp16[r * kNumElements + i] = __float2half_rn(vals[r][i]);
            src_bf16[r * kNumElements + i] = __float2bfloat16(vals[r][i]);
        }
    }

    const float expected_min[kNumElements] = {-3.5f, -2.0f, 4.0f, -8.0f};
    const float expected_max[kNumElements] = {5.5f, 12.0f, 4.0f, -1.0f};

    auto fp16_min =
        runReduce(src_fp16, kNumElements, kNumRanks, mooncake::ReduceOp::Min,
                  active, mooncake::launchReduceKernel_fp16);
    auto fp16_max =
        runReduce(src_fp16, kNumElements, kNumRanks, mooncake::ReduceOp::Max,
                  active, mooncake::launchReduceKernel_fp16);
    auto bf16_min =
        runReduce(src_bf16, kNumElements, kNumRanks, mooncake::ReduceOp::Min,
                  active, mooncake::launchReduceKernel_bf16);
    auto bf16_max =
        runReduce(src_bf16, kNumElements, kNumRanks, mooncake::ReduceOp::Max,
                  active, mooncake::launchReduceKernel_bf16);

    for (size_t i = 0; i < kNumElements; ++i) {
        EXPECT_FLOAT_EQ(__half2float(fp16_min[i]), expected_min[i]);
        EXPECT_FLOAT_EQ(__half2float(fp16_max[i]), expected_max[i]);
        EXPECT_FLOAT_EQ(__bfloat162float(bf16_min[i]), expected_min[i]);
        EXPECT_FLOAT_EQ(__bfloat162float(bf16_max[i]), expected_max[i]);
    }

    const std::vector<uint8_t> none_active(kNumRanks, 0);
    auto fp16_zero =
        runReduce(src_fp16, kNumElements, kNumRanks, mooncake::ReduceOp::Sum,
                  none_active, mooncake::launchReduceKernel_fp16);
    auto bf16_zero =
        runReduce(src_bf16, kNumElements, kNumRanks, mooncake::ReduceOp::Sum,
                  none_active, mooncake::launchReduceKernel_bf16);
    for (size_t i = 0; i < kNumElements; ++i) {
        EXPECT_FLOAT_EQ(__half2float(fp16_zero[i]), 0.0f);
        EXPECT_FLOAT_EQ(__bfloat162float(bf16_zero[i]), 0.0f);
    }
}

TEST(ReduceKernelTest, WiderAndIntegerTypesKeepNativePrecision) {
    if (!hasCudaDevice()) {
        GTEST_SKIP() << "CUDA device unavailable";
    }
    constexpr size_t kNumElements = 2;
    constexpr size_t kNumRanks = 2;
    const std::vector<uint8_t> active = {1, 1};

    // Values that lose precision if truncated through float (24-bit mantissa).
    const int64_t big_i64 = (int64_t{1} << 50);
    std::vector<int64_t> src_i64 = {big_i64 + 1, -big_i64, 2, 3};
    auto dst_i64 =
        runReduce(src_i64, kNumElements, kNumRanks, mooncake::ReduceOp::Sum,
                  active, mooncake::launchReduceKernel_int64);
    EXPECT_EQ(dst_i64[0], big_i64 + 3);
    EXPECT_EQ(dst_i64[1], -big_i64 + 3);

    const double big_f64 = 9007199254740992.0;  // 2^53
    std::vector<double> src_f64 = {big_f64 / 2.0, -big_f64 / 2.0, 1.0, -1.0};
    auto dst_f64 =
        runReduce(src_f64, kNumElements, kNumRanks, mooncake::ReduceOp::Sum,
                  active, mooncake::launchReduceKernel_double);
    EXPECT_DOUBLE_EQ(dst_f64[0], big_f64 / 2.0 + 1.0);
    EXPECT_DOUBLE_EQ(dst_f64[1], -big_f64 / 2.0 - 1.0);
}
