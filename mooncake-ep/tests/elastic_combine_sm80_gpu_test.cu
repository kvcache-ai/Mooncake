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

#include <cuda_bf16.h>
#include <cuda_runtime.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <set>
#include <vector>

#include <elastic/mooncake_ep_elastic_combine_official.cuh>
#include <elastic/mooncake_ep_elastic_combine_reduce_epilogue.cuh>
#include <elastic/mooncake_ep_elastic_ptx.cuh>

namespace mooncake::elastic {
namespace {

constexpr int64_t kTestTimeoutCycles = 2000000000LL;

nv_bfloat16 float_to_bf16(float value) {
    uint32_t bits = 0;
    std::memcpy(&bits, &value, sizeof(bits));
    const uint16_t raw =
        static_cast<uint16_t>((bits + 0x7fffu + ((bits >> 16) & 1u)) >> 16);
    nv_bfloat16 out;
    std::memcpy(&out, &raw, sizeof(out));
    return out;
}

float bf16_to_float(nv_bfloat16 value) {
    uint16_t raw = 0;
    std::memcpy(&raw, &value, sizeof(raw));
    const uint32_t bits = static_cast<uint32_t>(raw) << 16;
    float out = 0.0f;
    std::memcpy(&out, &bits, sizeof(out));
    return out;
}

template <typename T>
class DeviceBuffer {
   public:
    explicit DeviceBuffer(size_t n = 0) : n_(n) {
        if (n_ > 0) EXPECT_EQ(cudaMalloc(&ptr_, n_ * sizeof(T)), cudaSuccess);
    }
    ~DeviceBuffer() {
        if (ptr_) cudaFree(ptr_);
    }
    DeviceBuffer(const DeviceBuffer&) = delete;
    DeviceBuffer& operator=(const DeviceBuffer&) = delete;

    void zero() { ASSERT_EQ(cudaMemset(ptr_, 0, n_ * sizeof(T)), cudaSuccess); }
    void copy_from_host(const std::vector<T>& h) {
        ASSERT_EQ(h.size(), n_);
        ASSERT_EQ(
            cudaMemcpy(ptr_, h.data(), n_ * sizeof(T), cudaMemcpyHostToDevice),
            cudaSuccess);
    }
    std::vector<T> copy_to_host() const {
        std::vector<T> h(n_);
        EXPECT_EQ(
            cudaMemcpy(h.data(), ptr_, n_ * sizeof(T), cudaMemcpyDeviceToHost),
            cudaSuccess);
        return h;
    }
    T* get() const { return ptr_; }

   private:
    T* ptr_ = nullptr;
    size_t n_ = 0;
};

template <bool kIsNcclFlag>
struct MockOps {
    struct Context {
        bool nvlink_bypass;
    };
    static constexpr bool kIsNccl = kIsNcclFlag;
    static constexpr int kNumQPs = 1;
    Context ctx;

    __device__ __forceinline__ MockOps(const Context& c, int, int, int, int = 0,
                                       int = 0, int = 0, int = 1)
        : ctx(c) {}
    template <typename team_t>
    __device__ __forceinline__ bool is_nvlink_accessible(int) const {
        return ctx.nvlink_bypass;
    }
    template <typename team_t>
    __device__ __forceinline__ void* get_sym_ptr(void* p, int) const {
        return p;
    }
    template <typename team_t>
    __device__ __forceinline__ void put(void* dst_ptr, const void* src_ptr,
                                        int num_bytes, int, int = 0) const {
        auto* dst = static_cast<uint8_t*>(dst_ptr);
        const auto* src = static_cast<const uint8_t*>(src_ptr);
        for (int i = 0; i < num_bytes; ++i) dst[i] = src[i];
        __threadfence_system();
    }
    template <typename team_t, typename value_t>
    __device__ __forceinline__ void red_add_rel(value_t* p, value_t v, int,
                                                int = 0) const {
        ptx::red_add_rel_sys(p, v);
    }
    __device__ __forceinline__ void flush() const { __threadfence_system(); }
};

__global__ void tma_store_1d_warp_test_kernel(uint8_t* dst, const uint8_t* src,
                                              int num_bytes, int smem_offset) {
    extern __shared__ __align__(32) uint8_t smem[];
    const int lane_idx = ptx::get_lane_idx();
    uint8_t* smem_src = smem + smem_offset;
    for (int i = lane_idx; i < num_bytes; i += 32) smem_src[i] = src[i];
    ptx::tma_store_fence();
    __syncwarp();
    ptx::tma_store_1d_warp(dst, smem_src, num_bytes, lane_idx);
    ptx::tma_store_wait();
    __syncwarp();
}

class ElasticCombineSm80GpuTest : public ::testing::Test {
   protected:
    void SetUp() override {
        int count = 0;
        if (cudaGetDeviceCount(&count) != cudaSuccess || count <= 0) {
            GTEST_SKIP() << "No CUDA device available";
        }
        ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
        ASSERT_EQ(cudaGetDeviceProperties(&prop_, 0), cudaSuccess);
        if (prop_.major < 8) {
            GTEST_SKIP() << "Requires SM80+ (Ampere or newer) GPU";
        }
        if (!prop_.cooperativeLaunch) {
            GTEST_SKIP() << "CUDA cooperative launch not supported";
        }
    }
    cudaDeviceProp prop_{};
};

template <typename Ops, bool kUseExpandedLayout, int kHidden, int kNumTopk>
void run_combine_pipeline_case(int num_iters, bool initial_nvlink_bypass,
                               bool run_epilogue) {
    constexpr int kNumSMs = 2, kNumWarps = 4, kNumRanks = 1;
    constexpr int kNumMaxTokens = 16, kNumExperts = 8, kNumTokens = 9;
    constexpr int kInputRows = kUseExpandedLayout ? kNumTokens * 3 : kNumTokens;
    constexpr int kNumHiddenBytes = kHidden * 2;
    constexpr int kMetaStride = 2 + kNumTopk;
    constexpr size_t kH = kHidden;

    const auto comm_tok =
        layout::TokenLayout(kNumHiddenBytes, 0, kNumTopk, false);
    const auto recv_buf =
        layout::BufferLayout<false>(comm_tok, 1, kNumMaxTokens);
    const auto out_tok = layout::TokenLayout(kNumHiddenBytes, 0, 0, false);
    const int combine_smem = static_cast<int>(
        layout::BufferLayout<true>(comm_tok, kNumWarps, 1).get_num_bytes());
    const int epilogue_smem = static_cast<int>(
        layout::BufferLayout<false>(out_tok, kNumWarps, 1).get_num_bytes());

    std::vector<int> h_meta(kNumTokens * kMetaStride, -1);
    std::vector<topk_idx_t> h_topk(kNumTokens * kNumTopk, -1);
    for (int t = 0; t < kNumTokens; ++t) {
        h_meta[t * kMetaStride] = t;
        h_meta[t * kMetaStride + 1] = 0;
        if constexpr (kUseExpandedLayout) {
            const int slots = (t % 3 == 0) ? 1 : ((t % 3 == 1) ? 2 : 3);
            for (int k = 0; k < slots; ++k) {
                h_meta[t * kMetaStride + 2 + k] = t * 3 + k;
            }
        }
        h_topk[t * kNumTopk + 0] = t % kNumExperts;
        h_topk[t * kNumTopk + 1] = (t + 1) % kNumExperts;
        if (kNumTopk > 3) h_topk[t * kNumTopk + 3] = (t + 3) % kNumExperts;
    }

    DeviceBuffer<nv_bfloat16> d_x(kInputRows * kH), d_b0(kNumTokens * kH);
    DeviceBuffer<nv_bfloat16> d_b1(kNumTokens * kH), d_out(kNumTokens * kH);
    DeviceBuffer<float> d_w(kNumTokens * kNumTopk),
        d_out_w(kNumTokens * kNumTopk);
    DeviceBuffer<int> d_meta(h_meta.size()), d_psum(1);
    DeviceBuffer<topk_idx_t> d_topk(h_topk.size());
    DeviceBuffer<uint8_t> d_comm(recv_buf.get_num_bytes() * 2);
    DeviceBuffer<uint8_t> d_ws(layout::WorkspaceLayout::get_num_bytes());
    d_meta.copy_from_host(h_meta);
    d_psum.copy_from_host({kNumTokens});
    d_topk.copy_from_host(h_topk);
    d_comm.zero();
    d_ws.zero();

    auto combine_k =
        combine<Ops, true, kUseExpandedLayout, true, kNumSMs, kNumWarps,
                kNumRanks, kHidden, kNumMaxTokens, kNumExperts, kNumTopk,
                Ops::kNumQPs, kTestTimeoutCycles>;
    auto epilogue_k =
        combine_reduce_epilogue<false, true, 0, kNumWarps, 1, kNumRanks,
                                kHidden, kNumMaxTokens, kNumExperts, kNumTopk>;
    ASSERT_EQ(cudaFuncSetAttribute(reinterpret_cast<const void*>(combine_k),
                                   cudaFuncAttributeMaxDynamicSharedMemorySize,
                                   combine_smem),
              cudaSuccess);
    ASSERT_EQ(cudaFuncSetAttribute(reinterpret_cast<const void*>(epilogue_k),
                                   cudaFuncAttributeMaxDynamicSharedMemorySize,
                                   epilogue_smem),
              cudaSuccess);

    for (int iter = 0; iter < num_iters; ++iter) {
        const bool nvlink_bypass =
            (num_iters == 1) ? initial_nvlink_bypass : (iter % 2 == 0);
        const bool with_bias = run_epilogue && (iter % 3 != 0);

        std::vector<nv_bfloat16> h_x(kInputRows * kH), h_b0(kNumTokens * kH),
            h_b1(kNumTokens * kH);
        std::vector<float> h_w(kNumTokens * kNumTopk);
        for (int r = 0; r < kInputRows; ++r) {
            for (int c = 0; c < kHidden; ++c) {
                h_x[r * kH + c] = float_to_bf16(
                    0.25f * (((iter * 5 + r * 7 + c * 3) % 25) - 12));
            }
        }
        for (int t = 0; t < kNumTokens; ++t) {
            for (int c = 0; c < kHidden; ++c) {
                h_b0[t * kH + c] = float_to_bf16(0.5f * ((iter + t) % 5 - 2));
                h_b1[t * kH + c] = float_to_bf16(0.25f * ((iter + c) % 7 - 3));
            }
            for (int k = 0; k < kNumTopk; ++k) {
                h_w[t * kNumTopk + k] =
                    0.125f * (iter * 10 + t * kNumTopk + k + 1);
            }
        }
        d_x.copy_from_host(h_x);
        d_w.copy_from_host(h_w);
        d_b0.copy_from_host(h_b0);
        d_b1.copy_from_host(h_b1);

        CombineKernelArgs<Ops> c_args{
            d_x.get(),
            kUseExpandedLayout ? nullptr : d_w.get(),
            d_meta.get(),
            d_psum.get(),
            typename Ops::Context{nvlink_bypass},
            d_comm.get(),
            d_ws.get(),
            0,
            kNumTokens,
        };
        void* c_ptrs[] = {&c_args};
        ASSERT_EQ(cudaLaunchCooperativeKernel(
                      reinterpret_cast<const void*>(combine_k), dim3(kNumSMs),
                      dim3(kNumWarps * 32), c_ptrs, combine_smem, 0),
                  cudaSuccess);
        if (run_epilogue) {
            CombineReduceEpilogueKernelArgs e_args{
                d_out.get(),
                d_out_w.get(),
                d_topk.get(),
                d_comm.get(),
                with_bias ? d_b0.get() : nullptr,
                with_bias ? d_b1.get() : nullptr,
                kNumTokens,
            };
            epilogue_k<<<kNumSMs, kNumWarps * 32, epilogue_smem>>>(e_args);
            ASSERT_EQ(cudaGetLastError(), cudaSuccess);
        }
        ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);

        if (run_epilogue) {
            const auto h_out = d_out.copy_to_host();
            const auto h_out_w = d_out_w.copy_to_host();
            for (int t = 0; t < kNumTokens; ++t) {
                for (int c = 0; c < kHidden; ++c) {
                    float exp = bf16_to_float(h_x[t * kH + c]);
                    if (with_bias) {
                        exp += bf16_to_float(h_b0[t * kH + c]) +
                               bf16_to_float(h_b1[t * kH + c]);
                    }
                    EXPECT_FLOAT_EQ(bf16_to_float(h_out[t * kH + c]),
                                    bf16_to_float(float_to_bf16(exp)));
                }
                for (int k = 0; k < kNumTopk; ++k) {
                    const float exp_w = h_topk[t * kNumTopk + k] >= 0
                                            ? h_w[t * kNumTopk + k]
                                            : 0.0f;
                    EXPECT_FLOAT_EQ(h_out_w[t * kNumTopk + k], exp_w);
                }
            }
        } else {
            auto h_comm = d_comm.copy_to_host();
            const auto host_recv = layout::BufferLayout<false>(
                comm_tok, 1, kNumMaxTokens, h_comm.data());
            for (int t = 0; t < kNumTokens; ++t) {
                const auto tok =
                    host_recv.get_rank_buffer(0).get_token_buffer(t);
                const auto* got =
                    static_cast<const nv_bfloat16*>(tok.get_base_ptr());
                for (int c = 0; c < kHidden; ++c) {
                    float exp = 0.0f;
                    if constexpr (kUseExpandedLayout) {
                        const int slots =
                            (t % 3 == 0) ? 1 : ((t % 3 == 1) ? 2 : 3);
                        for (int k = 0; k < slots; ++k) {
                            const int slot = h_meta[t * kMetaStride + 2 + k];
                            exp += bf16_to_float(h_x[slot * kH + c]);
                        }
                    } else {
                        exp = bf16_to_float(h_x[t * kH + c]);
                    }
                    EXPECT_FLOAT_EQ(bf16_to_float(got[c]),
                                    bf16_to_float(float_to_bf16(exp)));
                }
                if constexpr (!kUseExpandedLayout) {
                    for (int k = 0; k < kNumTopk; ++k) {
                        EXPECT_FLOAT_EQ(tok.get_topk_weights_ptr()[k],
                                        h_w[t * kNumTopk + k]);
                    }
                }
            }
        }
    }
}

template <int kHidden>
void run_epilogue_bias_and_topk_case(bool use_bias_0, bool use_bias_1,
                                     bool write_weights) {
    constexpr int kNumSMs = 2, kNumWarps = 4, kNumRanks = 4, kNumExperts = 16;
    constexpr int kExpertsPerRank = kNumExperts / kNumRanks, kNumTopk = 4;
    constexpr int kNumMaxTokens = 16, kNumTokens = 10;
    constexpr int kNumHiddenBytes = kHidden * 2;
    constexpr size_t kH = kHidden;

    const auto comm_tok =
        layout::TokenLayout(kNumHiddenBytes, 0, kNumTopk, false);
    const auto comm_buf =
        layout::BufferLayout<false>(comm_tok, kNumRanks, kNumMaxTokens);
    const auto out_tok = layout::TokenLayout(kNumHiddenBytes, 0, 0, false);
    const int smem_bytes = static_cast<int>(
        layout::BufferLayout<false>(out_tok, kNumWarps, 1).get_num_bytes());

    std::vector<uint8_t> h_recv(comm_buf.get_num_bytes(), 0);
    auto host_comm = layout::BufferLayout<false>(comm_tok, kNumRanks,
                                                 kNumMaxTokens, h_recv.data());
    for (int r = 0; r < kNumRanks; ++r) {
        for (int t = 0; t < kNumTokens; ++t) {
            auto tok = host_comm.get_rank_buffer(r).get_token_buffer(t);
            auto* dst = static_cast<nv_bfloat16*>(tok.get_base_ptr());
            for (int c = 0; c < kHidden; ++c) {
                dst[c] = float_to_bf16(0.25f *
                                       (((r * 13 + t * 5 + c * 3) % 23) - 11));
            }
            for (int k = 0; k < kNumTopk; ++k) {
                tok.get_topk_weights_ptr()[k] = 0.125f * (r * 10 + t + k + 1);
            }
        }
    }

    // Cover 1/2-rank (hadd bypass), duplicate-rank dedup, 3/4-rank, and -1.
    std::vector<topk_idx_t> h_topk(kNumTokens * kNumTopk, -1);
    for (int t = 0; t < kNumTokens; ++t) {
        if (t % 5 == 0) {
            h_topk[t * kNumTopk] = (t % kNumRanks) * kExpertsPerRank;
        } else if (t % 5 == 1) {
            h_topk[t * kNumTopk] = 1;
            h_topk[t * kNumTopk + 1] = 2 * kExpertsPerRank + 2;
        } else if (t % 5 == 2) {
            h_topk[t * kNumTopk] = kExpertsPerRank;
            h_topk[t * kNumTopk + 1] = kExpertsPerRank + 3;
            h_topk[t * kNumTopk + 2] = 3 * kExpertsPerRank + 1;
        } else if (t % 5 == 3) {
            for (int r = 0; r < kNumRanks; ++r)
                h_topk[t * kNumTopk + r] = r * kExpertsPerRank + r;
        } else {
            h_topk[t * kNumTopk] = 2;
            h_topk[t * kNumTopk + 2] = 2 * kExpertsPerRank;
            h_topk[t * kNumTopk + 3] = 3 * kExpertsPerRank + 2;
        }
    }

    std::vector<nv_bfloat16> h_b0(kNumTokens * kH), h_b1(kNumTokens * kH);
    for (int t = 0; t < kNumTokens; ++t) {
        for (int c = 0; c < kHidden; ++c) {
            h_b0[t * kH + c] = float_to_bf16(0.5f * ((t + c) % 7 - 3));
            h_b1[t * kH + c] = float_to_bf16(0.25f * ((2 * t + c) % 9 - 4));
        }
    }

    DeviceBuffer<uint8_t> d_recv(h_recv.size());
    DeviceBuffer<topk_idx_t> d_topk(h_topk.size());
    DeviceBuffer<nv_bfloat16> d_b0(h_b0.size()), d_b1(h_b1.size()),
        d_out(kNumTokens * kH);
    DeviceBuffer<float> d_out_w(kNumTokens * kNumTopk);
    d_recv.copy_from_host(h_recv);
    d_topk.copy_from_host(h_topk);
    d_b0.copy_from_host(h_b0);
    d_b1.copy_from_host(h_b1);
    d_out.zero();
    d_out_w.zero();

    CombineReduceEpilogueKernelArgs args{
        d_out.get(),
        write_weights ? d_out_w.get() : nullptr,
        d_topk.get(),
        d_recv.get(),
        use_bias_0 ? d_b0.get() : nullptr,
        use_bias_1 ? d_b1.get() : nullptr,
        kNumTokens,
    };
    auto kernel =
        combine_reduce_epilogue<false, true, 0, kNumWarps, 1, kNumRanks,
                                kHidden, kNumMaxTokens, kNumExperts, kNumTopk>;
    ASSERT_EQ(cudaFuncSetAttribute(reinterpret_cast<const void*>(kernel),
                                   cudaFuncAttributeMaxDynamicSharedMemorySize,
                                   smem_bytes),
              cudaSuccess);
    kernel<<<kNumSMs, kNumWarps * 32, smem_bytes>>>(args);
    ASSERT_EQ(cudaGetLastError(), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);

    const auto h_out = d_out.copy_to_host();
    const auto h_out_w = d_out_w.copy_to_host();
    for (int t = 0; t < kNumTokens; ++t) {
        std::set<int> ranks;
        for (int k = 0; k < kNumTopk; ++k) {
            if (h_topk[t * kNumTopk + k] >= 0) {
                ranks.insert(static_cast<int>(h_topk[t * kNumTopk + k]) /
                             kExpertsPerRank);
            }
        }
        for (int c = 0; c < kHidden; ++c) {
            float exp = 0.0f;
            if (use_bias_0) exp += bf16_to_float(h_b0[t * kH + c]);
            if (use_bias_1) exp += bf16_to_float(h_b1[t * kH + c]);
            for (int r : ranks) {
                const auto* src =
                    static_cast<const nv_bfloat16*>(host_comm.get_rank_buffer(r)
                                                        .get_token_buffer(t)
                                                        .get_base_ptr());
                exp += bf16_to_float(src[c]);
            }
            EXPECT_FLOAT_EQ(bf16_to_float(h_out[t * kH + c]),
                            bf16_to_float(float_to_bf16(exp)));
        }
        if (write_weights) {
            for (int k = 0; k < kNumTopk; ++k) {
                const topk_idx_t eid = h_topk[t * kNumTopk + k];
                const float exp_w =
                    eid >= 0 ? host_comm
                                   .get_rank_buffer(static_cast<int>(eid) /
                                                    kExpertsPerRank)
                                   .get_token_buffer(t)
                                   .get_topk_weights_ptr()[k]
                             : 0.0f;
                EXPECT_FLOAT_EQ(h_out_w[t * kNumTopk + k], exp_w);
            }
        }
    }
}

TEST_F(ElasticCombineSm80GpuTest, TmaStore1dWarpAlignedAndTailRemainder) {
    constexpr int kCanaryBytes = 64;
    constexpr uint8_t kCanary = 0xA5;
    struct Case {
        int num_bytes, offset;
        bool pre_sm90_only;
    };
    for (const Case& tc : std::vector<Case>{{2048, 0, false},
                                            {560, 0, false},
                                            {48, 0, false},
                                            {513, 0, true},
                                            {37, 0, true},
                                            {96, 1, true}}) {
        if (tc.pre_sm90_only && prop_.major >= 9) continue;
        const int total = kCanaryBytes * 2 + tc.offset + tc.num_bytes;
        std::vector<uint8_t> h_src(tc.num_bytes);
        for (int i = 0; i < tc.num_bytes; ++i) {
            h_src[i] = static_cast<uint8_t>((i * 37 + tc.num_bytes) & 0xFF);
        }
        DeviceBuffer<uint8_t> d_src(h_src.size()), d_dst(total);
        d_src.copy_from_host(h_src);
        d_dst.copy_from_host(std::vector<uint8_t>(total, kCanary));

        const int smem = ((tc.offset + tc.num_bytes + 31) / 32) * 32;
        tma_store_1d_warp_test_kernel<<<1, 32, smem>>>(
            d_dst.get() + kCanaryBytes + tc.offset, d_src.get(), tc.num_bytes,
            tc.offset);
        ASSERT_EQ(cudaGetLastError(), cudaSuccess);
        ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);

        const auto h_dst = d_dst.copy_to_host();
        for (int i = 0; i < total; ++i) {
            const uint8_t exp = (i >= kCanaryBytes + tc.offset &&
                                 i < kCanaryBytes + tc.offset + tc.num_bytes)
                                    ? h_src[i - kCanaryBytes - tc.offset]
                                    : kCanary;
            EXPECT_EQ(h_dst[i], exp);
        }
    }
}

TEST_F(ElasticCombineSm80GpuTest, CombineDirectWriteAndTailRemainder) {
    for (bool nvlink_bypass : {true, false}) {
        run_combine_pipeline_case<MockOps<false>, false, 1280, 4>(
            1, nvlink_bypass, false);
        run_combine_pipeline_case<MockOps<false>, true, 1280, 4>(
            1, nvlink_bypass, false);
        run_combine_pipeline_case<MockOps<false>, false, 4096, 8>(
            1, nvlink_bypass, false);
#ifndef USE_NCCL_DEVICE
        run_combine_pipeline_case<MockOps<true>, false, 1280, 4>(
            1, nvlink_bypass, false);
#endif
    }
}

TEST_F(ElasticCombineSm80GpuTest, CombineReduceEpilogueDirectWriteBiasAndTopk) {
    run_epilogue_bias_and_topk_case<768>(false, false, true);
    run_epilogue_bias_and_topk_case<1280>(true, false, true);
    run_epilogue_bias_and_topk_case<1280>(false, true, false);
    run_epilogue_bias_and_topk_case<4096>(true, true, true);
}

TEST_F(ElasticCombineSm80GpuTest, CombineAndEpilogueRepeatedIterations) {
    run_combine_pipeline_case<MockOps<false>, false, 1280, 4>(16, true, true);
#ifndef USE_NCCL_DEVICE
    run_combine_pipeline_case<MockOps<true>, false, 1280, 4>(8, true, true);
#endif
}

TEST_F(ElasticCombineSm80GpuTest, CombineAndEpilogueUnalignedBf16Slices) {
    if (prop_.major >= 9) {
        GTEST_SKIP() << "Unaligned BF16 fallback applies to < SM90";
    }
    using Ops = MockOps<false>;
    constexpr int kNumSMs = 2, kNumWarps = 4, kNumRanks = 1;
    constexpr int kNumMaxTokens = 16, kNumExperts = 8, kNumTopk = 4;
    constexpr int kHidden = 1280, kNumTokens = 9;
    constexpr int kNumHiddenBytes = kHidden * 2, kMetaStride = 2 + kNumTopk;
    constexpr size_t kH = kHidden;
    const nv_bfloat16 kCanary = float_to_bf16(7.5f);

    const auto comm_tok =
        layout::TokenLayout(kNumHiddenBytes, 0, kNumTopk, false);
    const auto recv_buf =
        layout::BufferLayout<false>(comm_tok, 1, kNumMaxTokens);
    const auto out_tok = layout::TokenLayout(kNumHiddenBytes, 0, 0, false);
    const int combine_smem = static_cast<int>(
        layout::BufferLayout<true>(comm_tok, kNumWarps, 1).get_num_bytes());
    const int epilogue_smem = static_cast<int>(
        layout::BufferLayout<false>(out_tok, kNumWarps, 1).get_num_bytes());

    std::vector<nv_bfloat16> h_x_padded(kNumTokens * kH + 2, kCanary);
    std::vector<nv_bfloat16> h_b0(kNumTokens * kH), h_b1(kNumTokens * kH);
    std::vector<float> h_w(kNumTokens * kNumTopk);
    std::vector<int> h_meta(kNumTokens * kMetaStride, -1);
    std::vector<topk_idx_t> h_topk(kNumTokens * kNumTopk, -1);
    for (int t = 0; t < kNumTokens; ++t) {
        h_meta[t * kMetaStride] = t;
        h_meta[t * kMetaStride + 1] = 0;
        h_topk[t * kNumTopk + 0] = t % kNumExperts;
        h_topk[t * kNumTopk + 1] = (t + 1) % kNumExperts;
        h_topk[t * kNumTopk + 3] = (t + 3) % kNumExperts;
        for (int c = 0; c < kHidden; ++c) {
            h_x_padded[1 + t * kH + c] =
                float_to_bf16(0.25f * (((t * 7 + c * 3) % 25) - 12));
            h_b0[t * kH + c] = float_to_bf16(0.5f * ((t + c) % 5 - 2));
            h_b1[t * kH + c] = float_to_bf16(0.25f * ((t + 2 * c) % 7 - 3));
        }
        for (int k = 0; k < kNumTopk; ++k) {
            h_w[t * kNumTopk + k] = 0.125f * (t * kNumTopk + k + 1);
        }
    }

    DeviceBuffer<nv_bfloat16> d_x(h_x_padded.size()), d_b0(h_b0.size()),
        d_b1(h_b1.size()), d_out(kNumTokens * kH + 2);
    DeviceBuffer<float> d_w(h_w.size()), d_out_w(h_w.size());
    DeviceBuffer<int> d_meta(h_meta.size()), d_psum(1);
    DeviceBuffer<topk_idx_t> d_topk(h_topk.size());
    DeviceBuffer<uint8_t> d_comm(recv_buf.get_num_bytes() * 2);
    DeviceBuffer<uint8_t> d_ws(layout::WorkspaceLayout::get_num_bytes());
    d_x.copy_from_host(h_x_padded);
    d_b0.copy_from_host(h_b0);
    d_b1.copy_from_host(h_b1);
    d_w.copy_from_host(h_w);
    d_meta.copy_from_host(h_meta);
    d_psum.copy_from_host({kNumTokens});
    d_topk.copy_from_host(h_topk);
    d_comm.zero();
    d_ws.zero();

    auto combine_k = combine<Ops, true, false, true, kNumSMs, kNumWarps,
                             kNumRanks, kHidden, kNumMaxTokens, kNumExperts,
                             kNumTopk, Ops::kNumQPs, kTestTimeoutCycles>;
    auto epilogue_k =
        combine_reduce_epilogue<false, true, 0, kNumWarps, 1, kNumRanks,
                                kHidden, kNumMaxTokens, kNumExperts, kNumTopk>;
    ASSERT_EQ(cudaFuncSetAttribute(reinterpret_cast<const void*>(combine_k),
                                   cudaFuncAttributeMaxDynamicSharedMemorySize,
                                   combine_smem),
              cudaSuccess);
    ASSERT_EQ(cudaFuncSetAttribute(reinterpret_cast<const void*>(epilogue_k),
                                   cudaFuncAttributeMaxDynamicSharedMemorySize,
                                   epilogue_smem),
              cudaSuccess);

    for (bool nvlink_bypass : {true, false}) {
        d_out.copy_from_host(
            std::vector<nv_bfloat16>(kNumTokens * kH + 2, kCanary));
        d_out_w.zero();

        // Offset x and combined_x by 1 BF16 element (2 bytes) to force
        // non-16-byte-aligned global addresses on both combine and epilogue.
        CombineKernelArgs<Ops> c_args{
            d_x.get() + 1,
            d_w.get(),
            d_meta.get(),
            d_psum.get(),
            Ops::Context{nvlink_bypass},
            d_comm.get(),
            d_ws.get(),
            0,
            kNumTokens,
        };
        void* c_ptrs[] = {&c_args};
        ASSERT_EQ(cudaLaunchCooperativeKernel(
                      reinterpret_cast<const void*>(combine_k), dim3(kNumSMs),
                      dim3(kNumWarps * 32), c_ptrs, combine_smem, 0),
                  cudaSuccess);

        CombineReduceEpilogueKernelArgs e_args{
            d_out.get() + 1, d_out_w.get(), d_topk.get(), d_comm.get(),
            d_b0.get(),      d_b1.get(),    kNumTokens,
        };
        epilogue_k<<<kNumSMs, kNumWarps * 32, epilogue_smem>>>(e_args);
        ASSERT_EQ(cudaGetLastError(), cudaSuccess);
        ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);

        const auto h_out = d_out.copy_to_host();
        const auto h_out_w = d_out_w.copy_to_host();
        EXPECT_FLOAT_EQ(bf16_to_float(h_out.front()), bf16_to_float(kCanary));
        EXPECT_FLOAT_EQ(bf16_to_float(h_out.back()), bf16_to_float(kCanary));
        for (int t = 0; t < kNumTokens; ++t) {
            for (int c = 0; c < kHidden; ++c) {
                const float exp = bf16_to_float(h_x_padded[1 + t * kH + c]) +
                                  bf16_to_float(h_b0[t * kH + c]) +
                                  bf16_to_float(h_b1[t * kH + c]);
                EXPECT_FLOAT_EQ(bf16_to_float(h_out[1 + t * kH + c]),
                                bf16_to_float(float_to_bf16(exp)))
                    << "nvlink_bypass=" << nvlink_bypass << " t=" << t
                    << " c=" << c;
            }
            for (int k = 0; k < kNumTopk; ++k) {
                const float exp_w = h_topk[t * kNumTopk + k] >= 0
                                        ? h_w[t * kNumTopk + k]
                                        : 0.0f;
                EXPECT_FLOAT_EQ(h_out_w[t * kNumTopk + k], exp_w);
            }
        }
    }
}

}  // namespace
}  // namespace mooncake::elastic
