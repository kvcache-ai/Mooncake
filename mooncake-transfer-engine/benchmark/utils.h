// Copyright 2025 KVCache.AI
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

#ifndef XFER_UTILS_H
#define XFER_UTILS_H

#include "split_output.h"

#include <string>
#include <unordered_map>
#include <cmath>
#include <sstream>
#include <iomanip>
#include <glog/logging.h>
#include <vector>
#include <functional>
#include <algorithm>
#include <numeric>
#include <stdexcept>
#include <chrono>
#include <limits>
#include <random>

#include "tent/common/utils/os.h"
#include "tent/common/utils/random.h"

#if defined(USE_CUDA)
#include <cuda_runtime.h>
#elif defined(USE_SUNRISE)
#include "cuda_alike.h"
#endif

#ifdef USE_HIP
#include <hip/hip_runtime.h>
#endif

#ifdef USE_MLU
#include <cnrt.h>
#endif

#define CHECK_FAIL(call)                                        \
    do {                                                        \
        auto status_ = call;                                    \
        if (!status_.ok()) {                                    \
            LOG(INFO) << "Found error: " << status_.ToString(); \
            exit(EXIT_FAILURE);                                 \
        }                                                       \
    } while (0)

namespace mooncake {
namespace tent {
// Selection logic behind XferBenchConfig::resolveDramNumaNodes(), with the
// libnuma queries passed in so tests can model sparse or memory-less nodes.
// `usable(n)` reports whether node n is allowed for this process and has
// memory.
bool selectDramNumaNodes(int local_numa_id, bool numa_ok, int max_node,
                         const std::function<bool(int)>& usable,
                         std::vector<int>& nodes, std::string& error);

struct XferBenchConfig {
    static void loadFromFlags();
    static bool validateLocalNuma(std::string& error);
    // NUMA nodes to place DRAM buffers on, in ascending order. With
    // --local_numa_id=-1: every node this process may allocate from that has
    // memory (Grace exposes memory-less GPU nodes, and node IDs can be
    // sparse), or node 0 when libnuma is unavailable. Otherwise exactly
    // --local_numa_id. Returns false and sets `error` when nothing qualifies.
    static bool resolveDramNumaNodes(std::vector<int>& nodes,
                                     std::string& error);

    static std::string seg_name;
    static std::string seg_type;
    // Comma-separated segment types for mixed DRAM+VRAM runs, e.g.
    // "dram,vram". Empty falls back to --seg_type (single type).
    static std::string seg_type_mix;
    static std::string target_seg_name;
    static std::string op_type;
    static bool check_consistency;

    static size_t total_buffer_size;
    static size_t start_block_size;
    static size_t max_block_size;
    static size_t start_batch_size;
    static size_t max_batch_size;
    static int duration;
    static int warmup_ms;
    static bool cold_path;
    static int cold_connected_targets;
    static uint64_t cold_start_at_ms;
    static int max_num_threads;
    static int start_num_threads;
    static size_t target_offset;
    static size_t target_range_size;
    static std::string target_access;
    static size_t target_window_size;
    static std::string addr_layout;
    static std::string write_layout;
    static std::string qos_classes;
    static std::string qos_classes_json;
    static std::string workload_classes_json;
    static double qos_link_capacity_gbps;
    static std::string qos_output_jsonl;
    static std::string result_output_jsonl;
    static std::string split_output_jsonl;
    static uint64_t request_interval_us;
    static uint64_t deadline_us;
    static int deadline_tight_threads;
    static bool deadline_bw_arbitration;

    static std::string metadata_type;
    static std::string metadata_url_list;
    static int rpc_server_port;
    static std::string xport_type;
    static std::string backend;
    static bool use_hugepage;
    static size_t hugepage_size;
    static std::string hugetlbfs_path;
    static bool notifi;
    static std::string tent_transport_hint;
    static std::string tent_intent_type;

    static int local_gpu_id;
    // TENT DRAM allocation: -1 retains all configured nodes, >=0 selects one.
    static int local_numa_id;
    static int target_gpu_id;
};

struct WriteRange {
    uint64_t source_offset;
    uint64_t target_offset;
    uint64_t length;
};

struct WriteLayout {
    std::vector<WriteRange> ranges;
    uint64_t source_span = 0;
    uint64_t target_span = 0;
    uint64_t payload_bytes = 0;
};

// Non-owning view for one submission. Parallel builders use the original
// batch index even when the engine asks for a subrange.
struct BatchLayout {
    const uint64_t* offsets = nullptr;
    const WriteRange* ranges = nullptr;

    WriteRange at(size_t i, uint64_t block_size) const {
        if (ranges) return ranges[i];
        const uint64_t offset = offsets ? offsets[i] : block_size * i;
        return {offset, offset, block_size};
    }
};

struct XferMetricStats {
   public:
    double min() const {
        if (samples.empty()) return 0.0;
        return *std::min_element(samples.begin(), samples.end());
    }

    double max() const {
        if (samples.empty()) return 0.0;
        return *std::max_element(samples.begin(), samples.end());
    }

    double avg() const {
        if (samples.empty()) return 0.0;
        double sum = std::accumulate(samples.begin(), samples.end(), 0.0);
        return sum / samples.size();
    }

    double p90() const { return percentile(90.0); }

    double p95() const { return percentile(95.0); }

    double p99() const { return percentile(99.0); }

    double p999() const { return percentile(99.9); }

    double percentile(double p) const;

    double fractionAtOrBelow(double threshold) const {
        if (samples.empty()) return 0.0;
        const auto count = std::count_if(
            samples.begin(), samples.end(),
            [threshold](double value) { return value <= threshold; });
        return static_cast<double>(count) / samples.size();
    }

    void add(double value) {
        samples.push_back(value);
        sorted_valid = false;
    }

    void add(const std::vector<double>& values) {
        samples.insert(samples.end(), values.begin(), values.end());
        sorted_valid = false;
    }

    void clear() {
        samples.clear();
        sorted_samples.clear();
        sorted_valid = false;
    }

    size_t count() const { return samples.size(); }

    const std::vector<double>& values() const { return samples; }

   private:
    const std::vector<double>& sortedSamples() const;

   private:
    std::vector<double> samples;
    // Sorted copy of samples, built on the first percentile() call and
    // invalidated by every mutator. Not synchronized: stats are filled under
    // the caller's mutex and only read from a single thread afterwards.
    mutable std::vector<double> sorted_samples;
    mutable bool sorted_valid = false;
};

struct XferBenchStats {
    XferMetricStats total_duration;
    XferMetricStats transfer_duration;
    XferMetricStats instant_bandwidth;
};

class XferBenchTimer {
   public:
    XferBenchTimer() : start_ts_(getCurrentTimeNs()) {}

    void reset() { start_ts_ = getCurrentTimeNs(); }

    uint64_t lap_ns(bool reset = true) {
        auto now_ts = getCurrentTimeNs();
        auto duration = now_ts - start_ts_;
        if (reset) start_ts_ = now_ts;
        return duration;
    }

    uint64_t lap_us(bool reset = true) {
        return lap_ns(reset) / kNanosecondsPerMicrosecond;
    }

   private:
    inline uint64_t getCurrentTimeNs() {
        auto ret = std::chrono::steady_clock::now().time_since_epoch();
        return std::chrono::duration_cast<std::chrono::nanoseconds>(ret)
            .count();
    }

    uint64_t start_ts_;
};

void recordColdPhase(const std::string& name, double us);
void recordColdPhaseNs(const std::string& name, uint64_t ns);
void recordColdCount(const std::string& name, uint64_t count);
void clearColdPhases();
std::string coldPhaseLine(const std::string& role);

void printStatsHeader();

void printStats(size_t block_size, size_t batch_size,
                const XferBenchStats& stats, int num_threads,
                uint64_t layout_payload = 0);

void printDeadlineGroupStats(const char* group, size_t block_size,
                             size_t batch_size, const XferBenchStats& stats,
                             int num_threads, uint64_t deadline_us);

std::vector<std::string> splitCommaSeparated(const std::string& value);

uint8_t stableDataSeed(uint64_t target_addr);

static inline uint64_t checkedMul(uint64_t lhs, uint64_t rhs,
                                  const char* label) {
    if (rhs != 0 && lhs > std::numeric_limits<uint64_t>::max() / rhs) {
        LOG(FATAL) << label << " overflows uint64_t: " << lhs << " * " << rhs;
    }
    return lhs * rhs;
}

static inline uint64_t checkedAdd(uint64_t lhs, uint64_t rhs,
                                  const char* label) {
    if (lhs > std::numeric_limits<uint64_t>::max() - rhs) {
        LOG(FATAL) << label << " overflows uint64_t: " << lhs << " + " << rhs;
    }
    return lhs + rhs;
}

static inline bool rangeContains(uint64_t offset, uint64_t bytes,
                                 uint64_t limit) {
    return offset <= limit && bytes <= limit - offset;
}

#if defined(USE_CUDA) || defined(USE_SUNRISE)
static inline bool isCudaMemory(void* ptr) {
    cudaPointerAttributes attr;
    auto ret = cudaPointerGetAttributes(&attr, ptr);
    return ret == cudaSuccess && attr.type == cudaMemoryTypeDevice;
}

// cudaMemset/cudaMemcpy on another GPU's memory fail with "invalid argument"
// unless that GPU is current, and bench threads may touch any GPU.
static inline void useCudaDeviceOf(void* ptr) {
    cudaPointerAttributes attr;
    if (cudaPointerGetAttributes(&attr, ptr) == cudaSuccess)
        cudaSetDevice(attr.device);
}
#endif

#ifdef USE_HIP
static inline bool isHipMemory(void* ptr) {
    hipPointerAttribute_t attr;
    auto ret = hipPointerGetAttributes(&attr, ptr);
    return ret == hipSuccess && attr.type == hipMemoryTypeDevice;
}
#endif

#ifdef USE_MLU
static inline bool isMluMemory(void* ptr) {
    cnrtPointerAttributes_t attr{};
    return cnrtPointerGetAttributes(&attr, ptr) == cnrtSuccess &&
           attr.type == cnrtMemTypeDevice;
}
#endif

#ifdef USE_MLU
static inline void copyMluData(void* host, void* device, size_t length,
                               bool to_device) {
    cnrtPointerAttributes_t attr{};
    auto err = cnrtPointerGetAttributes(&attr, device);
    LOG_ASSERT(err == cnrtSuccess)
        << "cnrtPointerGetAttributes failed: " << cnrtGetErrorStr(err);
    int previous_device = 0;
    err = cnrtGetDevice(&previous_device);
    LOG_ASSERT(err == cnrtSuccess)
        << "cnrtGetDevice failed: " << cnrtGetErrorStr(err);
    err = cnrtSetDevice(attr.device);
    LOG_ASSERT(err == cnrtSuccess)
        << "cnrtSetDevice failed: " << cnrtGetErrorStr(err);
    err = cnrtMemcpy(to_device ? device : host, to_device ? host : device,
                     length, cnrtMemcpyNoDirection);
    auto restore = cnrtSetDevice(previous_device);
    LOG_ASSERT(err == cnrtSuccess)
        << "cnrtMemcpy failed: " << cnrtGetErrorStr(err);
    LOG_ASSERT(restore == cnrtSuccess)
        << "cnrtSetDevice failed: " << cnrtGetErrorStr(restore);
}
#endif

#ifdef USE_XPU
// Defined in utils.cpp: tent/runtime/platform.h must stay out of this header
// because tent/common/types.h #defines LOCAL_SEGMENT_ID, which breaks the
// classic transfer engine headers included alongside it.
bool isXpuMemory(void* ptr);
void copyXpuData(void* dst, void* src, size_t length);
#endif

static inline void fillData(void* addr, size_t length, uint8_t seed) {
#ifdef USE_XPU
    if (isXpuMemory(addr)) {
        std::vector<uint8_t> data(length);
        fillData(data.data(), length, seed);
        copyXpuData(addr, data.data(), length);
        return;
    }
#endif
#ifdef USE_MLU
    if (isMluMemory(addr)) {
        std::vector<uint8_t> data(length);
        fillData(data.data(), length, seed);
        copyMluData(data.data(), addr, length, true);
        return;
    }
#endif
#if defined(USE_CUDA)
    if (isCudaMemory(addr)) {
        useCudaDeviceOf(addr);
        auto err = cudaMemset(addr, seed, length);
        LOG_ASSERT(err == cudaSuccess)
            << "cudaMemset failed: " << cudaGetErrorString(err);
        return;
    }
#elif defined(USE_SUNRISE)
    if (isCudaMemory(addr)) {
        auto err = cudaMemset(addr, seed, length);
        LOG_ASSERT(err == cudaSuccess)
            << "cudaMemset failed: " << cudaGetErrorString(err);
        return;
    }
#endif
#ifdef USE_HIP
    if (isHipMemory(addr)) {
        auto err = hipMemset(addr, seed, length);
        LOG_ASSERT(err == hipSuccess)
            << "hipMemset failed: " << hipGetErrorString(err);
        return;
    }
#endif
    if (XferBenchConfig::xport_type != "hp_tcp" ||
        !XferBenchConfig::check_consistency) {
        memset(addr, seed, length);
        return;
    }
    // A constant byte pattern cannot detect reordered or duplicated slices.
    std::mt19937 data(seed);
    auto* bytes = static_cast<uint8_t*>(addr);
    for (size_t i = 0; i < length; ++i) {
        bytes[i] = static_cast<uint8_t>(data());
    }
}

static inline uint8_t fillData(void* addr, size_t length) {
    uint8_t seed = (uint8_t)SimpleRandom::Get().next(256);
    fillData(addr, length, seed);
    return seed;
}

// Device memset can return before the fill is visible to RDMA. Wait once
// after filling the entire layout, outside the transfer timer.
static inline void syncDeviceFill(void* addr) {
#if defined(USE_CUDA) || defined(USE_SUNRISE)
    if (isCudaMemory(addr)) {
#ifdef USE_CUDA
        useCudaDeviceOf(addr);
#endif
        auto err = cudaStreamSynchronize(nullptr);
        LOG_ASSERT(err == cudaSuccess)
            << "cudaStreamSynchronize failed: " << cudaGetErrorString(err);
        return;
    }
#endif
#ifdef USE_HIP
    if (isHipMemory(addr)) {
        auto err = hipStreamSynchronize(nullptr);
        LOG_ASSERT(err == hipSuccess)
            << "hipStreamSynchronize failed: " << hipGetErrorString(err);
    }
#endif
}

// The first byte fixes the value. Checking every adjacent pair then
// validates the entire run without building a second full-size buffer.
static inline void verifyUniformData(const void* addr, size_t length,
                                     uint8_t seed) {
    if (length == 0) return;
    const auto* bytes = static_cast<const uint8_t*>(addr);
    if (bytes[0] != seed ||
        (length > 1 && memcmp(bytes, bytes + 1, length - 1))) {
        LOG(FATAL) << "Inconsistent data detected";
    }
}

static inline void verifyData(void* addr, size_t length, uint8_t seed) {
#ifdef USE_XPU
    if (isXpuMemory(addr)) {
        std::vector<uint8_t> ref_data(length, seed);
        fillData(ref_data.data(), length, seed);
        std::vector<uint8_t> act_data(length);
        copyXpuData(act_data.data(), addr, length);
        if (memcmp(act_data.data(), ref_data.data(), length)) {
            LOG(FATAL) << "Inconsistent data detected";
        }
        return;
    }
#endif
#ifdef USE_MLU
    if (isMluMemory(addr)) {
        std::vector<uint8_t> ref_data(length, seed);
        fillData(ref_data.data(), length, seed);
        std::vector<uint8_t> act_data(length);
        copyMluData(act_data.data(), addr, length, false);
        if (memcmp(act_data.data(), ref_data.data(), length)) {
            LOG(FATAL) << "Inconsistent data detected";
        }
        return;
    }
#endif
#if defined(USE_CUDA)
    if (isCudaMemory(addr)) {
        useCudaDeviceOf(addr);
        std::vector<uint8_t> act_data(length);
        auto err = cudaMemcpy(act_data.data(), addr, length, cudaMemcpyDefault);
        LOG_ASSERT(err == cudaSuccess)
            << "cudaMemcpy failed: " << cudaGetErrorString(err);
        verifyUniformData(act_data.data(), length, seed);
        return;
    }
#elif defined(USE_SUNRISE)
    if (isCudaMemory(addr)) {
        std::vector<uint8_t> act_data(length);
        auto err =
            cudaMemcpy(act_data.data(), addr, length, cudaMemcpyDeviceToHost);
        LOG_ASSERT(err == cudaSuccess)
            << "cudaMemcpy failed: " << cudaGetErrorString(err);
        verifyUniformData(act_data.data(), length, seed);
        return;
    }
#endif
#ifdef USE_HIP
    if (isHipMemory(addr)) {
        std::vector<uint8_t> act_data(length);
        auto err = hipMemcpy(act_data.data(), addr, length, hipMemcpyDefault);
        LOG_ASSERT(err == hipSuccess)
            << "hipMemcpy failed: " << hipGetErrorString(err);
        verifyUniformData(act_data.data(), length, seed);
        return;
    }
#endif
    if (XferBenchConfig::xport_type != "hp_tcp" ||
        !XferBenchConfig::check_consistency) {
        verifyUniformData(addr, length, seed);
        return;
    }
    std::vector<uint8_t> ref_data(length);
    fillData(ref_data.data(), length, seed);
    if (memcmp(addr, ref_data.data(), length)) {
        LOG(FATAL) << "Inconsistent data detected";
    }
}

enum OpCode { READ, WRITE };

}  // namespace tent
}  // namespace mooncake

#endif  // XFER_UTILS_H
