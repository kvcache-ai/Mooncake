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

#include "ubdma_copy.h"

#include <acl/acl.h>
#include <dlfcn.h>
#include <glog/logging.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <deque>
#include <limits>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

#include "ascend_device_index.h"

namespace mooncake {
namespace {

// -----------------------------------------------------------------------------
// 1. Constants & HAL Driver ABI
// -----------------------------------------------------------------------------

constexpr const char* kLibAscendHalSo = "libascend_hal.so";
constexpr const char* kLibRuntimeSo = "libruntime.so";

constexpr uint32_t kStreamFlags = ACL_STREAM_FAST_LAUNCH | ACL_STREAM_FAST_SYNC;
constexpr uint32_t kUbDmaWqeSize = 64U;
constexpr uint32_t kUbDmaWqeCqeBit = 1U << 21U;
constexpr uint32_t kUbDmaPreferredJettyDepth = 32768U;
constexpr uint32_t kUbDmaFallbackJettyDepth = 2048U;
constexpr size_t kInitialStagingWqes = 4096U;
constexpr size_t kShardCount = 8U;
constexpr size_t kMinOpsForUbDma = 4U;
constexpr size_t kMinOpsForParallel = 48U;
constexpr size_t kMinOpsPerShard = 32U;
constexpr size_t kUbDmaMaxBatchConvert = 512U;
constexpr uint64_t kCqDrainInterval = 64U;
constexpr int64_t kFastPollMinNs = 500;
constexpr int64_t kSlowPollMinNs = 2000;
constexpr int64_t kFastPollWindowNs = 100000;
constexpr size_t kFullPrecheckMaxOps = 64U;

constexpr int32_t kDrvErrorNone = 0;
constexpr int32_t kDrvErrorUninit = 9;
constexpr int32_t kDrvErrorWaitTimeout = 16;
constexpr int32_t kDrvErrorNotSupport = 0xFFFE;
constexpr uint32_t kDvMemUserMalloc = 0x80U;

constexpr int32_t kHalModuleTypeSystem = 0;        // MODULE_TYPE_SYSTEM
constexpr int32_t kHalInfoTypeHdConnectType = 40;  // INFO_TYPE_HD_CONNECT_TYPE
constexpr int64_t kHalHostDeviceConnectTypeUb =
    2;  // HOST_DEVICE_CONNECT_TYPE_UB

constexpr uint32_t kDrvNormalType = 0U;
constexpr uint32_t kDrvLogicType = 2U;
constexpr uint32_t kDrvSqcqPropSqHead = 1U;
constexpr uint32_t kDrvSqcqPropSqCqeStatus = 4U;
constexpr uint32_t kDrvSqcqPropSqDepth = 7U;

constexpr uint32_t kDrvAsyncDmaTypeBatch = 3U;
constexpr uint32_t kDrvAsyncDmaJettyTypeNormal = 1U;
constexpr uint32_t kDrvAsyncDmaJettyPiModeRelatively = 1U;
constexpr uint32_t kTrsAsyncJettyHostDevice = 0U;

constexpr uint8_t kStarsSqeTypeUbDma = 9U;
constexpr uint8_t kStarsSqeTypeAsyncDma = 10U;
constexpr uint8_t kA5DefaultCredit = 253U;
constexpr uint32_t kCqeReportBatch = 32U;
constexpr uint8_t kCqeErrorMask = 0x3FU;
constexpr uint32_t kUbDmaCqeStatusMask = 0xFFU;

struct HalDvAttribute {
    uint32_t memType;
    uint32_t resv1;
    uint32_t resv2;
    uint32_t devId;
    uint32_t pageSize;
    uint32_t resv[8];
};

struct HalAsyncJettyHandle {
    char handle[48];
    uint32_t rsv[8];
};

struct HalAsyncDmaJettyCreateIn {
    uint32_t jettyType;
    uint32_t piMode;
    uint32_t dir;
    uint32_t depth;
    uint32_t rsv[16];
};

struct HalAsyncDmaJettyCreateOut {
    HalAsyncJettyHandle* jettyHandle;
    uint32_t rsv[16];
};

struct HalAsyncJettyDestroyPara {
    HalAsyncJettyHandle* jettyHandle;
    uint32_t rsv[16];
};

struct HalAsyncDmaJettyQueryIn {
    HalAsyncJettyHandle* jettyHandle;
    uint32_t rsv[16];
};

struct HalAsyncDmaJettyQueryOut {
    uint32_t dieId;
    uint32_t funcId;
    uint32_t jettyId;
    uint32_t rsv[16];
};

struct HalDrvBatchWqeInputPara {
    uint64_t* dst;
    uint64_t* src;
    uint64_t* len;
    uint64_t count;
};

struct HalAsyncDmaWqeInputPara {
    uint32_t wqeType;
    uint8_t* wqeBuffer;
    uint64_t wqeBufferLen;
    union {
        HalDrvBatchWqeInputPara batch;
        uint64_t union_pad[7];
    };
    uint32_t rsv[16];
};

struct HalAsyncDmaWqeOutputPara {
    uint32_t wqeCnt;
    uint64_t fixedCnt;
    uint64_t fixedSize;
    uint32_t rsv[16];
};

struct HalAsyncDmaJettyFillInfo {
    HalAsyncJettyHandle* jettyHandle;
    uint64_t offset;
    uint8_t* srcWqe;
    uint64_t size;
    uint32_t rsv[16];
};

struct HalSqCqQueryInfo {
    uint32_t type;
    uint32_t tsId;
    uint32_t sqId;
    uint32_t cqId;
    uint32_t prop;
    uint32_t value[8];
};

struct HalTaskSendInfo {
    uint32_t type;
    uint32_t tsId;
    uint32_t sqId;
    int32_t timeout;
    uint8_t* sqe_addr;
    uint32_t sqe_num;
    uint32_t pos;
    uint32_t res[8];
};

struct HalReportRecvInfo {
    uint32_t type;
    uint32_t tsId;
    uint32_t cqId;
    int32_t timeout;
    uint8_t* cqe_addr;
    uint32_t cqe_num;
    uint32_t report_cqe_num;
    uint32_t stream_id;
    uint32_t task_id;
    uint32_t res[8];
};

struct HalLogicCqReport {
    uint16_t streamId;
    uint16_t taskId;
    uint32_t errorCode;
    uint8_t errorType;
    uint8_t sqeType;
    uint16_t sqId;
    uint16_t sqHead;
    uint16_t matchFlag : 1;
    uint16_t flags : 15;
    uint64_t timeStamp;
    uint8_t rsv[8];
};
static_assert(sizeof(HalLogicCqReport) == 32, "HalLogicCqReport size mismatch");

struct alignas(64) StarsSqe {
    uint32_t words[16]{};
};
static_assert(sizeof(StarsSqe) == 64, "StarsSqe size mismatch");

struct HalUbDmaOps {
    int32_t (*jetty_create)(uint32_t, HalAsyncDmaJettyCreateIn*,
                            HalAsyncDmaJettyCreateOut*) = nullptr;
    int32_t (*jetty_destroy)(uint32_t, HalAsyncJettyDestroyPara*) = nullptr;
    int32_t (*jetty_query)(uint32_t, HalAsyncDmaJettyQueryIn*,
                           HalAsyncDmaJettyQueryOut*) = nullptr;
    int32_t (*wqe_convert)(uint32_t, HalAsyncDmaWqeInputPara*,
                           HalAsyncDmaWqeOutputPara*) = nullptr;
    int32_t (*jetty_wqe_fill)(uint32_t, HalAsyncDmaJettyFillInfo*) = nullptr;
    int32_t (*sqcq_query)(uint32_t, HalSqCqQueryInfo*) = nullptr;
    int32_t (*sq_task_send)(uint32_t, HalTaskSendInfo*) = nullptr;
    int32_t (*cq_report_recv)(uint32_t, HalReportRecvInfo*) = nullptr;
    int32_t (*mem_get_attr)(uint64_t, HalDvAttribute*) = nullptr;
    int32_t (*get_device_info)(uint32_t, int32_t, int32_t, int64_t*) = nullptr;

    int32_t (*rt_stream_get_sqid)(void*, uint32_t*) = nullptr;
    int32_t (*rt_stream_get_cqid)(void*, uint32_t*, uint32_t*) = nullptr;
};

struct HalLoader {
    std::mutex mu;
    void* hal_so = nullptr;
    void* rt_so = nullptr;
    bool probed = false;
    HalUbDmaOps ops{};
};

HalLoader& GetHalLoader() {
    // Intentionally leaked so teardown during static destruction never locks a
    // destroyed mutex or calls into unloaded shared objects.
    static auto* loader = new HalLoader();
    return *loader;
}

template <typename Fn>
Fn LoadSym(void* handle, const char* name) {
    void* sym = dlsym(RTLD_DEFAULT, name);
    (void)dlerror();
    if (sym == nullptr && handle != nullptr) {
        sym = dlsym(handle, name);
        (void)dlerror();
    }
    return reinterpret_cast<Fn>(sym);
}

const HalUbDmaOps* ResolveHalUbDmaOps() {
    HalLoader& ldr = GetHalLoader();
    std::lock_guard<std::mutex> lock(ldr.mu);
    if (!ldr.probed) {
        ldr.probed = true;
        ldr.hal_so = dlopen(kLibAscendHalSo, RTLD_NOW | RTLD_LOCAL);
        if (ldr.hal_so == nullptr) {
            (void)dlerror();
        }
        ldr.rt_so = dlopen(kLibRuntimeSo, RTLD_LAZY | RTLD_NOLOAD);
        if (ldr.rt_so == nullptr) {
            ldr.rt_so = dlopen(kLibRuntimeSo, RTLD_NOW | RTLD_LOCAL);
            if (ldr.rt_so == nullptr) {
                (void)dlerror();
            }
        }
        ldr.ops.jetty_create = LoadSym<decltype(ldr.ops.jetty_create)>(
            ldr.hal_so, "halAsyncDmaJettyCreate");
        ldr.ops.jetty_destroy = LoadSym<decltype(ldr.ops.jetty_destroy)>(
            ldr.hal_so, "halAsyncDmaJettyDestroy");
        ldr.ops.jetty_query = LoadSym<decltype(ldr.ops.jetty_query)>(
            ldr.hal_so, "halAsyncDmaJettyQuery");
        ldr.ops.wqe_convert = LoadSym<decltype(ldr.ops.wqe_convert)>(
            ldr.hal_so, "halAsyncDmaWqeConvert");
        ldr.ops.jetty_wqe_fill = LoadSym<decltype(ldr.ops.jetty_wqe_fill)>(
            ldr.hal_so, "halAsyncDmaJettyWqeFill");
        ldr.ops.sqcq_query =
            LoadSym<decltype(ldr.ops.sqcq_query)>(ldr.hal_so, "halSqCqQuery");
        ldr.ops.sq_task_send = LoadSym<decltype(ldr.ops.sq_task_send)>(
            ldr.hal_so, "halSqTaskSend");
        ldr.ops.cq_report_recv = LoadSym<decltype(ldr.ops.cq_report_recv)>(
            ldr.hal_so, "halCqReportRecv");
        ldr.ops.mem_get_attr = LoadSym<decltype(ldr.ops.mem_get_attr)>(
            ldr.hal_so, "drvMemGetAttribute");
        ldr.ops.get_device_info = LoadSym<decltype(ldr.ops.get_device_info)>(
            ldr.hal_so, "halGetDeviceInfo");

        ldr.ops.rt_stream_get_sqid =
            LoadSym<decltype(ldr.ops.rt_stream_get_sqid)>(ldr.rt_so,
                                                          "rtStreamGetSqid");
        ldr.ops.rt_stream_get_cqid =
            LoadSym<decltype(ldr.ops.rt_stream_get_cqid)>(ldr.rt_so,
                                                          "rtStreamGetCqid");
    }
    return &ldr.ops;
}

bool HasAllUbDmaOps(const HalUbDmaOps* ops) {
    return ops != nullptr && ops->jetty_create != nullptr &&
           ops->jetty_destroy != nullptr && ops->jetty_query != nullptr &&
           ops->wqe_convert != nullptr && ops->jetty_wqe_fill != nullptr &&
           ops->sqcq_query != nullptr && ops->sq_task_send != nullptr &&
           ops->cq_report_recv != nullptr && ops->get_device_info != nullptr &&
           ops->rt_stream_get_sqid != nullptr &&
           ops->rt_stream_get_cqid != nullptr;
}

int64_t SteadyNowNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

// -----------------------------------------------------------------------------
// 2. Host Memory Precheck
// -----------------------------------------------------------------------------

// Checks whether the host endpoint pages in ops[begin..end) are driver-visible
// (not DV_MEM_USER_MALLOC / uninitialized). Deduplicates consecutive pages when
// ops are host-VA sorted.
bool PrecheckHostRange(const HalUbDmaOps* hal, int32_t hal_device_id,
                       bool is_h2d, const std::vector<UbDmaCopyOp>& ops,
                       size_t begin, size_t end) {
    if (hal->mem_get_attr == nullptr || begin >= end) {
        return true;
    }
    uint64_t checked_base = 0U;
    uint64_t checked_end = 0U;
    auto check_addr = [&](uint64_t addr) -> bool {
        if (addr >= checked_base && addr < checked_end) {
            return true;
        }
        HalDvAttribute attr{};
        const int32_t ret = hal->mem_get_attr(addr, &attr);
        if ((ret == kDrvErrorNone && attr.memType == kDvMemUserMalloc) ||
            ret == kDrvErrorUninit) {
            LOG_FIRST_N(WARNING, 3)
                << "[UbDma] Unregistered host mem (DV_MEM_USER_MALLOC) "
                   "logic_dev="
                << hal_device_id << " va=0x" << std::hex << addr << std::dec
                << "; falling back to ACL stream copy";
            return false;
        }
        uint64_t page_sz = 4096ULL;
        if (ret == kDrvErrorNone && attr.pageSize >= 4096U &&
            attr.pageSize <= 2097152U &&
            (attr.pageSize & (attr.pageSize - 1U)) == 0U) {
            page_sz = attr.pageSize;
        }
        const uint64_t page_base = addr & ~(page_sz - 1ULL);
        const uint64_t page_end =
            (page_base <= std::numeric_limits<uint64_t>::max() - page_sz)
                ? (page_base + page_sz)
                : std::numeric_limits<uint64_t>::max();
        if (ret == kDrvErrorNone && page_base == checked_end) {
            checked_end = page_end;
        } else {
            checked_base = page_base;
            checked_end = page_end;
        }
        return true;
    };

    for (size_t i = begin; i < end; ++i) {
        const auto& op = ops[i];
        if (op.len == 0U) {
            continue;
        }
        const uint64_t h = is_h2d ? op.src : op.dst;
        if (op.len > std::numeric_limits<uint64_t>::max() - h) {
            return false;
        }
        const uint64_t h_end = h + op.len - 1U;
        if (!check_addr(h) || !check_addr(h_end)) {
            return false;
        }
    }
    return true;
}

// -----------------------------------------------------------------------------
// 3. UbDmaSlot: Per-Shard Jetty + Private ACL Stream SQ Channel
// -----------------------------------------------------------------------------

struct ShardRange {
    size_t begin = 0U;
    size_t end = 0U;
};

struct ShardRound1State {
    uint8_t* staging_buf = nullptr;
    uint32_t round_wqes = 0U;
    size_t next_pos = 0U;
    uint64_t partial_offset = 0U;
};

struct UbDmaSlot {
    aclrtStream hal_stream = nullptr;
    uint32_t stream_id = 0U;
    uint32_t sq_id = 0U;
    uint32_t cq_id = 0U;
    uint32_t logic_cq_id = 0U;
    uint32_t sq_depth = 2048U;
    uint32_t sq_head = 0U;
    uint32_t sq_tail = 0U;
    uint64_t submitted_seq = 0U;
    uint64_t completed_seq = 0U;
    uint64_t last_cq_drain_seq = 0U;
    bool had_cqe_error = false;

    HalAsyncJettyHandle* jetty_handle = nullptr;
    uint32_t jetty_id = 0U;
    uint32_t func_id = 0U;
    uint32_t die_id = 0U;
    uint32_t jetty_depth = 0U;
    uint32_t jetty_write_idx = 0U;
    uint64_t jetty_submitted_wqes = 0U;
    uint64_t jetty_completed_wqes = 0U;
    std::deque<std::pair<uint64_t, uint32_t>> inflight_doorbells;

    void* svm_staging = nullptr;
    size_t svm_staging_cap = 0U;
    std::vector<uint8_t> fallback_staging;
    std::vector<uint64_t> batch_srcs;
    std::vector<uint64_t> batch_dsts;
    std::vector<uint64_t> batch_lens;

    bool ready = false;

    uint32_t RingCapacity() const {
        return jetty_depth > 1U ? (jetty_depth - 1U) : 1U;
    }

    uint64_t JettyInFlight() const {
        return jetty_submitted_wqes >= jetty_completed_wqes
                   ? (jetty_submitted_wqes - jetty_completed_wqes)
                   : 0U;
    }

    uint64_t SqInFlight() const {
        return submitted_seq >= completed_seq ? (submitted_seq - completed_seq)
                                              : 0U;
    }

    uint32_t JettyFree() const {
        const uint32_t cap = RingCapacity();
        const uint64_t inflight = JettyInFlight();
        return cap > inflight ? static_cast<uint32_t>(cap - inflight) : 0U;
    }

    bool EnsureStaging(size_t min_bytes, bool allow_svm_alloc,
                       uint8_t*& out_buf, size_t& out_cap) {
        if (svm_staging != nullptr && svm_staging_cap >= min_bytes) {
            out_buf = static_cast<uint8_t*>(svm_staging);
            out_cap = svm_staging_cap;
            return true;
        }
        if (allow_svm_alloc) {
            const size_t alloc_bytes = std::max<size_t>(
                min_bytes, kInitialStagingWqes * kUbDmaWqeSize);
            void* new_ptr = nullptr;
            if (aclrtMallocHost(&new_ptr, alloc_bytes) == ACL_SUCCESS &&
                new_ptr != nullptr) {
                if (svm_staging != nullptr) {
                    (void)aclrtFreeHost(svm_staging);
                }
                svm_staging = new_ptr;
                svm_staging_cap = alloc_bytes;
                out_buf = static_cast<uint8_t*>(svm_staging);
                out_cap = svm_staging_cap;
                return true;
            }
        }
        if (fallback_staging.size() < min_bytes) {
            fallback_staging.resize(min_bytes);
        }
        out_buf = fallback_staging.data();
        out_cap = fallback_staging.size();
        return true;
    }

    bool EnsureReady(const HalUbDmaOps* ops, int32_t hal_device_id,
                     bool* out_not_supported = nullptr) {
        if (out_not_supported != nullptr) {
            *out_not_supported = false;
        }
        if (ready) {
            return true;
        }
        const uint32_t dev = static_cast<uint32_t>(hal_device_id);
        if (aclrtCreateStreamWithConfig(&hal_stream, 0U, kStreamFlags) !=
                ACL_SUCCESS ||
            hal_stream == nullptr) {
            hal_stream = nullptr;
            if (aclrtCreateStreamWithConfig(&hal_stream, 0U, 0U) !=
                    ACL_SUCCESS ||
                hal_stream == nullptr) {
                LOG(ERROR) << "[UbDma] aclrtCreateStreamWithConfig failed "
                              "logic_dev="
                           << hal_device_id;
                return false;
            }
        }
        int32_t stm_id = -1;
        if (aclrtStreamGetId(hal_stream, &stm_id) != ACL_SUCCESS ||
            stm_id < 0 || stm_id > UINT16_MAX) {
            LOG(ERROR) << "[UbDma] aclrtStreamGetId failed logic_dev="
                       << hal_device_id;
            Destroy(ops, hal_device_id, false);
            return false;
        }
        stream_id = static_cast<uint32_t>(stm_id);
        if (ops->rt_stream_get_sqid(hal_stream, &sq_id) != 0 ||
            ops->rt_stream_get_cqid(hal_stream, &cq_id, &logic_cq_id) != 0) {
            LOG(ERROR) << "[UbDma] rtStreamGetSqid/Cqid failed logic_dev="
                       << hal_device_id;
            Destroy(ops, hal_device_id, false);
            return false;
        }

        HalSqCqQueryInfo depth_q{};
        depth_q.type = kDrvNormalType;
        depth_q.sqId = sq_id;
        depth_q.prop = kDrvSqcqPropSqDepth;
        sq_depth = (ops->sqcq_query(dev, &depth_q) == kDrvErrorNone &&
                    depth_q.value[0] > 1U)
                       ? depth_q.value[0]
                       : 2048U;

        HalSqCqQueryInfo head_q{};
        head_q.type = kDrvNormalType;
        head_q.sqId = sq_id;
        head_q.prop = kDrvSqcqPropSqHead;
        if (ops->sqcq_query(dev, &head_q) == kDrvErrorNone &&
            (head_q.value[0] & 0xFFFFU) < sq_depth) {
            sq_head = head_q.value[0] & 0xFFFFU;
            sq_tail = sq_head;
        }

        HalAsyncDmaJettyCreateIn j_in{};
        j_in.jettyType = kDrvAsyncDmaJettyTypeNormal;
        j_in.piMode = kDrvAsyncDmaJettyPiModeRelatively;
        j_in.dir = kTrsAsyncJettyHostDevice;
        uint32_t depth = kUbDmaPreferredJettyDepth;
        j_in.depth = depth;
        HalAsyncDmaJettyCreateOut j_out{};
        int32_t j_ret = ops->jetty_create(dev, &j_in, &j_out);
        if (j_ret != kDrvErrorNone && j_ret != kDrvErrorNotSupport &&
            depth > kUbDmaFallbackJettyDepth) {
            depth = kUbDmaFallbackJettyDepth;
            j_in.depth = depth;
            j_out = {};
            j_ret = ops->jetty_create(dev, &j_in, &j_out);
        }
        if (j_ret != kDrvErrorNone || j_out.jettyHandle == nullptr) {
            if (j_ret == kDrvErrorNotSupport) {
                if (out_not_supported != nullptr) {
                    *out_not_supported = true;
                }
                LOG(WARNING)
                    << "[UbDma] halAsyncDmaJettyCreate not supported "
                       "logic_dev="
                    << hal_device_id << " depth=" << depth << " ret=" << j_ret
                    << "; falling back to ACL stream copy";
            } else {
                LOG(ERROR) << "[UbDma] halAsyncDmaJettyCreate failed logic_dev="
                           << hal_device_id << " depth=" << depth
                           << " ret=" << j_ret;
            }
            Destroy(ops, hal_device_id, false);
            return false;
        }
        jetty_handle = j_out.jettyHandle;
        jetty_depth = depth;

        HalAsyncDmaJettyQueryIn q_in{};
        q_in.jettyHandle = jetty_handle;
        HalAsyncDmaJettyQueryOut q_out{};
        const int32_t q_ret = ops->jetty_query(dev, &q_in, &q_out);
        if (q_ret != kDrvErrorNone) {
            LOG(ERROR) << "[UbDma] halAsyncDmaJettyQuery failed logic_dev="
                       << hal_device_id << " ret=" << q_ret;
            Destroy(ops, hal_device_id, false);
            return false;
        }
        die_id = q_out.dieId;
        func_id = q_out.funcId;
        jetty_id = q_out.jettyId;
        jetty_write_idx = 0U;

        uint8_t* dummy_buf = nullptr;
        size_t dummy_cap = 0U;
        (void)EnsureStaging(kInitialStagingWqes * kUbDmaWqeSize,
                            /*allow_svm_alloc=*/true, dummy_buf, dummy_cap);
        ready = true;
        return true;
    }

    void Destroy(const HalUbDmaOps* ops, int32_t device_id, bool abort_stream) {
        if (jetty_handle != nullptr && ops != nullptr &&
            ops->jetty_destroy != nullptr && device_id >= 0) {
            HalAsyncJettyDestroyPara dpara{};
            dpara.jettyHandle = jetty_handle;
            (void)ops->jetty_destroy(static_cast<uint32_t>(device_id), &dpara);
        }
        jetty_handle = nullptr;
        if (hal_stream != nullptr) {
            if (abort_stream) {
                (void)aclrtStreamAbort(hal_stream);
            }
            (void)aclrtDestroyStream(hal_stream);
            hal_stream = nullptr;
        }
        if (svm_staging != nullptr) {
            (void)aclrtFreeHost(svm_staging);
            svm_staging = nullptr;
            svm_staging_cap = 0U;
        }
        stream_id = 0U;
        sq_id = 0U;
        cq_id = 0U;
        logic_cq_id = 0U;
        sq_depth = 2048U;
        sq_head = 0U;
        sq_tail = 0U;
        submitted_seq = 0U;
        completed_seq = 0U;
        last_cq_drain_seq = 0U;
        had_cqe_error = false;
        jetty_id = 0U;
        func_id = 0U;
        die_id = 0U;
        jetty_depth = 0U;
        jetty_write_idx = 0U;
        jetty_submitted_wqes = 0U;
        jetty_completed_wqes = 0U;
        inflight_doorbells.clear();
        ready = false;
    }

    // Converts ops[pos..end) into up to `max_round_wqes` 64-byte WQEs inside
    // `staging_buf` using bounded halAsyncDmaWqeConvert(BATCH) calls.
    UbDmaSubmitResult ConvertBatchRound(
        const HalUbDmaOps* ops, uint32_t dev,
        const std::vector<UbDmaCopyOp>& copy_ops, size_t& pos, size_t end,
        uint64_t& partial_offset, uint8_t* staging_buf, uint32_t max_round_wqes,
        uint32_t& round_wqes) {
        round_wqes = 0U;
        while (pos < end && round_wqes < max_round_wqes) {
            if (partial_offset == 0U && copy_ops[pos].len == 0U) {
                ++pos;
                continue;
            }
            if (partial_offset >= copy_ops[pos].len) {
                LOG(ERROR) << "[UbDma] Invalid partial_offset="
                           << partial_offset << " len=" << copy_ops[pos].len;
                return UbDmaSubmitResult::kFailed;
            }
            // Cap batch_cnt to kUbDmaMaxBatchConvert because CANN HAL rejects
            // oversized batch counts with DRV_ERROR_INVALID_VALUE.
            const uint32_t rem_round_wqes = max_round_wqes - round_wqes;
            const size_t max_batch = std::min<size_t>(
                end - pos,
                std::min<size_t>(rem_round_wqes, kUbDmaMaxBatchConvert));
            batch_srcs.clear();
            batch_dsts.clear();
            batch_lens.clear();
            batch_srcs.reserve(max_batch);
            batch_dsts.reserve(max_batch);
            batch_lens.reserve(max_batch);
            size_t batch_cnt = 0U;
            for (; batch_cnt < max_batch; ++batch_cnt) {
                const auto& cur = copy_ops[pos + batch_cnt];
                if (cur.len == 0U) {
                    break;
                }
                batch_srcs.push_back(cur.src);
                batch_dsts.push_back(cur.dst);
                batch_lens.push_back(cur.len);
            }
            if (batch_cnt == 0U) {
                ++pos;
                continue;
            }
            if (partial_offset > 0U) {
                batch_srcs[0] += partial_offset;
                batch_dsts[0] += partial_offset;
                batch_lens[0] -= partial_offset;
            }

            HalAsyncDmaWqeInputPara bin{};
            bin.wqeType = kDrvAsyncDmaTypeBatch;
            bin.wqeBuffer =
                staging_buf + static_cast<size_t>(round_wqes) * kUbDmaWqeSize;
            bin.wqeBufferLen =
                static_cast<size_t>(rem_round_wqes) * kUbDmaWqeSize;
            bin.batch.src = batch_srcs.data();
            bin.batch.dst = batch_dsts.data();
            bin.batch.len = batch_lens.data();
            bin.batch.count = batch_cnt;

            HalAsyncDmaWqeOutputPara bout{};
            const int32_t cret = ops->wqe_convert(dev, &bin, &bout);
            if (cret != kDrvErrorNone) {
                if (cret == kDrvErrorUninit) {
                    return UbDmaSubmitResult::kFallbackAcl;
                }
                LOG(ERROR) << "[UbDma] halAsyncDmaWqeConvert(BATCH) failed "
                              "dev="
                           << dev << " count=" << batch_cnt << " ret=" << cret;
                return UbDmaSubmitResult::kFailed;
            }
            if (bout.wqeCnt == 0U || bout.wqeCnt > rem_round_wqes ||
                (bout.fixedCnt == 0ULL && bout.fixedSize == 0ULL)) {
                if (round_wqes > 0U) {
                    // Remaining headroom cannot fit the next batch/op; flush
                    // already-converted WQEs and continue in the next round.
                    break;
                }
                LOG(ERROR) << "[UbDma] halAsyncDmaWqeConvert(BATCH) made no "
                              "progress dev="
                           << dev << " count=" << batch_cnt
                           << " wqeCnt=" << bout.wqeCnt
                           << " fixedCnt=" << bout.fixedCnt
                           << " fixedSize=" << bout.fixedSize;
                return UbDmaSubmitResult::kFailed;
            }
            if (bout.fixedCnt > batch_cnt ||
                (bout.fixedCnt == batch_cnt && bout.fixedSize > 0ULL)) {
                LOG(ERROR) << "[UbDma] Invalid wqe_convert output dev=" << dev
                           << " fixedCnt=" << bout.fixedCnt
                           << " fixedSize=" << bout.fixedSize
                           << " batch_cnt=" << batch_cnt;
                return UbDmaSubmitResult::kFailed;
            }
            round_wqes += bout.wqeCnt;
            if (bout.fixedCnt > 0ULL) {
                pos += static_cast<size_t>(bout.fixedCnt);
                partial_offset = bout.fixedSize;
            } else {
                partial_offset += bout.fixedSize;
            }
        }
        return UbDmaSubmitResult::kSubmitted;
    }

    // Marks the final WQE for CQE completion, copies WQEs into the Jetty ring,
    // rings one StarsV2 UBDMA doorbell, and records in-flight tracking.
    bool SubmitRound(const HalUbDmaOps* ops, uint32_t dev, int32_t timeout_ms,
                     uint8_t* staging_buf, uint32_t round_wqes) {
        if (round_wqes == 0U) {
            return true;
        }
        uint32_t* last_wqe = reinterpret_cast<uint32_t*>(
            staging_buf + static_cast<size_t>(round_wqes - 1U) * kUbDmaWqeSize);
        last_wqe[0] |= kUbDmaWqeCqeBit;
        if (!FillRingWrapped(ops, dev, staging_buf, round_wqes) ||
            !SendDoorbell(ops, dev, static_cast<uint16_t>(round_wqes),
                          timeout_ms)) {
            return false;
        }
        jetty_submitted_wqes += round_wqes;
        inflight_doorbells.emplace_back(submitted_seq, round_wqes);
        return true;
    }

    // Phase 1 for this shard: converts Round-1 WQEs into staging and validates
    // any overflow ops beyond Round 1 without ringing any doorbell.
    UbDmaSubmitResult PrepareRound1(const HalUbDmaOps* hal,
                                    int32_t hal_device_id, bool is_h2d,
                                    const std::vector<UbDmaCopyOp>& copy_ops,
                                    ShardRange range,
                                    ShardRound1State& out_r1) {
        out_r1 = ShardRound1State{};
        if (range.begin >= range.end) {
            return UbDmaSubmitResult::kSubmitted;
        }
        const uint32_t dev = static_cast<uint32_t>(hal_device_id);
        const uint32_t ring_cap = RingCapacity();
        const size_t needed_wqes = std::min<size_t>(
            ring_cap, std::max<size_t>(range.end - range.begin, 64U));
        uint8_t* staging_buf = nullptr;
        size_t staging_cap = 0U;
        // Worker threads never call aclrtMallocHost without a bound ACL
        // context.
        if (!EnsureStaging(needed_wqes * kUbDmaWqeSize,
                           /*allow_svm_alloc=*/false, staging_buf,
                           staging_cap)) {
            return UbDmaSubmitResult::kFailed;
        }
        const uint32_t max_round_wqes = std::min<uint32_t>(
            std::min<uint32_t>(ring_cap, static_cast<uint32_t>(UINT16_MAX)),
            static_cast<uint32_t>(staging_cap / kUbDmaWqeSize));
        size_t pos = range.begin;
        uint64_t partial_offset = 0U;
        uint32_t round_wqes = 0U;
        const UbDmaSubmitResult cres = ConvertBatchRound(
            hal, dev, copy_ops, pos, range.end, partial_offset, staging_buf,
            max_round_wqes, round_wqes);
        if (cres != UbDmaSubmitResult::kSubmitted) {
            return cres;
        }
        if (round_wqes == 0U) {
            return UbDmaSubmitResult::kSubmitted;
        }
        if (pos < range.end && !PrecheckHostRange(hal, hal_device_id, is_h2d,
                                                  copy_ops, pos, range.end)) {
            return UbDmaSubmitResult::kFallbackAcl;
        }
        out_r1 = ShardRound1State{staging_buf, round_wqes, pos, partial_offset};
        return UbDmaSubmitResult::kSubmitted;
    }

    // Phase 2 for this shard: submits the pre-converted Round 1 and drains any
    // remaining overflow ops in subsequent SQ-window rounds.
    bool SubmitFromRound1(const HalUbDmaOps* hal, uint32_t dev,
                          int32_t timeout_ms,
                          const std::vector<UbDmaCopyOp>& copy_ops, size_t end,
                          const ShardRound1State& r1, bool& out_kicked) {
        if (r1.round_wqes == 0U) {
            return true;
        }
        if (!WaitForCapacity(hal, dev, r1.round_wqes, r1.round_wqes,
                             timeout_ms) ||
            !SubmitRound(hal, dev, timeout_ms, r1.staging_buf, r1.round_wqes)) {
            return false;
        }
        out_kicked = true;

        const uint32_t ring_cap = RingCapacity();
        size_t pos = r1.next_pos;
        uint64_t partial_offset = r1.partial_offset;
        while (pos < end) {
            const size_t rem_ops = end - pos;
            const uint32_t fast_floor = static_cast<uint32_t>(std::min<size_t>(
                ring_cap, std::min<size_t>(std::max<size_t>(rem_ops, 64U),
                                           kInitialStagingWqes)));
            if (!WaitForCapacity(hal, dev, 1U, fast_floor, timeout_ms)) {
                return false;
            }
            const uint32_t budget = std::max<uint32_t>(
                1U, std::min<uint32_t>(JettyFree(), ring_cap));
            const size_t needed_wqes =
                std::min<size_t>(budget, std::max<size_t>(rem_ops, 64U));
            uint8_t* staging_buf = nullptr;
            size_t staging_cap = 0U;
            if (!EnsureStaging(needed_wqes * kUbDmaWqeSize,
                               /*allow_svm_alloc=*/false, staging_buf,
                               staging_cap)) {
                return false;
            }
            const uint32_t max_round_wqes = std::min<uint32_t>(
                std::min<uint32_t>(budget, static_cast<uint32_t>(UINT16_MAX)),
                static_cast<uint32_t>(staging_cap / kUbDmaWqeSize));
            uint32_t round_wqes = 0U;
            if (ConvertBatchRound(hal, dev, copy_ops, pos, end, partial_offset,
                                  staging_buf, max_round_wqes, round_wqes) !=
                UbDmaSubmitResult::kSubmitted) {
                return false;
            }
            if (round_wqes == 0U) {
                continue;
            }
            if (!SubmitRound(hal, dev, timeout_ms, staging_buf, round_wqes)) {
                return false;
            }
            out_kicked = true;
        }
        return true;
    }

    bool WaitForCapacity(const HalUbDmaOps* ops, uint32_t dev,
                         uint32_t min_jetty_free, uint32_t fast_jetty_floor,
                         int32_t timeout_ms) {
        if (!ready || had_cqe_error) {
            return false;
        }
        const uint32_t cap = RingCapacity();
        const uint64_t required_fast_free =
            std::min<uint64_t>(cap, std::max(min_jetty_free, fast_jetty_floor));
        const bool sq_headroom_ok = (SqInFlight() + 1U < sq_depth);
        const bool cq_drain_due =
            (submitted_seq - last_cq_drain_seq) >= kCqDrainInterval;
        if (!cq_drain_due && sq_headroom_ok &&
            JettyFree() >= required_fast_free) {
            return true;
        }

        const auto deadline =
            std::chrono::steady_clock::now() +
            std::chrono::milliseconds(std::max(timeout_ms, 1000));
        while (true) {
            if (!RefreshProgress(ops, dev)) {
                return false;
            }
            if (JettyFree() >= min_jetty_free && SqInFlight() + 1U < sq_depth) {
                return true;
            }
            if (std::chrono::steady_clock::now() >= deadline) {
                LOG(ERROR)
                    << "[UbDma] Timed out waiting for Jetty/SQ capacity dev="
                    << dev << " sq=" << sq_id
                    << " jetty_inflight=" << JettyInFlight()
                    << " sq_inflight=" << SqInFlight();
                return false;
            }
            std::this_thread::yield();
        }
    }

    bool RefreshProgress(const HalUbDmaOps* ops, uint32_t dev) {
        if (!ready) {
            return false;
        }
        HalSqCqQueryInfo head_q{};
        head_q.type = kDrvNormalType;
        head_q.sqId = sq_id;
        head_q.prop = kDrvSqcqPropSqHead;
        const int32_t ret = ops->sqcq_query(dev, &head_q);
        if (ret != kDrvErrorNone) {
            LOG(ERROR) << "[UbDma] halSqCqQuery(SQ_HEAD) failed dev=" << dev
                       << " sq=" << sq_id << " ret=" << ret;
            had_cqe_error = true;
            return false;
        }
        const uint32_t new_head = head_q.value[0] & 0xFFFFU;
        if (new_head >= sq_depth) {
            LOG(ERROR) << "[UbDma] Invalid SQ_HEAD=" << new_head
                       << " depth=" << sq_depth;
            had_cqe_error = true;
            return false;
        }
        if (new_head != sq_head) {
            const uint32_t delta = (new_head + sq_depth - sq_head) % sq_depth;
            sq_head = new_head;
            completed_seq = std::min(completed_seq + delta, submitted_seq);
            while (!inflight_doorbells.empty() &&
                   inflight_doorbells.front().first <= completed_seq) {
                jetty_completed_wqes += inflight_doorbells.front().second;
                inflight_doorbells.pop_front();
            }
            // Drain Logic CQ on error immediately, or periodically every
            // kCqDrainInterval completions so Logic CQ never overflows without
            // paying an extra halCqReportRecv ioctl on every completion.
            const bool need_periodic_drain =
                (completed_seq - last_cq_drain_seq) >= kCqDrainInterval;
            if (!DrainCqErrors(ops, dev, /*force_poll=*/need_periodic_drain)) {
                return false;
            }
            if (need_periodic_drain) {
                last_cq_drain_seq = completed_seq;
            }
        } else if ((submitted_seq - last_cq_drain_seq) >= kCqDrainInterval) {
            if (!DrainCqErrors(ops, dev, /*force_poll=*/false)) {
                return false;
            }
        }
        return !had_cqe_error;
    }

   private:
    bool DrainCqErrors(const HalUbDmaOps* ops, uint32_t dev, bool force_poll) {
        HalSqCqQueryInfo cqe_q{};
        cqe_q.type = kDrvNormalType;
        cqe_q.sqId = sq_id;
        cqe_q.prop = kDrvSqcqPropSqCqeStatus;
        const int32_t cqe_ret = ops->sqcq_query(dev, &cqe_q);
        if (cqe_ret == kDrvErrorNone) {
            if (cqe_q.value[0] == 0U && !force_poll) {
                return true;
            }
        } else if (!force_poll) {
            return true;
        }

        HalLogicCqReport reports[kCqeReportBatch]{};
        while (true) {
            HalReportRecvInfo recv{};
            recv.type = kDrvLogicType;
            recv.cqId = logic_cq_id;
            recv.cqe_addr = reinterpret_cast<uint8_t*>(reports);
            recv.cqe_num = kCqeReportBatch;
            recv.stream_id = stream_id;
            recv.task_id = UINT16_MAX;
            const int32_t ret = ops->cq_report_recv(dev, &recv);
            if (ret == kDrvErrorWaitTimeout) {
                break;
            }
            if (ret != kDrvErrorNone || recv.report_cqe_num > kCqeReportBatch) {
                LOG(ERROR) << "[UbDma] halCqReportRecv failed dev=" << dev
                           << " ret=0x" << std::hex << ret << std::dec;
                had_cqe_error = true;
                return false;
            }
            for (uint32_t i = 0U; i < recv.report_cqe_num; ++i) {
                const bool is_ubdma_cqe =
                    (reports[i].sqeType == kStarsSqeTypeUbDma ||
                     reports[i].sqeType == kStarsSqeTypeAsyncDma ||
                     reports[i].sqeType == 0U);
                const uint32_t err_status =
                    is_ubdma_cqe ? (reports[i].errorCode & kUbDmaCqeStatusMask)
                                 : reports[i].errorCode;
                const uint8_t err_type = reports[i].errorType & kCqeErrorMask;
                if (err_status != 0U || err_type != 0U) {
                    LOG(ERROR)
                        << "[UbDma] CQE error dev=" << dev
                        << " stream=" << stream_id << " sq=" << sq_id
                        << " task=" << reports[i].taskId << " sqeType="
                        << static_cast<uint32_t>(reports[i].sqeType)
                        << " status=0x" << std::hex << err_status
                        << " rawErr=0x" << reports[i].errorCode << " errType=0x"
                        << static_cast<uint32_t>(reports[i].errorType)
                        << std::dec;
                    had_cqe_error = true;
                    return false;
                }
            }
            if (recv.report_cqe_num < kCqeReportBatch) {
                break;
            }
        }
        return true;
    }

    bool FillRingWrapped(const HalUbDmaOps* ops, uint32_t dev,
                         const uint8_t* wqe_data, uint32_t wqe_cnt) {
        const uint64_t total_bytes =
            static_cast<uint64_t>(wqe_cnt) * kUbDmaWqeSize;
        const uint64_t ring_bytes =
            static_cast<uint64_t>(jetty_depth) * kUbDmaWqeSize;
        const uint64_t byte_offset =
            static_cast<uint64_t>(jetty_write_idx) * kUbDmaWqeSize;
        const uint64_t first_bytes =
            std::min(total_bytes, ring_bytes - byte_offset);

        HalAsyncDmaJettyFillInfo fill{};
        fill.jettyHandle = jetty_handle;
        fill.offset = byte_offset;
        fill.srcWqe = const_cast<uint8_t*>(wqe_data);
        fill.size = first_bytes;
        int32_t ret = ops->jetty_wqe_fill(dev, &fill);
        if (ret != kDrvErrorNone) {
            LOG(ERROR) << "[UbDma] halAsyncDmaJettyWqeFill failed dev=" << dev
                       << " offset=" << byte_offset << " size=" << first_bytes
                       << " ret=" << ret;
            return false;
        }
        if (total_bytes > first_bytes) {
            HalAsyncDmaJettyFillInfo wrap_fill{};
            wrap_fill.jettyHandle = jetty_handle;
            wrap_fill.offset = 0ULL;
            wrap_fill.srcWqe = const_cast<uint8_t*>(wqe_data + first_bytes);
            wrap_fill.size = total_bytes - first_bytes;
            ret = ops->jetty_wqe_fill(dev, &wrap_fill);
            if (ret != kDrvErrorNone) {
                LOG(ERROR)
                    << "[UbDma] halAsyncDmaJettyWqeFill(wrap) failed dev="
                    << dev << " size=" << wrap_fill.size << " ret=" << ret;
                return false;
            }
        }
        jetty_write_idx = (jetty_write_idx + wqe_cnt) % jetty_depth;
        return true;
    }

    bool SendDoorbell(const HalUbDmaOps* ops, uint32_t dev, uint16_t pi_value,
                      int32_t timeout_ms) {
        StarsSqe sqe{};
        const uint16_t task_id = static_cast<uint16_t>(sq_tail);
        sqe.words[0] = static_cast<uint32_t>(kStarsSqeTypeUbDma) | (1U << 11U);
        sqe.words[1] =
            (stream_id & 0xFFFFU) | (static_cast<uint32_t>(task_id) << 16U);
        sqe.words[2] = 0x3U;  // StarsV2 UBDMA DB mode=1, doorbellNum=1
        sqe.words[3] = static_cast<uint32_t>(kA5DefaultCredit) << 16U;
        sqe.words[4] = (jetty_id & 0xFFFFU) | ((func_id & 0x7FU) << 25U);
        sqe.words[5] =
            static_cast<uint32_t>(pi_value) | ((die_id & 0x1U) << 31U);

        HalTaskSendInfo info{};
        info.type = kDrvNormalType;
        info.sqId = sq_id;
        info.timeout = timeout_ms;
        info.sqe_addr = reinterpret_cast<uint8_t*>(&sqe);
        info.sqe_num = 1U;
        const int32_t ret = ops->sq_task_send(dev, &info);
        if (ret != kDrvErrorNone) {
            LOG(ERROR) << "[UbDma] halSqTaskSend(UBDMA) failed dev=" << dev
                       << " sq=" << sq_id << " ret=" << ret;
            return false;
        }
        const uint32_t sent_pos = info.pos < sq_depth ? info.pos : sq_tail;
        sq_tail = (sent_pos + 1U) % sq_depth;
        submitted_seq += 1U;
        return true;
    }
};

// -----------------------------------------------------------------------------
// 4. Parallel Two-Phase Shard Execution
// -----------------------------------------------------------------------------

void SortOpsByHostVa(bool is_h2d, std::vector<UbDmaCopyOp>& ops) {
    bool sorted = true;
    uint64_t prev_h = is_h2d ? ops[0].src : ops[0].dst;
    for (size_t i = 1U; i < ops.size(); ++i) {
        const uint64_t cur_h = is_h2d ? ops[i].src : ops[i].dst;
        if (cur_h < prev_h) {
            sorted = false;
            break;
        }
        prev_h = cur_h;
    }
    if (sorted) {
        return;
    }
    std::sort(ops.begin(), ops.end(),
              [is_h2d](const UbDmaCopyOp& a, const UbDmaCopyOp& b) {
                  const uint64_t ah = is_h2d ? a.src : a.dst;
                  const uint64_t bh = is_h2d ? b.src : b.dst;
                  if (ah != bh) {
                      return ah < bh;
                  }
                  const uint64_t ad = is_h2d ? a.dst : a.src;
                  const uint64_t bd = is_h2d ? b.dst : b.src;
                  return ad < bd;
              });
}

size_t ComputeShardCount(size_t op_count) {
    if (op_count < kMinOpsForParallel) {
        return 1U;
    }
    return std::max<size_t>(1U,
                            std::min(kShardCount, op_count / kMinOpsPerShard));
}

std::array<ShardRange, kShardCount> PartitionShards(size_t op_count,
                                                    size_t shard_count) {
    std::array<ShardRange, kShardCount> ranges{};
    const size_t base = op_count / shard_count;
    const size_t rem = op_count % shard_count;
    size_t off = 0U;
    for (size_t s = 0U; s < shard_count; ++s) {
        const size_t len = base + (s < rem ? 1U : 0U);
        ranges[s] = ShardRange{off, off + len};
        off += len;
    }
    return ranges;
}

template <typename Fn>
void RunShards(size_t shard_count, const UbDmaCopyEngine::TaskRunner& runner,
               std::array<UbDmaSubmitResult, kShardCount>& results, Fn&& fn) {
    if (!runner || shard_count <= 1U) {
        for (size_t s = 0U; s < shard_count; ++s) {
            fn(s);
        }
        return;
    }
    struct SyncState {
        std::mutex mu;
        std::condition_variable cv;
        size_t done = 0U;
        std::array<std::atomic<bool>, kShardCount> started{};
    };
    auto st = std::make_shared<SyncState>();
    const size_t bg_shards = shard_count - 1U;
    for (size_t s = 1U; s < shard_count; ++s) {
        auto run_one = [&fn, &results, st, s]() {
            if (st->started[s].exchange(true, std::memory_order_acq_rel)) {
                return;
            }
            try {
                fn(s);
            } catch (...) {
                results[s] = UbDmaSubmitResult::kFailed;
            }
            {
                std::lock_guard<std::mutex> lk(st->mu);
                ++st->done;
            }
            st->cv.notify_one();
        };
        try {
            runner(run_one);
        } catch (...) {
            // Fall back to inline execution so every shard reaches any
            // Phase-1 barrier and already-queued workers drain cleanly.
            run_one();
        }
    }
    try {
        fn(0U);
    } catch (...) {
        results[0] = UbDmaSubmitResult::kFailed;
    }
    std::unique_lock<std::mutex> lk(st->mu);
    st->cv.wait(lk, [&st, bg_shards]() { return st->done == bg_shards; });
}

template <typename Phase1Fn, typename Phase2Fn>
void ExecuteTwoPhaseShards(size_t shard_count,
                           const UbDmaCopyEngine::TaskRunner& task_runner,
                           size_t worker_concurrency,
                           std::array<UbDmaSubmitResult, kShardCount>& results,
                           Phase1Fn&& run_phase1, Phase2Fn&& run_phase2) {
    if (!task_runner || shard_count <= 1U) {
        std::array<ShardRound1State, kShardCount> phase1{};
        bool abort_all = false;
        for (size_t s = 0U; s < shard_count; ++s) {
            if (!run_phase1(s, phase1[s])) {
                abort_all = true;
            }
        }
        if (!abort_all) {
            for (size_t s = 0U; s < shard_count; ++s) {
                run_phase2(s, phase1[s]);
            }
        }
        return;
    }

    if (worker_concurrency < shard_count - 1U) {
        // Unknown or smaller worker pool: run Phase 1 and Phase 2 as two
        // independent RunShards waves so fewer workers than shards can never
        // starve at an in-worker barrier.
        std::array<ShardRound1State, kShardCount> phase1{};
        std::atomic<bool> phase1_abort{false};
        RunShards(shard_count, task_runner, results, [&](size_t s) {
            if (!run_phase1(s, phase1[s])) {
                phase1_abort.store(true, std::memory_order_release);
            }
        });
        if (!phase1_abort.load(std::memory_order_acquire)) {
            RunShards(shard_count, task_runner, results,
                      [&](size_t s) { run_phase2(s, phase1[s]); });
        }
        return;
    }

    // Single task_runner dispatch with an atomic Phase-1 barrier across
    // dedicated per-device workers (eliminating a second cv roundtrip). If
    // task_runner executes a shard inline on the calling thread (e.g. pool
    // stopping during teardown), defer its Phase 2 until after the barrier so
    // the calling thread can never deadlock waiting on itself.
    std::array<ShardRound1State, kShardCount> inline_phase1{};
    std::array<bool, kShardCount> deferred_inline{};
    deferred_inline.fill(false);
    std::atomic<size_t> phase1_done{0U};
    std::atomic<bool> phase1_abort{false};
    const auto submit_tid = std::this_thread::get_id();

    auto wait_phase1_barrier = [&]() {
        size_t spins = 0U;
        while (phase1_done.load(std::memory_order_acquire) < shard_count) {
            if (spins < 256U) {
#if defined(__aarch64__)
                asm volatile("yield" ::: "memory");
#elif defined(__x86_64__)
                __builtin_ia32_pause();
#endif
                ++spins;
            } else {
                std::this_thread::yield();
            }
        }
    };

    RunShards(shard_count, task_runner, results, [&](size_t s) {
        ShardRound1State r1{};
        bool p1_ok = false;
        try {
            p1_ok = run_phase1(s, r1);
        } catch (...) {
            results[s] = UbDmaSubmitResult::kFailed;
            p1_ok = false;
        }
        if (!p1_ok) {
            phase1_abort.store(true, std::memory_order_release);
        }
        phase1_done.fetch_add(1U, std::memory_order_acq_rel);
        if (s != 0U && std::this_thread::get_id() == submit_tid) {
            inline_phase1[s] = r1;
            deferred_inline[s] = true;
            return;
        }
        wait_phase1_barrier();
        if (phase1_abort.load(std::memory_order_acquire)) {
            return;
        }
        run_phase2(s, r1);
        if (s == 0U) {
            for (size_t k = 1U; k < shard_count; ++k) {
                if (deferred_inline[k]) {
                    run_phase2(k, inline_phase1[k]);
                }
            }
        }
    });
}

}  // namespace

// -----------------------------------------------------------------------------
// 5. UbDmaCopyEngine Public API
// -----------------------------------------------------------------------------

struct UbDmaCopyEngine::Impl {
    const HalUbDmaOps* ops = nullptr;
    // Driver logical device ID expected by libascend_hal.so (may differ from
    // ACL user device ID under ASCEND_RT_VISIBLE_DEVICES remapping).
    int32_t hal_device_id = -1;
    int32_t timeout_ms = 10000;
    int64_t last_poll_ns = 0;
    int64_t last_submit_ns = 0;
    bool initialized = false;
    bool permanently_disabled = false;
    std::vector<UbDmaSlot> slots;
};

UbDmaCopyEngine::UbDmaCopyEngine() : impl_(std::make_unique<Impl>()) {}

UbDmaCopyEngine::~UbDmaCopyEngine() { Finalize(); }

bool UbDmaCopyEngine::IsEnabledForCurrentSoc() {
    return IsAscendA5Soc() && HasAllUbDmaOps(ResolveHalUbDmaOps());
}

size_t UbDmaCopyEngine::MinOpsForUbDma() { return kMinOpsForUbDma; }

bool UbDmaCopyEngine::Initialize(int32_t device_id,
                                 int32_t transfer_timeout_ms) {
    Finalize();
    if (!IsEnabledForCurrentSoc() || device_id < 0) {
        return false;
    }
    impl_->ops = ResolveHalUbDmaOps();
    if (!HasAllUbDmaOps(impl_->ops)) {
        return false;
    }
    // ACL callers pass a process-visible user device ID (0..N-1 under
    // ASCEND_RT_VISIBLE_DEVICES), whereas libascend_hal.so expects the driver
    // logical device ID.
    int32_t logic_device_id = -1;
    const aclError logic_ret =
        aclrtGetLogicDevIdByUserDevId(device_id, &logic_device_id);
    if (logic_ret != ACL_SUCCESS || logic_device_id < 0) {
        LOG(WARNING) << "[UbDma] aclrtGetLogicDevIdByUserDevId failed "
                        "user_dev="
                     << device_id << " ret=" << logic_ret
                     << "; falling back to ACL stream copy";
        return false;
    }
    // Match CANN Runtime's GetConnectUbFlagFromDrv(): only enable UB DMA when
    // host-device interconnect is UB (2), skipping PCIe (0) / HCCS (1) hosts
    // such as x86_64 A+X without probing Jetty creation.
    int64_t hd_connect_type = -1;
    const int32_t info_ret = impl_->ops->get_device_info(
        static_cast<uint32_t>(logic_device_id), kHalModuleTypeSystem,
        kHalInfoTypeHdConnectType, &hd_connect_type);
    if (info_ret != kDrvErrorNone ||
        hd_connect_type != kHalHostDeviceConnectTypeUb) {
        LOG(INFO) << "[UbDma] Skipping UB DMA on non-UB host-device "
                     "interconnect (user_dev="
                  << device_id << ", logic_dev=" << logic_device_id
                  << ", ret=" << info_ret
                  << ", hd_connect_type=" << hd_connect_type
                  << "); using ACL stream copy";
        return false;
    }
    impl_->hal_device_id = logic_device_id;
    impl_->timeout_ms = transfer_timeout_ms > 0 ? transfer_timeout_ms : 10000;
    impl_->last_poll_ns = 0;
    impl_->last_submit_ns = 0;
    impl_->permanently_disabled = false;
    impl_->slots.resize(kShardCount);
    impl_->initialized = true;
    LOG(INFO) << "[UbDma] Enabled on Ascend950 user_dev=" << device_id
              << " logic_dev=" << logic_device_id << " shards=" << kShardCount
              << " min_ops=" << kMinOpsForUbDma;
    return true;
}

void UbDmaCopyEngine::Finalize() {
    if (!impl_ || !impl_->initialized) {
        return;
    }
    for (auto& slot : impl_->slots) {
        slot.Destroy(impl_->ops, impl_->hal_device_id, /*abort_stream=*/true);
    }
    impl_->slots.clear();
    impl_->last_poll_ns = 0;
    impl_->last_submit_ns = 0;
    impl_->hal_device_id = -1;
    impl_->permanently_disabled = false;
    impl_->initialized = false;
}

void UbDmaCopyEngine::ResetOnError() {
    if (!impl_ || !impl_->initialized) {
        return;
    }
    for (auto& slot : impl_->slots) {
        if (slot.ready) {
            slot.Destroy(impl_->ops, impl_->hal_device_id,
                         /*abort_stream=*/true);
        }
    }
    impl_->last_poll_ns = 0;
    impl_->last_submit_ns = 0;
}

UbDmaSubmitResult UbDmaCopyEngine::Submit(
    bool is_h2d, std::vector<UbDmaCopyOp>& ops, const TaskRunner& task_runner,
    std::vector<UbDmaSlotTarget>& out_targets, size_t worker_concurrency) {
    out_targets.clear();
    if (!impl_ || !impl_->initialized || impl_->permanently_disabled ||
        ops.empty()) {
        return UbDmaSubmitResult::kFallbackAcl;
    }
    const HalUbDmaOps* hal = impl_->ops;
    const uint32_t dev = static_cast<uint32_t>(impl_->hal_device_id);

    // Sort by host VA so contiguous shards maximize driver page-table lookup
    // locality in halAsyncDmaWqeConvert and deduplicate page prechecks.
    SortOpsByHostVa(is_h2d, ops);

    // Fast host precheck before touching hardware slots: check all pages for
    // small batches, or boundary endpoints for large batches (full per-op
    // validation happens in Phase 1 before any doorbell is rung).
    if (ops.size() <= kFullPrecheckMaxOps) {
        if (!PrecheckHostRange(hal, impl_->hal_device_id, is_h2d, ops, 0U,
                               ops.size())) {
            return UbDmaSubmitResult::kFallbackAcl;
        }
    } else if (!PrecheckHostRange(hal, impl_->hal_device_id, is_h2d, ops, 0U,
                                  1U) ||
               !PrecheckHostRange(hal, impl_->hal_device_id, is_h2d, ops,
                                  ops.size() - 1U, ops.size())) {
        return UbDmaSubmitResult::kFallbackAcl;
    }

    const size_t shard_count = ComputeShardCount(ops.size());
    const auto ranges = PartitionShards(ops.size(), shard_count);

    // Lazily initialize slots and pre-grow SVM staging buffers on the caller
    // thread (which holds the ACL context) so workers execute pure HAL calls.
    for (size_t s = 0U; s < shard_count; ++s) {
        UbDmaSlot& slot = impl_->slots[s];
        bool not_supported = false;
        if (!slot.EnsureReady(hal, impl_->hal_device_id, &not_supported)) {
            if (not_supported) {
                impl_->permanently_disabled = true;
            }
            return UbDmaSubmitResult::kFallbackAcl;
        }
        const size_t len = ranges[s].end - ranges[s].begin;
        if (len > 0U) {
            const size_t pre_wqes = std::min<size_t>(
                slot.RingCapacity(), std::max<size_t>(len, 64U));
            uint8_t* dummy_buf = nullptr;
            size_t dummy_cap = 0U;
            (void)slot.EnsureStaging(pre_wqes * kUbDmaWqeSize,
                                     /*allow_svm_alloc=*/true, dummy_buf,
                                     dummy_cap);
        }
    }

    std::array<UbDmaSubmitResult, kShardCount> results{};
    results.fill(UbDmaSubmitResult::kSubmitted);
    std::array<bool, kShardCount> kicked_any{};
    kicked_any.fill(false);

    ExecuteTwoPhaseShards(
        shard_count, task_runner, worker_concurrency, results,
        [&](size_t s, ShardRound1State& r1) -> bool {
            results[s] = impl_->slots[s].PrepareRound1(
                hal, impl_->hal_device_id, is_h2d, ops, ranges[s], r1);
            return results[s] == UbDmaSubmitResult::kSubmitted;
        },
        [&](size_t s, const ShardRound1State& r1) {
            if (!impl_->slots[s].SubmitFromRound1(hal, dev, impl_->timeout_ms,
                                                  ops, ranges[s].end, r1,
                                                  kicked_any[s])) {
                results[s] = UbDmaSubmitResult::kFailed;
            }
        });

    bool any_failed = false;
    bool any_fallback = false;
    bool any_kicked = false;
    for (size_t s = 0U; s < shard_count; ++s) {
        any_kicked = any_kicked || kicked_any[s];
        if (results[s] == UbDmaSubmitResult::kFailed) {
            any_failed = true;
        } else if (results[s] == UbDmaSubmitResult::kFallbackAcl) {
            any_fallback = true;
        }
    }
    if (any_failed || (any_fallback && any_kicked)) {
        return UbDmaSubmitResult::kFailed;
    }
    if (any_fallback) {
        return UbDmaSubmitResult::kFallbackAcl;
    }

    out_targets.reserve(shard_count);
    for (size_t s = 0U; s < shard_count; ++s) {
        if (ranges[s].begin < ranges[s].end) {
            out_targets.push_back(
                UbDmaSlotTarget{s, impl_->slots[s].submitted_seq});
        }
    }
    impl_->last_submit_ns = SteadyNowNs();
    impl_->last_poll_ns = 0;
    return UbDmaSubmitResult::kSubmitted;
}

UbDmaPollResult UbDmaCopyEngine::Poll(
    const std::vector<UbDmaSlotTarget>& targets) {
    if (!impl_ || !impl_->initialized) {
        return UbDmaPollResult::kFailed;
    }
    // Fast RAM check: if every target slot already reached its target_seq,
    // return immediately without any driver ioctls.
    bool all_already_done = true;
    for (const auto& t : targets) {
        if (t.slot_idx >= impl_->slots.size()) {
            return UbDmaPollResult::kFailed;
        }
        const UbDmaSlot& slot = impl_->slots[t.slot_idx];
        if (slot.had_cqe_error) {
            return UbDmaPollResult::kFailed;
        }
        if (slot.completed_seq < t.target_seq) {
            all_already_done = false;
        }
    }
    if (all_already_done) {
        return UbDmaPollResult::kCompleted;
    }

    const int64_t now_ns = SteadyNowNs();
    const int64_t effective_poll_min_ns =
        (impl_->last_submit_ns != 0 &&
         now_ns - impl_->last_submit_ns < kFastPollWindowNs)
            ? kFastPollMinNs
            : kSlowPollMinNs;
    if (impl_->last_poll_ns != 0 &&
        now_ns - impl_->last_poll_ns < effective_poll_min_ns) {
        return UbDmaPollResult::kPending;
    }
    impl_->last_poll_ns = now_ns;

    const HalUbDmaOps* hal = impl_->ops;
    const uint32_t dev = static_cast<uint32_t>(impl_->hal_device_id);
    bool all_done = true;
    for (const auto& t : targets) {
        UbDmaSlot& slot = impl_->slots[t.slot_idx];
        if (slot.completed_seq >= t.target_seq) {
            continue;
        }
        if (!slot.RefreshProgress(hal, dev)) {
            return UbDmaPollResult::kFailed;
        }
        if (slot.completed_seq < t.target_seq) {
            all_done = false;
        }
    }
    return all_done ? UbDmaPollResult::kCompleted : UbDmaPollResult::kPending;
}

}  // namespace mooncake
