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

#include "transport/ascend_transport/ascend_direct_transport/hal_local_copy.h"

#include <dlfcn.h>
#include <glog/logging.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <thread>

namespace mooncake {

namespace {

constexpr const char* kLibAscendHalSo = "libascend_hal.so";
constexpr const char* kLibAscendClSo = "libascendcl.so";
constexpr const char* kLibRuntimeSo = "libruntime.so";
constexpr int32_t kDrvErrorNone = 0;
constexpr int32_t kDrvErrorUninit = 9;
constexpr int32_t kDrvErrorBusy = 13;
constexpr int32_t kDrvErrorWaitTimeout = 16;
constexpr int32_t kDrvErrorNotSupport = 0xFFFE;

constexpr uint32_t kDvMemUserMalloc = 0x0080U;
constexpr uint32_t kDvMemUserRegister = 0x0100U;
constexpr uint32_t kHalMemRegisterHostPinned = 0x20000000U;  // 1U << 29
constexpr uint32_t kAclHostRegisterMapped = 0U;
constexpr uint32_t kAclHostRegPinned = 0x10000000U;
constexpr int32_t kAclErrorHostMemAlreadyRegistered = 507910;

constexpr uint32_t kDefaultParallelShards = 6U;
constexpr size_t kMinOpsForParallel = 256U;
constexpr size_t kMinOpsPerShard = 128U;
constexpr uint32_t kFirstChunkWqeBudget = 512U;
constexpr uint32_t kDefaultTimeoutMs = 30000U;
constexpr size_t kHalMemcpyBatchMaxCount = 4096U;
constexpr uint32_t kAclStreamFastFlags = 0x3U;  // FAST_LAUNCH | FAST_SYNC

constexpr uint32_t kUbDmaWqeSize = 64U;
constexpr uint32_t kUbDmaPreferredJettyDepth = 32768U;
constexpr uint32_t kUbDmaFallbackJettyDepth = 2048U;
constexpr uint32_t kSqcqDepth = 2048U;
constexpr uint32_t kLogicCqDepth = 4096U;

// Matches libascend_hal / TRS / StarsV2 ABI definitions.
constexpr uint32_t kDrvNormalType = 0U;
constexpr uint32_t kDrvLogicType = 2U;
constexpr uint32_t kDrvStreamId = 0U;
constexpr uint32_t kDrvStreamBindLogicCq = 0U;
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

constexpr uint64_t kRtKisSimtWarpStkSize = 0x2000ULL;
constexpr uint64_t kRtKisSimtDvgWarpStkSize = 1024ULL;
constexpr uint64_t kRtStkAlignLen = 128ULL;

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

struct HalResourceIdInputInfo {
    uint32_t type;
    uint32_t tsId;
    uint32_t resourceId;
    uint32_t res[8];
};

struct HalResourceIdOutputInfo {
    uint32_t resourceId;
    uint32_t res[8];
};

struct HalResourceConfigInfo {
    uint32_t prop;
    uint32_t value[7];
};

struct HalStreamAllocInfo {
    uint32_t streamId;
    uint32_t priority;
    uint32_t overflowEn : 1;
    uint32_t satMode : 1;
    uint32_t tsSqType : 1;
    uint32_t rsv : 29;
    uint32_t threadDisableFlag;
    uint32_t shareSqId;
};
static_assert(sizeof(HalStreamAllocInfo) == 20, "HalStreamAllocInfo size mismatch");

struct HalTrsExtInfoHeader {
    uint32_t type;
    uint32_t host_ssid;
    uint32_t hccp_pid;
    uint32_t cp_pid;
    uint32_t vfid;
    uint32_t rsv[11];
};

#pragma pack(push, 4)
struct HalRtInfoExBody {
    uint64_t validFlag;
    uint32_t streamFlag;
    uint32_t kisSimtStkBaseAddrLow;
    uint32_t kisSimtStkBaseAddrHigh : 16;
    uint32_t res1 : 16;
    uint32_t kisSimtWarpStkSize;
    uint32_t kisSimtDvgWarpStkSize;
    uint32_t poolId;
    uint32_t poolIdMax;
    uint32_t stackPhyBaseAddrLow;
    uint32_t stackPhyBaseAddrHigh;
};

struct HalRtStreamInfoExMsg {
    HalTrsExtInfoHeader head;
    HalRtInfoExBody body;
};
#pragma pack(pop)

struct HalSqCqInputInfo {
    uint32_t type;
    uint32_t tsId;
    uint32_t sqeSize;
    uint32_t cqeSize;
    uint32_t sqeDepth;
    uint32_t cqeDepth;
    uint32_t grpId;
    uint32_t flag;
    uint32_t cqId;
    uint32_t sqId;
    uint32_t info[5];
    uint32_t ext_info_len;
    void* ext_info;
    uint32_t res[5];
};

struct HalSqCqOutputInfo {
    uint32_t sqId;
    uint32_t cqId;
    unsigned long long queueVAddr;
    uint32_t flag;
    uint32_t res[5];
};

struct HalSqCqFreeInfo {
    uint32_t type;
    uint32_t tsId;
    uint32_t sqId;
    uint32_t cqId;
    uint32_t flag;
    uint32_t res[8];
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
    volatile uint16_t streamId;
    volatile uint16_t taskId;
    volatile uint32_t errorCode;
    volatile uint8_t errorType;
    volatile uint8_t sqeType;
    volatile uint16_t sqId;
    volatile uint16_t sqHead;
    volatile uint16_t flags;
    uint64_t reserved[2];
};
static_assert(sizeof(HalLogicCqReport) == 32, "HalLogicCqReport size mismatch");

struct alignas(64) StarsSqe {
    uint32_t words[16]{};
};
static_assert(sizeof(StarsSqe) == 64, "StarsSqe must be 64 bytes");

struct HalDvAttribute {
    uint32_t memType;
    uint32_t resv1;
    uint32_t resv2;
    uint32_t devId;
    uint32_t pageSize;
    uint32_t resv[8];
};
static_assert(sizeof(HalDvAttribute) == 52, "HalDvAttribute size mismatch");

struct HalApiOps {
    int32_t (*jetty_create)(uint32_t, HalAsyncDmaJettyCreateIn*,
                            HalAsyncDmaJettyCreateOut*) = nullptr;
    int32_t (*jetty_destroy)(uint32_t, HalAsyncJettyDestroyPara*) = nullptr;
    int32_t (*jetty_query)(uint32_t, HalAsyncDmaJettyQueryIn*,
                           HalAsyncDmaJettyQueryOut*) = nullptr;
    int32_t (*wqe_convert)(uint32_t, HalAsyncDmaWqeInputPara*,
                           HalAsyncDmaWqeOutputPara*) = nullptr;
    int32_t (*jetty_wqe_fill)(uint32_t, HalAsyncDmaJettyFillInfo*) = nullptr;

    int32_t (*res_alloc)(uint32_t, HalResourceIdInputInfo*,
                         HalResourceIdOutputInfo*) = nullptr;
    int32_t (*res_free)(uint32_t, HalResourceIdInputInfo*) = nullptr;
    int32_t (*res_config)(uint32_t, HalResourceIdInputInfo*,
                          HalResourceConfigInfo*) = nullptr;
    int32_t (*sqcq_alloc)(uint32_t, HalSqCqInputInfo*,
                          HalSqCqOutputInfo*) = nullptr;
    int32_t (*sqcq_free)(uint32_t, HalSqCqFreeInfo*) = nullptr;
    int32_t (*sqcq_query)(uint32_t, HalSqCqQueryInfo*) = nullptr;
    int32_t (*sq_task_send)(uint32_t, HalTaskSendInfo*) = nullptr;
    int32_t (*cq_report_recv)(uint32_t, HalReportRecvInfo*) = nullptr;
    int32_t (*mem_alloc)(void**, size_t, uint64_t) = nullptr;
    int32_t (*mem_free)(void*) = nullptr;
    int32_t (*mem_get_attr)(uint64_t, HalDvAttribute*) = nullptr;
    int32_t (*host_register)(void*, uint64_t, uint32_t, uint32_t,
                             void**) = nullptr;
    int32_t (*host_unregister)(void*, uint32_t) = nullptr;

    int32_t (*memcpy_batch)(uint64_t*, uint64_t*, size_t*, size_t) = nullptr;
};

struct RuntimeStreamOps {
    int32_t (*acl_stream_create)(void**, uint32_t, uint32_t) = nullptr;
    int32_t (*acl_stream_destroy)(void*) = nullptr;
    int32_t (*acl_stream_abort)(void*) = nullptr;
    int32_t (*acl_stream_get_id)(void*, int32_t*) = nullptr;
    int32_t (*acl_ctx_get)(void**) = nullptr;
    int32_t (*acl_ctx_set)(void*) = nullptr;
    int32_t (*acl_get_device)(int32_t*) = nullptr;
    int32_t (*acl_host_register_v2)(void*, uint64_t, uint32_t) = nullptr;
    int32_t (*acl_host_register)(void*, uint64_t, uint32_t, void**) = nullptr;
    int32_t (*acl_host_unregister)(void*) = nullptr;
    int32_t (*rt_stream_get_sqid)(const void*, uint32_t*) = nullptr;
    int32_t (*rt_stream_get_cqid)(const void*, uint32_t*, uint32_t*) = nullptr;
};

struct HalLoader {
    std::mutex mu;
    void* handle = nullptr;
    void* acl_handle = nullptr;
    void* rt_handle = nullptr;
    bool probed = false;
    bool rt_probed = false;
    HalApiOps ops{};
    RuntimeStreamOps rt_ops{};

    ~HalLoader() {
        if (rt_handle != nullptr) {
            (void)dlclose(rt_handle);
            rt_handle = nullptr;
        }
        if (acl_handle != nullptr) {
            (void)dlclose(acl_handle);
            acl_handle = nullptr;
        }
        if (handle != nullptr) {
            (void)dlclose(handle);
            handle = nullptr;
        }
    }
};

HalLoader& GetHalLoader() {
    static HalLoader loader;
    return loader;
}

template <typename Fn>
Fn LoadSym(void* handle, const char* name) {
    Fn sym = reinterpret_cast<Fn>(dlsym(handle, name));
    (void)dlerror();
    return sym;
}

template <typename Fn>
Fn LoadSymWithFallback(void* handle, const char* name) {
    Fn sym = LoadSym<Fn>(RTLD_DEFAULT, name);
    if (sym == nullptr && handle != nullptr) {
        sym = LoadSym<Fn>(handle, name);
    }
    return sym;
}

const RuntimeStreamOps* ResolveRuntimeStreamOps() {
    HalLoader& ldr = GetHalLoader();
    std::lock_guard<std::mutex> lock(ldr.mu);
    if (!ldr.rt_probed) {
        ldr.rt_probed = true;
        ldr.acl_handle = dlopen(kLibAscendClSo, RTLD_LAZY | RTLD_NOLOAD);
        if (ldr.acl_handle == nullptr) {
            (void)dlerror();
        }
        ldr.rt_handle = dlopen(kLibRuntimeSo, RTLD_NOW);
        if (ldr.rt_handle == nullptr) {
            (void)dlerror();
        }
        ldr.rt_ops.acl_stream_create =
            LoadSymWithFallback<decltype(ldr.rt_ops.acl_stream_create)>(
                ldr.acl_handle, "aclrtCreateStreamWithConfig");
        ldr.rt_ops.acl_stream_destroy =
            LoadSymWithFallback<decltype(ldr.rt_ops.acl_stream_destroy)>(
                ldr.acl_handle, "aclrtDestroyStream");
        ldr.rt_ops.acl_stream_abort =
            LoadSymWithFallback<decltype(ldr.rt_ops.acl_stream_abort)>(
                ldr.acl_handle, "aclrtStreamAbort");
        ldr.rt_ops.acl_stream_get_id =
            LoadSymWithFallback<decltype(ldr.rt_ops.acl_stream_get_id)>(
                ldr.acl_handle, "aclrtStreamGetId");
        ldr.rt_ops.acl_ctx_get =
            LoadSymWithFallback<decltype(ldr.rt_ops.acl_ctx_get)>(
                ldr.acl_handle, "aclrtGetCurrentContext");
        ldr.rt_ops.acl_ctx_set =
            LoadSymWithFallback<decltype(ldr.rt_ops.acl_ctx_set)>(
                ldr.acl_handle, "aclrtSetCurrentContext");
        ldr.rt_ops.acl_get_device =
            LoadSymWithFallback<decltype(ldr.rt_ops.acl_get_device)>(
                ldr.acl_handle, "aclrtGetDevice");
        ldr.rt_ops.acl_host_register_v2 =
            LoadSymWithFallback<decltype(ldr.rt_ops.acl_host_register_v2)>(
                ldr.acl_handle, "aclrtHostRegisterV2");
        ldr.rt_ops.acl_host_register =
            LoadSymWithFallback<decltype(ldr.rt_ops.acl_host_register)>(
                ldr.acl_handle, "aclrtHostRegister");
        ldr.rt_ops.acl_host_unregister =
            LoadSymWithFallback<decltype(ldr.rt_ops.acl_host_unregister)>(
                ldr.acl_handle, "aclrtHostUnregister");
        ldr.rt_ops.rt_stream_get_sqid =
            LoadSymWithFallback<decltype(ldr.rt_ops.rt_stream_get_sqid)>(
                ldr.rt_handle, "rtStreamGetSqid");
        ldr.rt_ops.rt_stream_get_cqid =
            LoadSymWithFallback<decltype(ldr.rt_ops.rt_stream_get_cqid)>(
                ldr.rt_handle, "rtStreamGetCqid");
    }
    return &ldr.rt_ops;
}

bool HasRuntimeStreamOps(const RuntimeStreamOps* ops) {
    return ops != nullptr && ops->acl_stream_create != nullptr &&
           ops->acl_stream_destroy != nullptr &&
           ops->acl_stream_get_id != nullptr &&
           ops->rt_stream_get_sqid != nullptr &&
           ops->rt_stream_get_cqid != nullptr;
}

const HalApiOps* ResolveHalOps() {
    HalLoader& ldr = GetHalLoader();
    std::lock_guard<std::mutex> lock(ldr.mu);
    if (!ldr.probed) {
        ldr.probed = true;
        ldr.handle = dlopen(kLibAscendHalSo, RTLD_NOW);
        if (ldr.handle != nullptr) {
            ldr.ops.jetty_create = LoadSym<decltype(ldr.ops.jetty_create)>(
                ldr.handle, "halAsyncDmaJettyCreate");
            ldr.ops.jetty_destroy = LoadSym<decltype(ldr.ops.jetty_destroy)>(
                ldr.handle, "halAsyncDmaJettyDestroy");
            ldr.ops.jetty_query = LoadSym<decltype(ldr.ops.jetty_query)>(
                ldr.handle, "halAsyncDmaJettyQuery");
            ldr.ops.wqe_convert = LoadSym<decltype(ldr.ops.wqe_convert)>(
                ldr.handle, "halAsyncDmaWqeConvert");
            ldr.ops.jetty_wqe_fill = LoadSym<decltype(ldr.ops.jetty_wqe_fill)>(
                ldr.handle, "halAsyncDmaJettyWqeFill");

            ldr.ops.res_alloc = LoadSym<decltype(ldr.ops.res_alloc)>(
                ldr.handle, "halResourceIdAlloc");
            ldr.ops.res_free = LoadSym<decltype(ldr.ops.res_free)>(
                ldr.handle, "halResourceIdFree");
            ldr.ops.res_config = LoadSym<decltype(ldr.ops.res_config)>(
                ldr.handle, "halResourceConfig");
            ldr.ops.sqcq_alloc = LoadSym<decltype(ldr.ops.sqcq_alloc)>(
                ldr.handle, "halSqCqAllocate");
            ldr.ops.sqcq_free = LoadSym<decltype(ldr.ops.sqcq_free)>(
                ldr.handle, "halSqCqFree");
            ldr.ops.sqcq_query = LoadSym<decltype(ldr.ops.sqcq_query)>(
                ldr.handle, "halSqCqQuery");
            ldr.ops.sq_task_send = LoadSym<decltype(ldr.ops.sq_task_send)>(
                ldr.handle, "halSqTaskSend");
            ldr.ops.cq_report_recv = LoadSym<decltype(ldr.ops.cq_report_recv)>(
                ldr.handle, "halCqReportRecv");
            ldr.ops.mem_alloc = LoadSym<decltype(ldr.ops.mem_alloc)>(
                ldr.handle, "halMemAlloc");
            ldr.ops.mem_free = LoadSym<decltype(ldr.ops.mem_free)>(
                ldr.handle, "halMemFree");
            ldr.ops.mem_get_attr = LoadSym<decltype(ldr.ops.mem_get_attr)>(
                ldr.handle, "drvMemGetAttribute");
            ldr.ops.host_register = LoadSym<decltype(ldr.ops.host_register)>(
                ldr.handle, "halHostRegister");
            ldr.ops.host_unregister =
                LoadSym<decltype(ldr.ops.host_unregister)>(
                    ldr.handle, "halHostUnregister");

            ldr.ops.memcpy_batch = LoadSym<decltype(ldr.ops.memcpy_batch)>(
                ldr.handle, "halMemcpyBatch");
        }
    }
    return ldr.handle != nullptr ? &ldr.ops : nullptr;
}

bool HasUbDmaOps(const HalApiOps* ops) {
    return ops != nullptr && ops->jetty_create != nullptr &&
           ops->jetty_destroy != nullptr && ops->jetty_query != nullptr &&
           ops->wqe_convert != nullptr && ops->jetty_wqe_fill != nullptr &&
           ops->res_alloc != nullptr && ops->res_free != nullptr &&
           ops->res_config != nullptr && ops->sqcq_alloc != nullptr &&
           ops->sqcq_free != nullptr && ops->sqcq_query != nullptr &&
           ops->sq_task_send != nullptr && ops->cq_report_recv != nullptr;
}

size_t ResolveParallelShards() {
    const char* env = std::getenv("MC_HAL_COPY_STREAMS");
    if (env == nullptr || env[0] == '\0') {
        env = std::getenv("HIXL_LOCAL_COPY_STREAMS");
    }
    if (env == nullptr || env[0] == '\0') {
        return kDefaultParallelShards;
    }
    char* end = nullptr;
    const unsigned long parsed = std::strtoul(env, &end, 10);
    if (end == env || *end != '\0' || parsed == 0UL) {
        return kDefaultParallelShards;
    }
    return std::min<size_t>(parsed, HalLocalCopyEngine::kMaxParallelShards);
}

}  // namespace

struct HalLocalCopyEngine::Slot {
    int32_t device_id{-1};
    const HalApiOps* ops{nullptr};
    const RuntimeStreamOps* rt_ops{nullptr};
    bool ready{false};

    // TS SQ / CQ resources
    void* acl_stream{nullptr};
    void* acl_ctx{nullptr};
    uint32_t stream_id{UINT32_MAX};
    uint32_t sq_id{0U};
    uint32_t cq_id{0U};
    uint32_t sq_depth{kSqcqDepth};
    bool sqcq_allocated{false};
    uint32_t logic_sq_id{0U};
    uint32_t logic_cq_id{0U};
    bool logic_cq_allocated{false};
    void* stack_ptr{nullptr};
    uint32_t sq_head{0U};
    uint32_t sq_tail{0U};
    uint16_t last_task_id{0U};

    // UB DMA Jetty resources
    HalAsyncJettyHandle* jetty_handle{nullptr};
    uint32_t die_id{0U};
    uint32_t func_id{0U};
    uint32_t jetty_id{0U};
    uint32_t jetty_depth{0U};
    uint32_t jetty_write_idx{0U};

    // Reusable per-slot staging buffers
    std::vector<uint64_t> srcs;
    std::vector<uint64_t> dsts;
    std::vector<uint64_t> lens;
    std::vector<size_t> batch_sizes;
    std::vector<uint8_t> wqe_staging;

    ~Slot() { Destroy(); }

    void Destroy() {
        const uint32_t dev = static_cast<uint32_t>(device_id);
        if (ops != nullptr && device_id >= 0 && jetty_handle != nullptr) {
            HalAsyncJettyDestroyPara para{};
            para.jettyHandle = jetty_handle;
            (void)ops->jetty_destroy(dev, &para);
            jetty_handle = nullptr;
        }
        if (acl_stream != nullptr && rt_ops != nullptr &&
            rt_ops->acl_stream_destroy != nullptr) {
            void* saved_ctx = nullptr;
            bool ctx_changed = false;
            if (acl_ctx != nullptr && rt_ops->acl_ctx_get != nullptr &&
                rt_ops->acl_ctx_set != nullptr) {
                (void)rt_ops->acl_ctx_get(&saved_ctx);
                if (saved_ctx != acl_ctx) {
                    (void)rt_ops->acl_ctx_set(acl_ctx);
                    ctx_changed = true;
                }
            }
            if (rt_ops->acl_stream_abort != nullptr) {
                (void)rt_ops->acl_stream_abort(acl_stream);
            }
            (void)rt_ops->acl_stream_destroy(acl_stream);
            if (ctx_changed && saved_ctx != nullptr) {
                (void)rt_ops->acl_ctx_set(saved_ctx);
            }
            acl_stream = nullptr;
            acl_ctx = nullptr;
            stream_id = UINT32_MAX;
        } else if (ops != nullptr && device_id >= 0) {
            if (sqcq_allocated) {
                HalSqCqFreeInfo info{};
                info.type = kDrvNormalType;
                info.tsId = 0U;
                info.sqId = sq_id;
                info.cqId = cq_id;
                (void)ops->sqcq_free(dev, &info);
                sqcq_allocated = false;
            }
            if (logic_cq_allocated) {
                HalSqCqFreeInfo info{};
                info.type = kDrvLogicType;
                info.tsId = 0U;
                info.sqId = logic_sq_id;
                info.cqId = logic_cq_id;
                (void)ops->sqcq_free(dev, &info);
                logic_cq_allocated = false;
            }
            if (stream_id != UINT32_MAX) {
                HalResourceIdInputInfo res{};
                res.type = kDrvStreamId;
                res.tsId = 0U;
                res.resourceId = stream_id;
                (void)ops->res_free(dev, &res);
                stream_id = UINT32_MAX;
            }
            if (stack_ptr != nullptr && ops->mem_free != nullptr) {
                (void)ops->mem_free(stack_ptr);
                stack_ptr = nullptr;
            }
        }
        ready = false;
        sq_depth = kSqcqDepth;
        sq_head = 0U;
        sq_tail = 0U;
        last_task_id = 0U;
        jetty_depth = 0U;
        jetty_write_idx = 0U;
    }

    bool TryInitRuntimeStream(uint32_t dev, const RuntimeStreamOps* r_ops,
                              void* active_ctx, bool strict_mode) {
        if (!HasRuntimeStreamOps(r_ops) || active_ctx == nullptr) {
            return false;
        }
        if (r_ops->acl_ctx_set != nullptr) {
            (void)r_ops->acl_ctx_set(active_ctx);
        }
        void* stm = nullptr;
        int32_t acl_ret = r_ops->acl_stream_create(&stm, 0U, kAclStreamFastFlags);
        if (acl_ret != 0 || stm == nullptr) {
            stm = nullptr;
            acl_ret = r_ops->acl_stream_create(&stm, 0U, 0U);
        }
        if (acl_ret != 0 || stm == nullptr) {
            if (strict_mode) {
                LOG(WARNING) << "aclrtCreateStreamWithConfig failed dev=" << dev
                             << " ret=" << acl_ret << ", falling back to HAL SQCQ";
            }
            return false;
        }

        int32_t stm_id = -1;
        uint32_t q_sq_id = 0U;
        uint32_t q_cq_id = 0U;
        uint32_t q_logic_cq_id = 0U;
        const int32_t id_ret = r_ops->acl_stream_get_id(stm, &stm_id);
        const int32_t sq_ret = r_ops->rt_stream_get_sqid(stm, &q_sq_id);
        const int32_t cq_ret =
            r_ops->rt_stream_get_cqid(stm, &q_cq_id, &q_logic_cq_id);
        if (id_ret != 0 || stm_id < 0 || sq_ret != 0 || cq_ret != 0) {
            if (strict_mode) {
                LOG(WARNING) << "Runtime stream SQ/CQ query failed dev=" << dev
                             << " id_ret=" << id_ret << " sq_ret=" << sq_ret
                             << " cq_ret=" << cq_ret
                             << ", falling back to HAL SQCQ";
            }
            (void)r_ops->acl_stream_destroy(stm);
            return false;
        }

        acl_stream = stm;
        acl_ctx = active_ctx;
        rt_ops = r_ops;
        stream_id = static_cast<uint32_t>(stm_id);
        sq_id = q_sq_id;
        cq_id = q_cq_id;
        logic_cq_id = q_logic_cq_id;
        sq_depth = kSqcqDepth;

        HalSqCqQueryInfo depth_q{};
        depth_q.type = kDrvNormalType;
        depth_q.tsId = 0U;
        depth_q.sqId = sq_id;
        depth_q.prop = kDrvSqcqPropSqDepth;
        if (ops->sqcq_query(dev, &depth_q) == kDrvErrorNone &&
            depth_q.value[0] > 0U && depth_q.value[0] <= 65536U) {
            sq_depth = depth_q.value[0];
        }

        sq_head = 0U;
        sq_tail = 0U;
        HalSqCqQueryInfo head_q{};
        head_q.type = kDrvNormalType;
        head_q.tsId = 0U;
        head_q.sqId = sq_id;
        head_q.prop = kDrvSqcqPropSqHead;
        if (ops->sqcq_query(dev, &head_q) == kDrvErrorNone) {
            const uint32_t head = head_q.value[0] & 0xFFFFU;
            if (head < sq_depth) {
                sq_head = head;
                sq_tail = head;
            }
        }
        last_task_id = 0U;
        ready = true;
        return true;
    }

    HalCopyStatus EnsureReady(int32_t dev_id, const HalApiOps* api_ops,
                              const RuntimeStreamOps* r_ops, void* active_ctx,
                              bool strict_mode) {
        if (ready) {
            return HalCopyStatus::kSuccess;
        }
        if (!HasUbDmaOps(api_ops) || dev_id < 0) {
            if (strict_mode) {
                LOG(ERROR) << "HAL UBDMA symbols unavailable or invalid dev="
                           << dev_id;
                return HalCopyStatus::kFailed;
            }
            return HalCopyStatus::kUnsupported;
        }
        device_id = dev_id;
        ops = api_ops;
        rt_ops = r_ops;
        const uint32_t dev = static_cast<uint32_t>(dev_id);
        auto fail_init = [this, strict_mode](const char* api_name,
                                             int32_t ret_val) {
            if (strict_mode) {
                LOG(ERROR) << "HAL " << api_name << " failed dev=" << device_id
                           << " ret=0x" << std::hex << ret_val << std::dec
                           << " (" << ret_val << ")";
            } else {
                VLOG(1) << "HAL " << api_name
                        << " unsupported dev=" << device_id << " ret=0x"
                        << std::hex << ret_val << std::dec;
            }
            Destroy();
            return strict_mode ? HalCopyStatus::kFailed
                               : HalCopyStatus::kUnsupported;
        };

        HalAsyncDmaJettyCreateIn j_in{};
        j_in.jettyType = kDrvAsyncDmaJettyTypeNormal;
        j_in.piMode = kDrvAsyncDmaJettyPiModeRelatively;
        j_in.dir = kTrsAsyncJettyHostDevice;
        uint32_t depth = kUbDmaPreferredJettyDepth;
        j_in.depth = depth;
        HalAsyncDmaJettyCreateOut j_out{};
        int32_t ret = ops->jetty_create(dev, &j_in, &j_out);
        if (ret != kDrvErrorNone && depth > kUbDmaFallbackJettyDepth) {
            depth = kUbDmaFallbackJettyDepth;
            j_in.depth = depth;
            j_out = {};
            ret = ops->jetty_create(dev, &j_in, &j_out);
        }
        if (ret != kDrvErrorNone || j_out.jettyHandle == nullptr) {
            return fail_init("halAsyncDmaJettyCreate", ret);
        }
        jetty_handle = j_out.jettyHandle;
        jetty_depth = depth;
        jetty_write_idx = 0U;

        HalAsyncDmaJettyQueryIn q_in{};
        q_in.jettyHandle = jetty_handle;
        HalAsyncDmaJettyQueryOut q_out{};
        ret = ops->jetty_query(dev, &q_in, &q_out);
        if (ret != kDrvErrorNone) {
            return fail_init("halAsyncDmaJettyQuery", ret);
        }
        die_id = q_out.dieId;
        func_id = q_out.funcId;
        jetty_id = q_out.jettyId;

        if (TryInitRuntimeStream(dev, r_ops, active_ctx, strict_mode)) {
            return HalCopyStatus::kSuccess;
        }

        HalResourceIdInputInfo res_in{};
        HalResourceIdOutputInfo res_out{};
        res_in.type = kDrvStreamId;
        res_in.tsId = 0U;
        ret = ops->res_alloc(dev, &res_in, &res_out);
        if (ret != kDrvErrorNone) {
            return fail_init("halResourceIdAlloc(STREAM)", ret);
        }
        stream_id = res_out.resourceId;

        HalSqCqInputInfo sq_in{};
        HalSqCqOutputInfo sq_out{};
        sq_in.type = kDrvNormalType;
        sq_in.tsId = 0U;
        sq_in.sqeSize = 64U;
        sq_in.cqeSize = 32U;
        sq_in.sqeDepth = kSqcqDepth;
        sq_in.cqeDepth = kSqcqDepth;
        auto* sinfo = reinterpret_cast<HalStreamAllocInfo*>(sq_in.info);
        sinfo->streamId = stream_id;
        sinfo->priority = 0U;
        sinfo->satMode = 1U;
        sinfo->threadDisableFlag = 1U;
        sinfo->shareSqId = UINT32_MAX;

        HalRtStreamInfoExMsg info_ex{};
        if (ops->mem_alloc != nullptr) {
            const uint64_t stack_size =
                72ULL * 64ULL * (kRtKisSimtWarpStkSize + kRtKisSimtDvgWarpStkSize) +
                kRtStkAlignLen;
            const uint64_t drv_flag = 0x700000000920400ULL | dev;
            const int32_t mem_ret =
                ops->mem_alloc(&stack_ptr, stack_size, drv_flag);
            if (mem_ret == kDrvErrorNone && stack_ptr != nullptr) {
                uint64_t aligned = reinterpret_cast<uint64_t>(stack_ptr);
                aligned = (aligned + kRtStkAlignLen - 1ULL) / kRtStkAlignLen *
                          kRtStkAlignLen;
                info_ex.body.kisSimtStkBaseAddrLow =
                    static_cast<uint32_t>(aligned & 0xFFFFFFFFULL);
                info_ex.body.kisSimtStkBaseAddrHigh =
                    static_cast<uint16_t>(aligned >> 32U);
                info_ex.body.kisSimtWarpStkSize =
                    static_cast<uint32_t>(kRtKisSimtWarpStkSize);
                info_ex.body.kisSimtDvgWarpStkSize =
                    static_cast<uint32_t>(kRtKisSimtDvgWarpStkSize);
                sq_in.ext_info = &info_ex;
                sq_in.ext_info_len = sizeof(info_ex);
            }
        }
        ret = ops->sqcq_alloc(dev, &sq_in, &sq_out);
        if (ret != kDrvErrorNone && sq_in.ext_info != nullptr) {
            sq_in.ext_info = nullptr;
            sq_in.ext_info_len = 0U;
            ret = ops->sqcq_alloc(dev, &sq_in, &sq_out);
        }
        if (ret != kDrvErrorNone) {
            return fail_init("halSqCqAllocate(NORMAL)", ret);
        }
        sq_id = sq_out.sqId;
        cq_id = sq_out.cqId;
        sq_depth = kSqcqDepth;
        sqcq_allocated = true;

        HalSqCqInputInfo logic_in{};
        HalSqCqOutputInfo logic_out{};
        logic_in.type = kDrvLogicType;
        logic_in.tsId = 0U;
        logic_in.cqeSize = sizeof(HalLogicCqReport);
        logic_in.cqeDepth = kLogicCqDepth;
        logic_in.cqId = 65535U;
        logic_in.info[0] = stream_id;
        const long tid = syscall(SYS_gettid);
        if (tid >= 0) {
            logic_in.info[1] = static_cast<uint32_t>(tid);
        }
        ret = ops->sqcq_alloc(dev, &logic_in, &logic_out);
        if (ret != kDrvErrorNone) {
            return fail_init("halSqCqAllocate(LOGIC)", ret);
        }
        logic_sq_id = logic_out.sqId;
        logic_cq_id = logic_out.cqId;
        logic_cq_allocated = true;

        HalResourceIdInputInfo bind_res{};
        bind_res.type = kDrvStreamId;
        bind_res.tsId = 0U;
        bind_res.resourceId = stream_id;
        HalResourceConfigInfo bind_cfg{};
        bind_cfg.prop = kDrvStreamBindLogicCq;
        bind_cfg.value[0] = logic_cq_id;
        ret = ops->res_config(dev, &bind_res, &bind_cfg);
        if (ret != kDrvErrorNone) {
            return fail_init("halResourceConfig(BIND_LOGIC_CQ)", ret);
        }

        sq_head = 0U;
        sq_tail = 0U;
        last_task_id = 0U;
        ready = true;
        return HalCopyStatus::kSuccess;
    }

    bool FillJettyRingWrapped(const uint8_t* wqe_data, uint32_t wqe_cnt) {
        const uint32_t dev = static_cast<uint32_t>(device_id);
        const uint64_t total_bytes = static_cast<uint64_t>(wqe_cnt) * kUbDmaWqeSize;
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
            LOG(ERROR) << "HAL halAsyncDmaJettyWqeFill failed dev=" << dev
                       << " ret=0x" << std::hex << ret << std::dec;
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
                LOG(ERROR) << "HAL halAsyncDmaJettyWqeFill wrap failed dev="
                           << dev << " ret=0x" << std::hex << ret << std::dec;
                return false;
            }
        }
        jetty_write_idx = (jetty_write_idx + wqe_cnt) % jetty_depth;
        return true;
    }

    bool ConvertAndFillBatch(size_t& elem_idx, uint32_t max_wqes,
                             uint32_t& out_wqe_cnt,
                             bool& out_unregistered_mem) {
        out_unregistered_mem = false;
        const uint32_t cap = jetty_depth - 1U;
        const uint32_t max_round_wqes =
            (max_wqes > 0U && max_wqes < cap) ? max_wqes : cap;
        const size_t staging_bytes =
            static_cast<size_t>(max_round_wqes) * kUbDmaWqeSize;
        if (wqe_staging.size() < staging_bytes) {
            wqe_staging.resize(staging_bytes);
        }

        HalAsyncDmaWqeInputPara in{};
        in.wqeType = kDrvAsyncDmaTypeBatch;
        in.wqeBuffer = wqe_staging.data();
        in.wqeBufferLen = staging_bytes;
        in.batch.dst = dsts.data() + elem_idx;
        in.batch.src = srcs.data() + elem_idx;
        in.batch.len = lens.data() + elem_idx;
        in.batch.count = srcs.size() - elem_idx;

        HalAsyncDmaWqeOutputPara out{};
        const uint32_t dev = static_cast<uint32_t>(device_id);
        const int32_t ret = ops->wqe_convert(dev, &in, &out);
        if (ret == kDrvErrorUninit) {
            LOG_FIRST_N(WARNING, 3)
                << "HAL halAsyncDmaWqeConvert hit unregistered host mem "
                   "(DRV_ERROR_UNINIT=9) dev="
                << dev << " count=" << in.batch.count
                << ", falling back to ACL stream copy";
            out_unregistered_mem = true;
            return false;
        }
        if (ret != kDrvErrorNone || out.wqeCnt == 0U ||
            out.wqeCnt > max_round_wqes ||
            (out.fixedCnt == 0ULL && out.fixedSize == 0ULL)) {
            LOG(ERROR) << "HAL halAsyncDmaWqeConvert failed dev=" << dev
                       << " ret=0x" << std::hex << ret << std::dec
                       << " wqeCnt=" << out.wqeCnt
                       << " fixedCnt=" << out.fixedCnt;
            return false;
        }
        if (!FillJettyRingWrapped(wqe_staging.data(), out.wqeCnt)) {
            return false;
        }
        elem_idx += static_cast<size_t>(out.fixedCnt);
        if (elem_idx < srcs.size() && out.fixedSize > 0ULL) {
            if (out.fixedSize >= lens[elem_idx]) {
                LOG(ERROR) << "HAL partial UB DMA WQE size mismatch";
                return false;
            }
            srcs[elem_idx] += out.fixedSize;
            dsts[elem_idx] += out.fixedSize;
            lens[elem_idx] -= out.fixedSize;
        }
        out_wqe_cnt = out.wqeCnt;
        return true;
    }

    bool SubmitDoorbellSqe(uint16_t pi_value, int32_t timeout_ms,
                           bool emit_cqe) {
        StarsSqe sqe{};
        const uint16_t task_id = static_cast<uint16_t>(sq_tail);
        sqe.words[0] =
            static_cast<uint32_t>(kStarsSqeTypeUbDma) |
            (emit_cqe ? (1U << 11U) : 0U);
        sqe.words[1] =
            (stream_id & 0xFFFFU) | (static_cast<uint32_t>(task_id) << 16U);
        sqe.words[2] = 0x3U;  // StarsV2 UBDMA DB mode=1, doorbellNum=1
        sqe.words[3] = static_cast<uint32_t>(kA5DefaultCredit) << 16U;
        sqe.words[4] =
            (jetty_id & 0xFFFFU) | ((func_id & 0x7FU) << 25U);
        sqe.words[5] =
            static_cast<uint32_t>(pi_value) | ((die_id & 0x1U) << 31U);

        HalTaskSendInfo info{};
        info.type = kDrvNormalType;
        info.tsId = 0U;
        info.sqId = sq_id;
        info.timeout = timeout_ms;
        info.sqe_addr = reinterpret_cast<uint8_t*>(&sqe);
        info.sqe_num = 1U;
        const int32_t ret =
            ops->sq_task_send(static_cast<uint32_t>(device_id), &info);
        if (ret != kDrvErrorNone) {
            LOG(ERROR) << "HAL halSqTaskSend(UBDMA) failed dev=" << device_id
                       << " sq=" << sq_id << " ret=0x" << std::hex << ret
                       << std::dec << " (" << ret << ")";
            return false;
        }
        last_task_id = task_id;
        const uint32_t sent_pos = info.pos < sq_depth ? info.pos : sq_tail;
        sq_tail = (sent_pos + 1U) % sq_depth;
        return true;
    }

    bool DrainCqErrors(uint32_t& last_task, bool force_poll) {
        const uint32_t dev = static_cast<uint32_t>(device_id);
        HalSqCqQueryInfo cqe_q{};
        cqe_q.type = kDrvNormalType;
        cqe_q.tsId = 0U;
        cqe_q.sqId = sq_id;
        cqe_q.prop = kDrvSqcqPropSqCqeStatus;
        const int32_t cqe_ret = ops->sqcq_query(dev, &cqe_q);
        if (cqe_ret == kDrvErrorNone) {
            if (cqe_q.value[0] == 0U) {
                return true;
            }
        } else {
            // Hardware SQs without mapped shr_info return DRV_ERROR_NOT_SUPPORT
            // for DRV_SQCQ_PROP_SQ_CQE_STATUS; fall back to non-blocking Logic
            // CQ polling on explicit checks.
            if (cqe_ret != kDrvErrorNotSupport) {
                VLOG(1) << "HAL halSqCqQuery(SQ_CQE_STATUS) dev=" << device_id
                        << " sq=" << sq_id << " ret=0x" << std::hex << cqe_ret
                        << std::dec;
            }
            if (!force_poll) {
                return true;
            }
        }
        HalLogicCqReport reports[kCqeReportBatch]{};
        while (true) {
            HalReportRecvInfo recv{};
            recv.type = kDrvLogicType;
            recv.tsId = 0U;
            recv.cqId = logic_cq_id;
            recv.timeout = 0;
            recv.cqe_addr = reinterpret_cast<uint8_t*>(reports);
            recv.cqe_num = kCqeReportBatch;
            recv.stream_id = stream_id;
            recv.task_id = UINT16_MAX;
            const int32_t ret = ops->cq_report_recv(dev, &recv);
            if (ret == kDrvErrorWaitTimeout) {
                break;
            }
            if (ret != kDrvErrorNone || recv.report_cqe_num > kCqeReportBatch) {
                LOG(ERROR) << "HAL halCqReportRecv failed dev=" << device_id
                           << " ret=0x" << std::hex << ret << std::dec << " ("
                           << ret << ")";
                return false;
            }
            for (uint32_t i = 0U; i < recv.report_cqe_num; ++i) {
                last_task = reports[i].taskId;
                // For StarsV2 UBDMA/ASYNCDMA CQEs (rtStarsUbdmaStatus_t word3),
                // errorCode packs: [7:0]=status (0=OK), [9:8]=dieId0,
                // [11:10]=dieId1, [22:16]=functionId0, [30:24]=functionId1.
                // Only the low 8 bits indicate UBDMA completion status; upper
                // bits are non-zero whenever dieId0 or functionId0 is non-zero.
                const bool is_ubdma_cqe =
                    (reports[i].sqeType == kStarsSqeTypeUbDma ||
                     reports[i].sqeType == kStarsSqeTypeAsyncDma ||
                     reports[i].sqeType == 0U);
                const uint32_t cqe_err_status =
                    is_ubdma_cqe ? (reports[i].errorCode & kUbDmaCqeStatusMask)
                                 : reports[i].errorCode;
                const uint8_t cqe_err_type =
                    reports[i].errorType & kCqeErrorMask;
                if (cqe_err_status != 0U || cqe_err_type != 0U) {
                    LOG(ERROR) << "HAL UBDMA CQE error dev=" << device_id
                               << " stream=" << stream_id
                               << " sq=" << sq_id
                               << " task=" << reports[i].taskId
                               << " sqeType="
                               << static_cast<uint32_t>(reports[i].sqeType)
                               << " status=0x" << std::hex << cqe_err_status
                               << " rawErrCode=0x" << reports[i].errorCode
                               << " errType=0x"
                               << static_cast<uint32_t>(reports[i].errorType)
                               << " flags=0x" << reports[i].flags << std::dec;
                    return false;
                }
            }
            if (recv.report_cqe_num < kCqeReportBatch) {
                break;
            }
        }
        return true;
    }

    bool WaitForSqIdle(int32_t timeout_ms, bool had_cqe) {
        const uint32_t dev = static_cast<uint32_t>(device_id);
        const uint32_t eff_timeout =
            timeout_ms > 0 ? static_cast<uint32_t>(timeout_ms)
                           : kDefaultTimeoutMs;
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(eff_timeout);
        uint32_t spins = 0U;
        while (sq_head != sq_tail) {
            HalSqCqQueryInfo head_q{};
            head_q.type = kDrvNormalType;
            head_q.tsId = 0U;
            head_q.sqId = sq_id;
            head_q.prop = kDrvSqcqPropSqHead;
            const int32_t head_ret = ops->sqcq_query(dev, &head_q);
            uint32_t last_task = UINT16_MAX;
            if (head_ret == kDrvErrorNone) {
                const uint32_t head = head_q.value[0] & 0xFFFFU;
                if (head >= sq_depth) {
                    LOG(ERROR) << "HAL halSqCqQuery(SQ_HEAD) invalid dev="
                               << device_id << " sq=" << sq_id
                               << " raw_head=" << head_q.value[0];
                    return false;
                }
                sq_head = head;
                const bool idle = (sq_head == sq_tail);
                if (!DrainCqErrors(last_task, idle || ((spins & 0x3FU) == 0U))) {
                    return false;
                }
                if (idle) {
                    return true;
                }
            } else if (head_ret == kDrvErrorNotSupport && had_cqe) {
                if (!DrainCqErrors(last_task, true)) {
                    return false;
                }
                if (last_task == last_task_id) {
                    sq_head = sq_tail;
                    return true;
                }
            } else {
                LOG(ERROR) << "HAL halSqCqQuery(SQ_HEAD) failed dev="
                           << device_id << " sq=" << sq_id << " ret=0x"
                           << std::hex << head_ret << std::dec << " ("
                           << head_ret << ")";
                return false;
            }
            if (std::chrono::steady_clock::now() >= deadline) {
                LOG(ERROR) << "HAL UBDMA wait timed out dev=" << device_id
                           << " sq=" << sq_id << " sq_head=" << sq_head
                           << " sq_tail=" << sq_tail
                           << " last_task=" << last_task_id;
                return false;
            }
            if (++spins < 64U) {
                std::this_thread::yield();
            } else {
                std::this_thread::sleep_for(std::chrono::microseconds(1));
            }
        }
        return true;
    }

    HalCopyStatus RunUbDma(int32_t dev_id, const HalApiOps* api_ops,
                           const RuntimeStreamOps* r_ops, void* active_ctx,
                           adxl::TransferOp operation,
                           const std::vector<adxl::TransferOpDesc>& op_descs,
                           size_t begin, size_t end, int32_t timeout_ms,
                           bool strict_mode) {
        const auto init_ret =
            EnsureReady(dev_id, api_ops, r_ops, active_ctx, strict_mode);
        if (init_ret != HalCopyStatus::kSuccess) {
            return init_ret;
        }

        const size_t count = end - begin;
        srcs.resize(count);
        dsts.resize(count);
        lens.resize(count);
        const bool is_read = (operation == adxl::READ);
        for (size_t i = 0; i < count; ++i) {
            const auto& desc = op_descs[begin + i];
            srcs[i] = is_read ? desc.remote_addr : desc.local_addr;
            dsts[i] = is_read ? desc.local_addr : desc.remote_addr;
            lens[i] = desc.len;
        }

        const uint32_t ring_cap = jetty_depth - 1U;
        uint32_t ring_used = 0U;
        size_t elem_idx = 0U;
        bool first_chunk = true;
        const int32_t eff_timeout =
            timeout_ms > 0 ? timeout_ms
                           : static_cast<int32_t>(kDefaultTimeoutMs);

        while (elem_idx < count) {
            const uint32_t ring_avail = ring_cap - ring_used;
            const uint32_t budget =
                first_chunk ? std::min(kFirstChunkWqeBudget, ring_avail)
                            : ring_avail;
            first_chunk = false;

            uint32_t wqe_cnt = 0U;
            bool unregistered_mem = false;
            if (!ConvertAndFillBatch(elem_idx, budget, wqe_cnt,
                                     unregistered_mem)) {
                if (unregistered_mem) {
                    if (sq_head != sq_tail &&
                        !WaitForSqIdle(eff_timeout, false)) {
                        Destroy();
                        return HalCopyStatus::kFailed;
                    }
                    return HalCopyStatus::kUnregisteredMem;
                }
                Destroy();
                return HalCopyStatus::kFailed;
            }
            ring_used += wqe_cnt;
            const bool done = (elem_idx >= count);
            const bool need_drain = done || (ring_used >= ring_cap);
            if (!SubmitDoorbellSqe(static_cast<uint16_t>(wqe_cnt), eff_timeout,
                                   need_drain)) {
                Destroy();
                return HalCopyStatus::kFailed;
            }
            if (need_drain) {
                if (!WaitForSqIdle(eff_timeout, true)) {
                    Destroy();
                    return HalCopyStatus::kFailed;
                }
                ring_used = 0U;
                first_chunk = true;
            }
        }
        return HalCopyStatus::kSuccess;
    }

    HalCopyStatus RunHalBatch(const HalApiOps* api_ops,
                              adxl::TransferOp operation,
                              const std::vector<adxl::TransferOpDesc>& op_descs,
                              size_t begin, size_t end) {
        const size_t count = end - begin;
        srcs.resize(count);
        dsts.resize(count);
        batch_sizes.resize(count);
        const bool is_read = (operation == adxl::READ);
        for (size_t i = 0; i < count; ++i) {
            const auto& desc = op_descs[begin + i];
            srcs[i] = is_read ? desc.remote_addr : desc.local_addr;
            dsts[i] = is_read ? desc.local_addr : desc.remote_addr;
            batch_sizes[i] = desc.len;
        }

        size_t offset = 0U;
        while (offset < count) {
            const size_t chunk =
                std::min(count - offset, kHalMemcpyBatchMaxCount);
            const int32_t ret = api_ops->memcpy_batch(
                dsts.data() + offset, srcs.data() + offset,
                batch_sizes.data() + offset, chunk);
            if (ret != kDrvErrorNone) {
                LOG(ERROR) << "HAL halMemcpyBatch failed count=" << chunk
                           << " ret=0x" << std::hex << ret << std::dec << " ("
                           << ret << ")"
                           << (ret == kDrvErrorBusy
                                   ? " (DRV_ERROR_BUSY: sub-slices of pre-registered host memfd conflict with existing URMA segment; use MC_ASCEND_LOCAL_COPY_BACKEND=hal)"
                                   : "");
                return HalCopyStatus::kFailed;
            }
            offset += chunk;
        }
        return HalCopyStatus::kSuccess;
    }
};

struct HalLocalCopyEngine::DeviceState {
    explicit DeviceState(int32_t dev) : device_id(dev) {
        for (auto& slot : slots) {
            slot = std::make_unique<Slot>();
        }
    }

    ~DeviceState() { Destroy(); }

    void EnsureWorkers(size_t worker_count, const RuntimeStreamOps* r_ops,
                       void* active_ctx) {
        std::lock_guard<std::mutex> lock(worker_mu);
        if (stop) {
            return;
        }
        while (workers.size() < worker_count) {
            workers.emplace_back([this, r_ops, active_ctx]() {
                if (active_ctx != nullptr && r_ops != nullptr &&
                    r_ops->acl_ctx_set != nullptr) {
                    (void)r_ops->acl_ctx_set(active_ctx);
                }
                while (true) {
                    std::function<void()> task;
                    {
                        std::unique_lock<std::mutex> wlock(worker_mu);
                        worker_cv.wait(wlock, [this]() {
                            return stop || !tasks.empty();
                        });
                        if (stop && tasks.empty()) {
                            return;
                        }
                        task = std::move(tasks.front());
                        tasks.pop_front();
                    }
                    task();
                }
            });
        }
    }

    void EnqueueTask(std::function<void()> task) {
        {
            std::lock_guard<std::mutex> lock(worker_mu);
            tasks.emplace_back(std::move(task));
        }
        worker_cv.notify_one();
    }

    void Destroy() {
        std::vector<std::thread> to_join;
        {
            std::lock_guard<std::mutex> lock(worker_mu);
            stop = true;
            to_join.swap(workers);
        }
        worker_cv.notify_all();
        for (auto& w : to_join) {
            if (w.joinable()) {
                w.join();
            }
        }
        std::lock_guard<std::mutex> run_lock(run_mu);
        for (auto& slot : slots) {
            if (slot) {
                slot->Destroy();
            }
        }
    }

    template <typename SlotFn>
    HalCopyStatus RunParallel(size_t op_count, const RuntimeStreamOps* r_ops,
                              void* active_ctx, SlotFn&& run_slot) {
        static const size_t kConfiguredShards = ResolveParallelShards();
        size_t shard_count = 1U;
        if (op_count >= kMinOpsForParallel && kConfiguredShards > 1U) {
            shard_count = std::min(
                {kConfiguredShards, op_count / kMinOpsPerShard,
                 kMaxParallelShards});
            shard_count = std::max<size_t>(shard_count, 1U);
        }

        if (shard_count == 1U) {
            return run_slot(*slots[0], 0U, op_count);
        }

        EnsureWorkers(shard_count - 1U, r_ops, active_ctx);
        std::array<HalCopyStatus, kMaxParallelShards> statuses{};
        statuses.fill(HalCopyStatus::kSuccess);
        std::mutex done_mu;
        std::condition_variable done_cv;
        size_t pending = shard_count - 1U;

        const size_t base_chunk = op_count / shard_count;
        const size_t remainder = op_count % shard_count;
        size_t offset = base_chunk + (0U < remainder ? 1U : 0U);
        for (size_t s = 1U; s < shard_count; ++s) {
            const size_t begin = offset;
            const size_t len = base_chunk + (s < remainder ? 1U : 0U);
            offset += len;
            Slot* slot = slots[s].get();
            EnqueueTask(
                [&run_slot, slot, begin, len, &statuses, &done_mu, &done_cv,
                 &pending, s]() {
                    statuses[s] = run_slot(*slot, begin, begin + len);
                    {
                        std::lock_guard<std::mutex> lk(done_mu);
                        --pending;
                    }
                    done_cv.notify_one();
                });
        }

        const size_t shard0_end = base_chunk + (0U < remainder ? 1U : 0U);
        statuses[0] = run_slot(*slots[0], 0U, shard0_end);

        {
            std::unique_lock<std::mutex> lk(done_mu);
            done_cv.wait(lk, [&pending]() { return pending == 0U; });
        }
        for (size_t s = 0U; s < shard_count; ++s) {
            if (statuses[s] != HalCopyStatus::kSuccess) {
                return statuses[s];
            }
        }
        return HalCopyStatus::kSuccess;
    }

    int32_t device_id{-1};
    std::mutex run_mu;
    std::array<std::unique_ptr<Slot>, kMaxParallelShards> slots;

    std::mutex worker_mu;
    std::condition_variable worker_cv;
    std::deque<std::function<void()>> tasks;
    std::vector<std::thread> workers;
    bool stop{false};
};

HalLocalCopyEngine::~HalLocalCopyEngine() { Finalize(); }

void HalLocalCopyEngine::Finalize() {
    std::shared_ptr<DeviceState> state;
    {
        std::lock_guard<std::mutex> lock(mu_);
        state = std::move(device_state_);
        device_id_ = -1;
    }
    if (state) {
        state->Destroy();
    }
}

std::shared_ptr<HalLocalCopyEngine::DeviceState>
HalLocalCopyEngine::GetOrCreateDeviceState(int32_t device_id) {
    std::lock_guard<std::mutex> lock(mu_);
    if (device_state_ && device_id_ == device_id) {
        return device_state_;
    }
    if (device_state_) {
        device_state_->Destroy();
    }
    device_id_ = device_id;
    device_state_ = std::make_shared<DeviceState>(device_id);
    return device_state_;
}

HalCopyStatus HalLocalCopyEngine::CopySync(
    int32_t device_id, adxl::LocalCopyDirection direction,
    adxl::TransferOp operation, const std::vector<adxl::TransferOpDesc>& op_descs,
    int32_t timeout_ms, HalCopyMode mode, bool strict_mode) {
    if (device_id < 0 || op_descs.empty() ||
        (direction != adxl::LOCAL_COPY_H2D &&
         direction != adxl::LOCAL_COPY_D2H)) {
        return HalCopyStatus::kFailed;
    }
    if (mode == HalCopyMode::kHalBatch) {
        return CopyWithHalBatch(device_id, operation, op_descs, strict_mode);
    }
    return CopyWithUbDma(device_id, direction, operation, op_descs, timeout_ms,
                         strict_mode);
}

HalCopyStatus HalLocalCopyEngine::CopyWithUbDma(
    int32_t device_id, adxl::LocalCopyDirection direction,
    adxl::TransferOp operation, const std::vector<adxl::TransferOpDesc>& op_descs,
    int32_t timeout_ms, bool strict_mode) {
    const HalApiOps* ops = ResolveHalOps();
    if (!HasUbDmaOps(ops)) {
        if (strict_mode) {
            LOG(ERROR) << "HAL UBDMA symbols missing in libascend_hal.so";
            return HalCopyStatus::kFailed;
        }
        return HalCopyStatus::kUnsupported;
    }

    // Pre-check host pointers via drvMemGetAttribute before invoking
    // halAsyncDmaWqeConvert so unregistered user-malloc/mmap memory
    // (DV_MEM_USER_MALLOC=128) cleanly falls back without triggering driver
    // trs_err logs or partial parallel shard execution.
    if (ops->mem_get_attr != nullptr && !op_descs.empty()) {
        const bool is_read = (operation == adxl::READ);
        const bool host_is_src = (direction == adxl::LOCAL_COPY_H2D);
        auto host_va_of = [is_read, host_is_src](
                              const adxl::TransferOpDesc& desc) -> uint64_t {
            const uint64_t src = is_read ? desc.remote_addr : desc.local_addr;
            const uint64_t dst = is_read ? desc.local_addr : desc.remote_addr;
            return host_is_src ? src : dst;
        };
        const uint64_t first_host_va = host_va_of(op_descs.front());
        const uint64_t last_host_va = host_va_of(op_descs.back());
        const uint64_t check_vas[2] = {first_host_va, last_host_va};
        const size_t check_cnt = (last_host_va == first_host_va) ? 1U : 2U;
        for (size_t i = 0U; i < check_cnt; ++i) {
            HalDvAttribute attr{};
            if (ops->mem_get_attr(check_vas[i], &attr) == kDrvErrorNone &&
                attr.memType == kDvMemUserMalloc) {
                LOG_FIRST_N(WARNING, 3)
                    << "HAL UBDMA skipped unregistered host mem "
                       "(DV_MEM_USER_MALLOC=128) dev="
                    << device_id << " va=0x" << std::hex << check_vas[i]
                    << std::dec << ", falling back to ACL stream copy";
                return HalCopyStatus::kUnregisteredMem;
            }
        }
    }

    const RuntimeStreamOps* r_ops = ResolveRuntimeStreamOps();
    void* active_ctx = nullptr;
    if (r_ops != nullptr && r_ops->acl_ctx_get != nullptr) {
        (void)r_ops->acl_ctx_get(&active_ctx);
    }

    auto state = GetOrCreateDeviceState(device_id);
    std::lock_guard<std::mutex> run_lock(state->run_mu);
    return state->RunParallel(
        op_descs.size(), r_ops, active_ctx,
        [device_id, ops, r_ops, active_ctx, operation, &op_descs, timeout_ms,
         strict_mode](Slot& slot, size_t begin, size_t end) {
            return slot.RunUbDma(device_id, ops, r_ops, active_ctx, operation,
                                 op_descs, begin, end, timeout_ms, strict_mode);
        });
}

HalCopyStatus HalLocalCopyEngine::CopyWithHalBatch(
    int32_t device_id, adxl::TransferOp operation,
    const std::vector<adxl::TransferOpDesc>& op_descs, bool strict_mode) {
    const HalApiOps* ops = ResolveHalOps();
    if (ops == nullptr || ops->memcpy_batch == nullptr) {
        if (strict_mode) {
            LOG(ERROR) << "HAL halMemcpyBatch symbol missing in libascend_hal.so";
            return HalCopyStatus::kFailed;
        }
        return HalCopyStatus::kUnsupported;
    }

    auto state = GetOrCreateDeviceState(device_id);
    std::lock_guard<std::mutex> run_lock(state->run_mu);
    return state->RunParallel(
        op_descs.size(), nullptr, nullptr,
        [ops, operation, &op_descs](Slot& slot, size_t begin, size_t end) {
            return slot.RunHalBatch(ops, operation, op_descs, begin, end);
        });
}

bool EnsureHostMemoryPinned(void* addr, uint64_t length, void* acl_context,
                            int32_t device_id, HostPinHandle* out_handle) {
    if (out_handle != nullptr) {
        *out_handle = HostPinHandle{};
    }
    if (addr == nullptr || length == 0U) {
        return false;
    }

    const HalApiOps* hal_ops = ResolveHalOps();
    const RuntimeStreamOps* rt_ops = ResolveRuntimeStreamOps();
    const uint64_t va = reinterpret_cast<uint64_t>(addr);

    // If driver reports this VA is already SVM-managed (e.g. aclrtMallocHost ->
    // DV_MEM_LOCK_HOST, or device memory -> DV_MEM_LOCK_DEV), HAL UB DMA
    // already accepts it natively and halHostRegister(HOST_PINNED) is invalid.
    if (hal_ops != nullptr && hal_ops->mem_get_attr != nullptr) {
        HalDvAttribute attr{};
        if (hal_ops->mem_get_attr(va, &attr) == kDrvErrorNone &&
            attr.memType != kDvMemUserMalloc &&
            attr.memType != kDvMemUserRegister) {
            return true;
        }
    }

    void* saved_ctx = nullptr;
    bool ctx_changed = false;
    void* target_ctx = acl_context;
    if (rt_ops != nullptr && rt_ops->acl_ctx_get != nullptr) {
        if (rt_ops->acl_ctx_get(&saved_ctx) != 0) {
            saved_ctx = nullptr;
        }
        if (target_ctx == nullptr) {
            target_ctx = saved_ctx;
        }
    }
    if (target_ctx != nullptr && rt_ops != nullptr &&
        rt_ops->acl_ctx_set != nullptr && saved_ctx != target_ctx &&
        rt_ops->acl_ctx_set(target_ctx) == 0) {
        ctx_changed = true;
    }
    auto restore_ctx = [&]() {
        if (ctx_changed && saved_ctx != nullptr && rt_ops != nullptr &&
            rt_ops->acl_ctx_set != nullptr) {
            (void)rt_ops->acl_ctx_set(saved_ctx);
        }
    };

    int32_t target_dev = device_id;
    if (target_dev < 0 && rt_ops != nullptr &&
        rt_ops->acl_get_device != nullptr) {
        if (rt_ops->acl_get_device(&target_dev) != 0) {
            target_dev = -1;
        }
    }

    bool attempted = false;
    int32_t v2_ret = -1;
    int32_t hal_ret = -1;
    int32_t v1_ret = -1;

    // 1. Preferred: aclrtHostRegisterV2(ACL_HOST_REG_PINNED).
    // Uses the current ACL context's driver device ID (honors
    // ASCEND_RT_VISIBLE_DEVICES) and on SVM v3/UB invokes svm_dma_register
    // directly without consuming device VA / SMM page tables.
    if (rt_ops != nullptr && rt_ops->acl_host_register_v2 != nullptr) {
        attempted = true;
        v2_ret = rt_ops->acl_host_register_v2(addr, length, kAclHostRegPinned);
        if (v2_ret == kAclErrorHostMemAlreadyRegistered) {
            restore_ctx();
            return true;
        }
        if (v2_ret == 0) {
            // Verify driver actually registered the VA (older CANN runtimes
            // without driver pin support only record PINNED in a runtime
            // software table without calling halHostRegister).
            bool driver_registered = true;
            if (hal_ops != nullptr && hal_ops->mem_get_attr != nullptr) {
                HalDvAttribute verify_attr{};
                if (hal_ops->mem_get_attr(va, &verify_attr) == kDrvErrorNone &&
                    verify_attr.memType == kDvMemUserMalloc) {
                    driver_registered = false;
                }
            }
            if (driver_registered) {
                if (out_handle != nullptr) {
                    out_handle->addr = addr;
                    out_handle->acl_context = target_ctx;
                    out_handle->device_id = target_dev;
                    out_handle->backend = HostPinBackend::kAcl;
                }
                restore_ctx();
                return true;
            }
            if (rt_ops->acl_host_unregister != nullptr) {
                (void)rt_ops->acl_host_unregister(addr);
            }
            v2_ret = -2;  // software-only pin; fall through to driver register
        }
    }

    // 2. Fallback: direct halHostRegister(MEM_REGISTER_HOST_PINNED).
    if (hal_ops != nullptr && hal_ops->host_register != nullptr &&
        target_dev >= 0) {
        attempted = true;
        hal_ret = hal_ops->host_register(
            addr, length, kHalMemRegisterHostPinned,
            static_cast<uint32_t>(target_dev), nullptr);
        if (hal_ret == kDrvErrorBusy) {
            restore_ctx();
            return true;
        }
        if (hal_ret == kDrvErrorNone) {
            if (out_handle != nullptr) {
                out_handle->addr = addr;
                out_handle->acl_context = target_ctx;
                out_handle->device_id = target_dev;
                out_handle->backend = HostPinBackend::kHal;
            }
            restore_ctx();
            return true;
        }
    }

    // 3. Last resort: aclrtHostRegister(ACL_HOST_REGISTER_MAPPED).
    if (rt_ops != nullptr && rt_ops->acl_host_register != nullptr) {
        attempted = true;
        void* dev_ptr = nullptr;
        v1_ret = rt_ops->acl_host_register(addr, length, kAclHostRegisterMapped,
                                           &dev_ptr);
        if (v1_ret == kAclErrorHostMemAlreadyRegistered) {
            restore_ctx();
            return true;
        }
        if (v1_ret == 0) {
            if (out_handle != nullptr) {
                out_handle->addr = addr;
                out_handle->acl_context = target_ctx;
                out_handle->device_id = target_dev;
                out_handle->backend = HostPinBackend::kAcl;
            }
            restore_ctx();
            return true;
        }
    }

    restore_ctx();
    if (attempted) {
        LOG(WARNING) << "Failed to pin-register host memory addr=" << addr
                     << " length=" << length << " dev=" << target_dev
                     << " acl_v2_ret=" << v2_ret << " hal_ret=" << hal_ret
                     << " acl_v1_ret=" << v1_ret;
    }
    return false;
}

void ReleaseHostMemoryPin(const HostPinHandle& handle) {
    if (!handle.owned() || handle.addr == nullptr) {
        return;
    }
    if (handle.backend == HostPinBackend::kHal) {
        const HalApiOps* hal_ops = ResolveHalOps();
        if (hal_ops != nullptr && hal_ops->host_unregister != nullptr &&
            handle.device_id >= 0) {
            (void)hal_ops->host_unregister(
                handle.addr, static_cast<uint32_t>(handle.device_id));
        }
        return;
    }
    const RuntimeStreamOps* rt_ops = ResolveRuntimeStreamOps();
    if (rt_ops == nullptr || rt_ops->acl_host_unregister == nullptr) {
        return;
    }
    void* saved_ctx = nullptr;
    bool ctx_changed = false;
    if (handle.acl_context != nullptr && rt_ops->acl_ctx_get != nullptr &&
        rt_ops->acl_ctx_set != nullptr) {
        (void)rt_ops->acl_ctx_get(&saved_ctx);
        if (saved_ctx != handle.acl_context &&
            rt_ops->acl_ctx_set(handle.acl_context) == 0) {
            ctx_changed = true;
        }
    }
    (void)rt_ops->acl_host_unregister(handle.addr);
    if (ctx_changed && saved_ctx != nullptr) {
        (void)rt_ops->acl_ctx_set(saved_ctx);
    }
}

}  // namespace mooncake
