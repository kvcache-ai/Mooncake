// SPDX-License-Identifier: Apache-2.0
#include "device/cuda_vmm_staging.h"

#ifdef USE_CUDA

#include <cuda_runtime_api.h>
#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstring>
#include <limits>
#include <map>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include "cuda_driver.h"
#include "device/cuda_vmm_kernels_ptx.h"
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-parameter"
#include "replica.h"
#pragma GCC diagnostic pop

namespace mooncake::device {
namespace {

#define CU(sym) MOONCAKE_CUDA_SYMBOL(sym)
constexpr size_t kVramHeadroom = 256ULL << 20;
constexpr size_t kMaxDescBytes = 64ULL << 10;
constexpr size_t kInitDescCap = 32768ULL;

struct SliceDesc {
    uint64_t user_ptr;
    uint64_t stage_offset;
    uint64_t length;
};
static_assert(sizeof(SliceDesc) == 24 && alignof(SliceDesc) == 8 &&
                  offsetof(SliceDesc, user_ptr) == 0 &&
                  offsetof(SliceDesc, stage_offset) == 8 &&
                  offsetof(SliceDesc, length) == 16,
              "SliceDesc layout must match CUDA kernel ABI");

bool Overflows(const void* p, size_t n) noexcept {
    return n > 0 && n > SIZE_MAX - reinterpret_cast<uintptr_t>(p);
}

size_t CountDescs(size_t n) noexcept {
    return n ? ((n - 1u) / kMaxDescBytes) + 1u : 0;
}

void AppendDescs(SliceDesc* out, size_t& idx, uintptr_t u, size_t off,
                 size_t len) noexcept {
    for (size_t d = 0; d < len;) {
        size_t n = std::min(len - d, kMaxDescBytes);
        out[idx++] = {u + d, off + d, n};
        d += n;
    }
}

bool IsTransportRegError(ErrorCode ec) noexcept {
    return ec == ErrorCode::TRANSFER_FAIL || ec == ErrorCode::INTERNAL_ERROR ||
           ec == ErrorCode::NOT_SUPPORTED;
}

struct ThreadCtxRestorer {
    CUcontext saved = nullptr;
    bool ok = isCudaDriverAvailable() &&
              CU(cuCtxGetCurrent)(&saved) == CUDA_SUCCESS;
    ~ThreadCtxRestorer() noexcept {
        CUcontext cur = nullptr;
        if (ok && CU(cuCtxGetCurrent)(&cur) == CUDA_SUCCESS && cur != saved) {
            (void)CU(cuCtxSetCurrent)(saved);
        }
    }
};

struct CtxGuard {
    bool active = false;
    bool pushed = false;
    bool Acquire(CUcontext ctx) noexcept {
        CUcontext cur = nullptr;
        if (!ctx || active || CU(cuCtxGetCurrent)(&cur) != CUDA_SUCCESS) {
            return false;
        }
        if (cur == ctx) {
            active = true;
            return true;
        }
        if (CU(cuCtxPushCurrent)(ctx) != CUDA_SUCCESS) {
            return false;
        }
        active = true;
        pushed = true;
        return true;
    }
    bool Release() noexcept {
        if (!active) return true;
        active = false;
        if (!pushed) return true;
        pushed = false;
        CUcontext pop = nullptr;
        return CU(cuCtxPopCurrent)(&pop) == CUDA_SUCCESS;
    }
    ~CtxGuard() noexcept {
        if (active) (void)Release();
    }
};

enum class RegSt : uint8_t { Pending, Active, Retiring };
enum class RegMode : uint8_t { Native, Vmm };
enum class MemKind : uint8_t { Unknown, Host, Device };
enum class SliceSt : uint8_t { Zero, Matched, Unreg, Invalid };
enum class StageState : uint8_t { Ready, InFlight, Poisoned };

struct RegEntry {
    uintptr_t base = 0;
    uintptr_t end = 0;
    RegSt st = RegSt::Pending;
    RegMode mode = RegMode::Native;
    MemKind kind = MemKind::Unknown;
    int dev = -1;
    CUcontext ctx = nullptr;
    size_t leases = 0;
    bool unreg_in_progress = false;
    bool quarantined = false;
};

struct SliceInfo {
    SliceSt st = SliceSt::Zero;
    std::shared_ptr<RegEntry> reg;
};

struct DirStage {
    StageState st = StageState::Ready;
    VmmStageTier tier = VmmStageTier::None;
    size_t cap = 0;
    size_t desc_cap = 0;
    CUstream stream = nullptr;
    CUdeviceptr gpu = 0;
    CUdeviceptr d_descs = 0;
    SliceDesc* h_descs = nullptr;
    void* host = nullptr;
    bool gpu_reg = false;
    bool host_reg = false;
    bool drained = false;
    bool unreg_ok = true;
    bool rdma_uncertain = false;
};

struct QuarantinedStage {
    int dev_ord = -1;
    CUcontext ctx = nullptr;
    CUstream stream = nullptr;
    CUdeviceptr gpu = 0;
    CUdeviceptr d_descs = 0;
    SliceDesc* h_descs = nullptr;
    void* host = nullptr;
    bool gpu_reg = false;
    bool host_reg = false;
    bool rdma_uncertain = false;
};

struct CtxStage {
    int dev_ord = -1;
    CUdevice dev = 0;
    CUcontext ctx = nullptr;
    bool flush_gdr = false;
    int gdr_ordering = 0;
    CUmodule mod = nullptr;
    CUfunction fn[2] = {nullptr, nullptr};  // 0=gather, 1=scatter
    DirStage dir[2];                        // 0=put, 1=get
};

struct StreamRef {
    CUcontext ctx;
    CUstream st;
    StageState* state;
};

struct SliceOp {
    CtxStage* cs;
    void* ptr;
    size_t off;
    size_t len;
};

struct StagedKey {
    size_t orig;
    const VmmKeySlices* ks;
    const SliceInfo* infos;
    CUcontext ctx;
    int dev;
    bool multi;
};

struct DrainGuard {
    StageState& primary;
    const StreamRef* refs;
    size_t n;
    bool active = false;
    bool drain_failed = false;

    void MarkInFlight() noexcept {
        if (primary != StageState::Poisoned) {
            primary = StageState::InFlight;
        }
        active = true;
    }

    bool Drain() noexcept {
        if (!active) return primary == StageState::Ready;
        active = false;
        bool ok = true;
        for (size_t i = 0; i < n; ++i) {
            CtxGuard g;
            if (!g.Acquire(refs[i].ctx) ||
                CU(cuStreamSynchronize)(refs[i].st) != CUDA_SUCCESS ||
                !g.Release()) {
                ok = false;
                drain_failed = true;
                if (refs[i].state) *refs[i].state = StageState::Poisoned;
            }
        }
        // Poisoned is strictly sticky: never overwrite Poisoned with Ready.
        if (!ok || primary == StageState::Poisoned) {
            primary = StageState::Poisoned;
            return false;
        }
        primary = StageState::Ready;
        return true;
    }

    ~DrainGuard() noexcept {
        if (active) (void)Drain();
    }
};

bool LaunchKernel(CUfunction fn, const DirStage& d, size_t n) noexcept {
    if (CU(cuMemcpyHtoDAsync)(d.d_descs, d.h_descs, n * sizeof(SliceDesc),
                              d.stream) != CUDA_SUCCESS) {
        return false;
    }
    CUdeviceptr s = d.gpu;
    CUdeviceptr p = d.d_descs;
    uint32_t n32 = static_cast<uint32_t>(n);
    void* args[3] = {&s, &p, &n32};
    return CU(cuLaunchKernel)(fn, std::min<uint32_t>(n32, 65535u), 1u, 1u, 256u,
                              1u, 1u, 0u, d.stream, args,
                              nullptr) == CUDA_SUCCESS;
}

}  // namespace

// Lock order:
//   op_mu_ (brief entry/exit only, never held during work)
//   dir_mu[0] -> dir_mu[1] -> staging_mu -> reg_mu.
struct CudaVmmStaging::Impl {
    Backend backend;
    CudaVmmStagingConfig cfg;
    std::atomic<CUcontext> default_ctx{nullptr};
    std::atomic<size_t> vmm_count{0};
    std::atomic<bool> force_gpu_alloc_fail_for_test{false};

    // Operation lifetime gate: Shutdown() stops admitting new operations and
    // waits until all in-flight operations complete before tearing down.
    mutable std::mutex op_mu;
    std::condition_variable op_cv;
    size_t active_ops = 0;
    bool shutdown_requested = false;

    mutable std::mutex reg_mu;
    std::condition_variable reg_cv;
    std::map<uintptr_t, std::shared_ptr<RegEntry>> reg_map;
    bool reg_closed = false;
    size_t quarantined_regs = 0;

    std::mutex dir_mu[2];
    mutable std::mutex staging_mu;
    bool closed = false;
    std::unordered_map<int, CUcontext> retained_ctxs;
    std::unordered_map<CUcontext, std::unique_ptr<CtxStage>> ctx_stages;
    CUcontext fb_ctx = nullptr;
    DirStage fb[2];
    std::vector<QuarantinedStage> quarantined_stages;
    std::unordered_set<int> quarantined_devs;
    size_t quarantined_stage_count = 0;
    bool quarantine_tracking_oom = false;
    bool quarantined = false;

    struct OpGate {
        Impl* self = nullptr;
        bool acquired = false;
        explicit OpGate(Impl* s) noexcept : self(s) {
            std::lock_guard lk(self->op_mu);
            if (!self->shutdown_requested) {
                ++self->active_ops;
                acquired = true;
            }
        }
        OpGate(const OpGate&) = delete;
        OpGate& operator=(const OpGate&) = delete;
        ~OpGate() noexcept {
            if (!acquired) return;
            bool notify = false;
            {
                std::lock_guard lk(self->op_mu);
                if (self->active_ops > 0) --self->active_ops;
                notify = (self->active_ops == 0 && self->shutdown_requested);
            }
            if (notify) self->op_cv.notify_all();
        }
    };

    struct LeaseSet {
        Impl* self;
        std::vector<std::shared_ptr<RegEntry>> list;
        ~LeaseSet() noexcept {
            if (list.empty()) return;
            bool notify = false;
            {
                std::lock_guard lk(self->reg_mu);
                for (const auto& e : list) {
                    if (e->leases > 0) --e->leases;
                    notify |= (e->leases == 0 && e->st == RegSt::Retiring);
                }
            }
            if (notify) self->reg_cv.notify_all();
        }
    };

    Impl(Backend b, CudaVmmStagingConfig c) : backend(std::move(b)), cfg(c) {
        CaptureCtx();
    }

    void CaptureCtx() noexcept {
        CUcontext cur = nullptr;
        if (isCudaDriverAvailable() &&
            CU(cuCtxGetCurrent)(&cur) == CUDA_SUCCESS && cur) {
            default_ctx.store(cur, std::memory_order_release);
        }
    }

    SliceInfo LookupLocked(const void* ptr, size_t len) noexcept {
        if (len == 0) return {};
        if (!ptr || Overflows(ptr, len)) return {SliceSt::Invalid, {}};
        const uintptr_t a = reinterpret_cast<uintptr_t>(ptr);
        const uintptr_t e = a + len;
        auto it = reg_map.upper_bound(a);
        if (it != reg_map.begin()) {
            const auto& p = std::prev(it)->second;
            if (a >= p->base && e <= p->end) {
                return (p->st == RegSt::Active && !p->quarantined)
                           ? SliceInfo{SliceSt::Matched, p}
                           : SliceInfo{SliceSt::Invalid, {}};
            }
            if (a < p->end) return {SliceSt::Invalid, {}};
        }
        return {(it != reg_map.end() && e > it->second->base) ? SliceSt::Invalid
                                                              : SliceSt::Unreg,
                {}};
    }

    // Classifies one key without taking leases yet.
    // Returns: 0=Native, 1=Staged, -1=Rejected.
    int ClassifyLocked(size_t idx, const VmmKeySlices& ks, SliceInfo* infos,
                       StagedKey& out) {
        bool vmm = false;
        bool bad = false;
        bool unreg = false;
        bool multi = false;
        bool unknown_kind = false;
        CUcontext pctx = nullptr;
        int pdev = -1;
        for (size_t s = 0; s < ks.count; ++s) {
            infos[s] = LookupLocked(ks.buffers[s], ks.sizes[s]);
            if (infos[s].st == SliceSt::Zero) continue;
            if (infos[s].st == SliceSt::Invalid) {
                bad = true;
            } else if (infos[s].st == SliceSt::Unreg) {
                unreg = true;
            } else {
                const auto& r = *infos[s].reg;
                vmm |= (r.mode == RegMode::Vmm);
                if (r.kind == MemKind::Unknown) {
                    unknown_kind = true;
                } else if (r.kind == MemKind::Device) {
                    if (!r.ctx || r.dev < 0) {
                        bad |= (r.mode == RegMode::Vmm);
                    } else if (!pctx) {
                        pctx = r.ctx;
                        pdev = r.dev;
                    } else if (pctx != r.ctx) {
                        multi = true;
                    }
                }
            }
        }
        if (bad) return -1;
        if (!vmm) return 0;
        // Staged keys must have every non-zero slice registered, known kind
        // (never CPU memcpy on MemKind::Unknown), and valid device context.
        if (unreg || unknown_kind || !pctx) return -1;
        for (size_t s = 0; s < ks.count; ++s) {
            if (infos[s].st == SliceSt::Matched &&
                infos[s].reg->kind == MemKind::Device &&
                (!infos[s].reg->ctx || infos[s].reg->dev < 0)) {
                return -1;
            }
        }
        out = {idx, &ks, infos, pctx, pdev, multi};
        return 1;
    }

    CUresult QueryAttr(void* dst, CUpointer_attribute attr,
                       const void* ptr) noexcept {
        const auto dp = reinterpret_cast<CUdeviceptr>(ptr);
        CUresult rc = CU(cuPointerGetAttribute)(dst, attr, dp);
        if (rc != CUDA_ERROR_INVALID_CONTEXT) return rc;
        CUcontext c = default_ctx.load(std::memory_order_acquire);
        if (!c) {
            std::lock_guard lk(staging_mu);
            if (!retained_ctxs.empty()) c = retained_ctxs.begin()->second;
        }
        CtxGuard g;
        if (g.Acquire(c)) rc = CU(cuPointerGetAttribute)(dst, attr, dp);
        return rc;
    }

    bool ResolveDev(const void* ptr, int& out) noexcept {
        int d = -1;
        if (QueryAttr(&d, CU_POINTER_ATTRIBUTE_DEVICE_ORDINAL, ptr) ==
                CUDA_SUCCESS &&
            d >= 0) {
            out = d;
            return true;
        }
        CUcontext pc = nullptr;
        CUdevice dev = 0;
        CtxGuard g;
        if (QueryAttr(&pc, CU_POINTER_ATTRIBUTE_CONTEXT, ptr) == CUDA_SUCCESS &&
            g.Acquire(pc) && CU(cuCtxGetDevice)(&dev) == CUDA_SUCCESS &&
            g.Release() && static_cast<int>(dev) >= 0) {
            out = static_cast<int>(dev);
            return true;
        }
        out = -1;
        return false;
    }

    CUcontext RetainPrimaryCtx(int dev_ord) noexcept {
        CUdevice dev = 0;
        if (dev_ord < 0 || CU(cuDeviceGet)(&dev, dev_ord) != CUDA_SUCCESS) {
            return nullptr;
        }
        std::lock_guard lk(staging_mu);
        if (closed) return nullptr;
        if (auto it = retained_ctxs.find(dev_ord); it != retained_ctxs.end()) {
            return it->second;
        }
        CUcontext pctx = nullptr;
        if (CU(cuDevicePrimaryCtxRetain)(&pctx, dev) != CUDA_SUCCESS || !pctx) {
            return nullptr;
        }
        try {
            return retained_ctxs.emplace(dev_ord, pctx).first->second;
        } catch (...) {
            (void)CU(cuDevicePrimaryCtxRelease)(dev);
            return nullptr;
        }
    }

    // Positively verifies that EVERY sub-mapping / granule across
    // [ptr, ptr + size) is backed by a CUDA VMM allocation handle and grants
    // full PROT_READWRITE access to `dev`.
    bool VerifyVmmRange(const void* ptr, size_t size, int dev,
                        CUcontext pctx) noexcept {
        CtxGuard g;
        if (!ptr || size == 0 || Overflows(ptr, size) || dev < 0 ||
            !g.Acquire(pctx)) {
            return false;
        }
        CUmemLocation loc{CU_MEM_LOCATION_TYPE_DEVICE, dev};
        CUmemAllocationProp prop{};
        prop.type = CU_MEM_ALLOCATION_TYPE_PINNED;
        prop.location = loc;
        size_t gran = 0;
        if (CU(cuMemGetAllocationGranularity)(
                &gran, &prop, CU_MEM_ALLOC_GRANULARITY_MINIMUM) !=
                CUDA_SUCCESS ||
            gran == 0) {
            (void)g.Release();
            return false;
        }

        const CUdeviceptr start = reinterpret_cast<CUdeviceptr>(ptr);
        const CUdeviceptr end = start + size;
        CUdeviceptr cur = start;
        bool ok = true;
        while (cur < end) {
            CUdeviceptr rb = 0;
            size_t rs = 0;
            if (CU(cuMemGetAddressRange)(&rb, &rs, cur) != CUDA_SUCCESS ||
                rs == 0 || rb > cur || static_cast<size_t>(cur - rb) >= rs) {
                ok = false;
                break;
            }
            CUmemGenericAllocationHandle handle = 0;
            if (CU(cuMemRetainAllocationHandle)(
                    &handle, reinterpret_cast<void*>(cur)) != CUDA_SUCCESS) {
                ok = false;
                break;
            }
            (void)CU(cuMemRelease)(handle);

            unsigned long long flags = 0;
            if (CU(cuMemGetAccess)(&flags, &loc, cur) != CUDA_SUCCESS ||
                flags != CU_MEM_ACCESS_FLAGS_PROT_READWRITE) {
                ok = false;
                break;
            }

            const size_t rem_in_range = rs - static_cast<size_t>(cur - rb);
            const size_t rem_in_gran = gran - (static_cast<size_t>(cur) % gran);
            const size_t rem_total = static_cast<size_t>(end - cur);
            const size_t step =
                std::min({rem_in_range, rem_in_gran, rem_total});
            if (step == 0) {
                ok = false;
                break;
            }
            cur += step;
        }
        return g.Release() && ok;
    }

    enum class RegOutcome : uint8_t { Ok, FailedClean, Uncertain };

    RegOutcome RegSafe(void* p, size_t sz) noexcept {
        try {
            return backend.reg_native(p, sz) ? RegOutcome::Ok
                                             : RegOutcome::FailedClean;
        } catch (...) {
            return RegOutcome::Uncertain;
        }
    }

    bool UnregSafe(void* p) noexcept {
        try {
            auto r = backend.unreg_native(p);
            return r.has_value() || r.error() == ErrorCode::NOT_REGISTERED;
        } catch (...) {
            return false;
        }
    }

    // Clears gpu_reg / host_reg ONLY when deregistration succeeds.
    // On failure, leaves the flag true and poisons the direction stage.
    bool UnregDir(DirStage& d, bool include_host) noexcept {
        bool ok = true;
        if (d.gpu_reg && d.gpu) {
            if (UnregSafe(reinterpret_cast<void*>(d.gpu))) {
                d.gpu_reg = false;
            } else {
                d.st = StageState::Poisoned;
                ok = false;
            }
        }
        if (include_host && d.host_reg && d.host) {
            if (UnregSafe(d.host)) {
                d.host_reg = false;
            } else {
                d.st = StageState::Poisoned;
                ok = false;
            }
        }
        return ok;
    }

    // Never frees any buffer whose gpu_reg or host_reg is still true.
    static void FreeDir(DirStage& d, bool include_host,
                        bool destroy_stream) noexcept {
        if (d.gpu && !d.gpu_reg) {
            (void)CU(cuMemFree)(d.gpu);
            d.gpu = 0;
        }
        if (d.d_descs) {
            (void)CU(cuMemFree)(d.d_descs);
            d.d_descs = 0;
        }
        if (d.h_descs) {
            (void)CU(cuMemFreeHost)(d.h_descs);
            d.h_descs = nullptr;
        }
        d.desc_cap = 0;
        if (include_host && d.host && !d.host_reg) {
            (void)CU(cuMemFreeHost)(d.host);
            d.host = nullptr;
        }
        if (destroy_stream && d.stream) {
            (void)CU(cuStreamDestroy)(d.stream);
            d.stream = nullptr;
        }
    }

    // Moves any unfreeable resources (still registered, undrained, or RDMA-
    // uncertain) out of `d` into quarantine so they are never freed/UAF'd.
    // Caller must hold staging_mu.
    void QuarantineDirLocked(int dev_ord, CUcontext ctx, DirStage& d,
                             bool include_host) noexcept {
        const bool keep_gpu =
            d.gpu && (d.gpu_reg || !d.drained || d.rdma_uncertain);
        const bool keep_host = include_host && d.host &&
                               (d.host_reg || !d.drained || d.rdma_uncertain);
        const bool keep_descs = (!d.drained && (d.d_descs || d.h_descs));
        const bool keep_stream = (!d.drained && d.stream);
        if (!keep_gpu && !keep_host && !keep_descs && !keep_stream) {
            return;
        }
        QuarantinedStage q{};
        q.dev_ord = dev_ord;
        q.ctx = ctx;
        if (keep_gpu) {
            q.gpu = d.gpu;
            q.gpu_reg = d.gpu_reg;
            d.gpu = 0;
            d.gpu_reg = false;
        }
        if (keep_host) {
            q.host = d.host;
            q.host_reg = d.host_reg;
            d.host = nullptr;
            d.host_reg = false;
        }
        if (keep_descs) {
            q.d_descs = d.d_descs;
            q.h_descs = d.h_descs;
            d.d_descs = 0;
            d.h_descs = nullptr;
            d.desc_cap = 0;
        }
        if (keep_stream) {
            q.stream = d.stream;
            d.stream = nullptr;
        }
        q.rdma_uncertain = d.rdma_uncertain;
        ++quarantined_stage_count;
        try {
            quarantined_stages.push_back(q);
            if (dev_ord >= 0) quarantined_devs.insert(dev_ord);
        } catch (...) {
            quarantine_tracking_oom = true;
        }
        LOG(ERROR) << "Quarantined CUDA VMM staging buffer: dev=" << dev_ord
                   << ", gpu_reg=" << q.gpu_reg << ", host_reg=" << q.host_reg
                   << ", drained=" << d.drained
                   << ", rdma_uncertain=" << q.rdma_uncertain;
    }

    bool AllocHost(DirStage& d, int dev_ord, CUcontext ctx) noexcept {
        if (CU(cuMemHostAlloc)(&d.host, cfg.staging_bytes,
                               CU_MEMHOSTALLOC_PORTABLE) != CUDA_SUCCESS ||
            !d.host) {
            return false;
        }
        const RegOutcome rc = RegSafe(d.host, cfg.staging_bytes);
        if (rc == RegOutcome::Ok) {
            d.host_reg = true;
            d.cap = cfg.staging_bytes;
            return true;
        }
        if (rc == RegOutcome::Uncertain) {
            // Exception from reg_native leaves native MR state uncertain:
            // quarantine the host buffer rather than freeing it.
            d.host_reg = true;
            d.st = StageState::Poisoned;
            d.rdma_uncertain = true;
            d.drained = true;
            LOG(ERROR) << "CUDA VMM host staging reg_native threw; "
                          "quarantining buffer instead of freeing";
            QuarantineDirLocked(dev_ord, ctx, d, true);
            return false;
        }
        (void)CU(cuMemFreeHost)(d.host);
        d.host = nullptr;
        return false;
    }

    CtxStage* EnsureCtxStage(int dev_ord, CUcontext ctx) noexcept {
        std::lock_guard lk(staging_mu);
        if (closed || dev_ord < 0 || !ctx) return nullptr;
        if (auto it = ctx_stages.find(ctx); it != ctx_stages.end()) {
            return it->second.get();
        }
        std::unique_ptr<CtxStage> cs;
        try {
            cs = std::make_unique<CtxStage>();
        } catch (...) {
            return nullptr;
        }
        cs->dev_ord = dev_ord;
        cs->ctx = ctx;

        // Safe rollback helper: never frees any buffer whose unreg failed;
        // moves still-registered buffers into quarantine instead.
        auto rollback_cs = [&](CtxStage* target, bool include_host) noexcept {
            if (!target) return;
            CtxGuard cg;
            const bool have_ctx = cg.Acquire(target->ctx);
            for (int i = 0; i < 2; ++i) {
                auto& d = target->dir[i];
                d.drained = true;  // No stream work ever submitted during init.
                (void)UnregDir(d, include_host);
                QuarantineDirLocked(target->dev_ord, target->ctx, d,
                                    include_host);
                if (have_ctx) FreeDir(d, include_host, include_host);
            }
            if (have_ctx && target->mod) {
                (void)CU(cuModuleUnload)(target->mod);
                target->mod = nullptr;
            }
            (void)cg.Release();
        };

        struct InitGuard {
            CtxStage* target = nullptr;
            decltype(rollback_cs)& fn;
            bool committed = false;
            ~InitGuard() noexcept {
                if (!committed && target) fn(target, true);
            }
        } guard{cs.get(), rollback_cs, false};

        CtxGuard g;
        if (!g.Acquire(ctx)) return nullptr;
        if (CU(cuDeviceGet)(&cs->dev, dev_ord) != CUDA_SUCCESS) return nullptr;

#if defined(CUDA_VERSION) && CUDA_VERSION >= 11030
        int fo = 0;
        int ord = 0;
        if (CU(cuDeviceGetAttribute)(
                &fo, CU_DEVICE_ATTRIBUTE_GPU_DIRECT_RDMA_FLUSH_WRITES_OPTIONS,
                cs->dev) == CUDA_SUCCESS) {
            cs->flush_gdr =
                (fo & CU_FLUSH_GPU_DIRECT_RDMA_WRITES_OPTION_HOST) != 0;
        }
        if (CU(cuDeviceGetAttribute)(
                &ord, CU_DEVICE_ATTRIBUTE_GPU_DIRECT_RDMA_WRITES_ORDERING,
                cs->dev) == CUDA_SUCCESS) {
            cs->gdr_ordering = ord;
        }
#endif

        const size_t q_before = quarantined_stage_count;
        const bool oom_before = quarantine_tracking_oom;
        auto init_hosts = [&]() noexcept {
            if (!AllocHost(cs->dir[0], dev_ord, ctx)) return false;
            if (AllocHost(cs->dir[1], dev_ord, ctx)) return true;
            cs->dir[0].drained = true;
            if (!UnregDir(cs->dir[0], true)) {
                QuarantineDirLocked(dev_ord, ctx, cs->dir[0], true);
            } else {
                FreeDir(cs->dir[0], true, false);
            }
            return false;
        };

        for (int i = 0; i < 2; ++i) {
            if (CU(cuStreamCreate)(&cs->dir[i].stream, CU_STREAM_DEFAULT) !=
                CUDA_SUCCESS) {
                return nullptr;
            }
        }

        VmmStageTier tier = VmmStageTier::None;
        bool unreg_failed_during_probe = false;
        if (cfg.force_tier != 3 &&
            !force_gpu_alloc_fail_for_test.load(std::memory_order_acquire)) {
            size_t fv = 0;
            size_t tv = 0;
            const size_t db = kInitDescCap * sizeof(SliceDesc);
            bool ok = CU(cuMemGetInfo)(&fv, &tv) == CUDA_SUCCESS &&
                      fv >= cfg.staging_bytes * 2u + db * 2u + kVramHeadroom &&
                      CU(cuModuleLoadData)(&cs->mod, kCudaVmmKernelsPtx) ==
                          CUDA_SUCCESS &&
                      CU(cuModuleGetFunction)(&cs->fn[0], cs->mod,
                                              "vmm_gather_kernel") ==
                          CUDA_SUCCESS &&
                      CU(cuModuleGetFunction)(&cs->fn[1], cs->mod,
                                              "vmm_scatter_kernel") ==
                          CUDA_SUCCESS;
            for (int i = 0; ok && i < 2; ++i) {
                unsigned int sync = 1u;
                void* hd = nullptr;
                auto& d = cs->dir[i];
                ok = CU(cuMemAlloc)(&d.gpu, cfg.staging_bytes) ==
                         CUDA_SUCCESS &&
                     CU(cuPointerSetAttribute)(&sync,
                                               CU_POINTER_ATTRIBUTE_SYNC_MEMOPS,
                                               d.gpu) == CUDA_SUCCESS &&
                     CU(cuMemHostAlloc)(&hd, db, CU_MEMHOSTALLOC_PORTABLE) ==
                         CUDA_SUCCESS &&
                     CU(cuMemAlloc)(&d.d_descs, db) == CUDA_SUCCESS;
                if (ok) {
                    d.h_descs = static_cast<SliceDesc*>(hd);
                    d.desc_cap = kInitDescCap;
                } else if (hd) {
                    (void)CU(cuMemFreeHost)(hd);
                }
            }
            if (ok && (cfg.force_tier == 0 || cfg.force_tier == 1)) {
                const RegOutcome r0 = RegSafe(
                    reinterpret_cast<void*>(cs->dir[0].gpu), cfg.staging_bytes);
                if (r0 == RegOutcome::Ok) {
                    cs->dir[0].gpu_reg = true;
                    const RegOutcome r1 =
                        RegSafe(reinterpret_cast<void*>(cs->dir[1].gpu),
                                cfg.staging_bytes);
                    if (r1 == RegOutcome::Ok) {
                        cs->dir[1].gpu_reg = true;
                        tier = VmmStageTier::Tier1GpuDirect;
                    } else if (r1 == RegOutcome::Uncertain) {
                        cs->dir[1].gpu_reg = true;
                        cs->dir[1].st = StageState::Poisoned;
                        cs->dir[1].rdma_uncertain = true;
                        cs->dir[1].drained = true;
                        LOG(ERROR) << "CUDA VMM GPU staging reg_native threw; "
                                      "quarantining buffer instead of freeing";
                        QuarantineDirLocked(dev_ord, ctx, cs->dir[1], false);
                        unreg_failed_during_probe = true;
                    } else if (!UnregDir(cs->dir[0], false)) {
                        unreg_failed_during_probe = true;
                    }
                } else if (r0 == RegOutcome::Uncertain) {
                    cs->dir[0].gpu_reg = true;
                    cs->dir[0].st = StageState::Poisoned;
                    cs->dir[0].rdma_uncertain = true;
                    cs->dir[0].drained = true;
                    LOG(ERROR) << "CUDA VMM GPU staging reg_native threw; "
                                  "quarantining buffer instead of freeing";
                    QuarantineDirLocked(dev_ord, ctx, cs->dir[0], false);
                    unreg_failed_during_probe = true;
                }
            }
            if (unreg_failed_during_probe) {
                return nullptr;
            }
            if (ok && tier == VmmStageTier::None &&
                (cfg.force_tier == 0 || cfg.force_tier == 2) && init_hosts()) {
                tier = VmmStageTier::Tier2GpuToPinned;
            }
            if (quarantined_stage_count != q_before ||
                quarantine_tracking_oom != oom_before) {
                return nullptr;
            }
            if (tier == VmmStageTier::None) {
                // Roll back GPU staging resources before trying Tier 3.
                for (int i = 0; i < 2; ++i) {
                    cs->dir[i].drained = true;
                    (void)UnregDir(cs->dir[i], false);
                    QuarantineDirLocked(dev_ord, ctx, cs->dir[i], false);
                    FreeDir(cs->dir[i], false, false);
                }
                if (cs->mod) {
                    (void)CU(cuModuleUnload)(cs->mod);
                    cs->mod = nullptr;
                }
            }
        }
        if (tier == VmmStageTier::None &&
            (cfg.force_tier == 0 || cfg.force_tier == 3) && init_hosts()) {
            tier = VmmStageTier::Tier3PinnedHost;
        }
        if (tier == VmmStageTier::None) return nullptr;
        if (!g.Release()) return nullptr;

        for (int i = 0; i < 2; ++i) {
            cs->dir[i].tier = tier;
            cs->dir[i].cap = cfg.staging_bytes;
        }

        // Emplace nullptr slot first so bad_alloc never touches moved-from cs.
        try {
            auto [it, inserted] = ctx_stages.emplace(ctx, nullptr);
            if (!inserted) return nullptr;
            it->second = std::move(cs);
            guard.committed = true;
            LOG(INFO) << "CUDA VMM staging: dev=" << dev_ord
                      << ", staging=" << (cfg.staging_bytes >> 20)
                      << "MiB, tier=" << static_cast<int>(tier)
                      << ", gdr_flush=" << (it->second->flush_gdr ? 1 : 0)
                      << ", gdr_ordering=" << it->second->gdr_ordering;
            return it->second.get();
        } catch (...) {
            return nullptr;
        }
    }

    bool EnsureDescs(DirStage& d, CUcontext ctx, size_t needed) noexcept {
        if (needed <= d.desc_cap) return true;
        if (d.st != StageState::Ready || !ctx || needed > UINT32_MAX) {
            return false;
        }
        size_t cap = d.desc_cap ? d.desc_cap : kInitDescCap;
        while (cap < needed) {
            cap = cap > SIZE_MAX / 2u ? needed : cap * 2u;
        }
        if (cap > SIZE_MAX / sizeof(SliceDesc)) return false;
        CtxGuard g;
        void* nh = nullptr;
        CUdeviceptr nd = 0;
        const size_t bytes = cap * sizeof(SliceDesc);
        if (!g.Acquire(ctx) ||
            CU(cuMemHostAlloc)(&nh, bytes, CU_MEMHOSTALLOC_PORTABLE) !=
                CUDA_SUCCESS ||
            CU(cuMemAlloc)(&nd, bytes) != CUDA_SUCCESS) {
            if (nh) (void)CU(cuMemFreeHost)(nh);
            return false;
        }
        if (d.h_descs) (void)CU(cuMemFreeHost)(d.h_descs);
        if (d.d_descs) (void)CU(cuMemFree)(d.d_descs);
        d.h_descs = static_cast<SliceDesc*>(nh);
        d.d_descs = nd;
        d.desc_cap = cap;
        return g.Release();
    }

    // Strictly noexcept: caller must pre-build `streams` before invoking.
    bool RunTransfer(int dir, CtxStage* cs, DirStage& d, size_t xfer,
                     size_t n_descs, const std::vector<SliceOp>& hops,
                     const std::vector<SliceOp>& dops,
                     const std::vector<StreamRef>& streams,
                     bool& out_drain_failed) noexcept {
        out_drain_failed = false;
        DrainGuard dg{d.st, streams.data(), streams.size()};
        bool ok = true;
        const bool is_put = (dir == 0);
        if (cs && d.tier != VmmStageTier::Tier3PinnedHost) {
            CtxGuard cg;
            ok = cg.Acquire(cs->ctx);
#if defined(CUDA_VERSION) && CUDA_VERSION >= 11030
            if (!is_put && ok && d.tier == VmmStageTier::Tier1GpuDirect &&
                cs->flush_gdr) {
                if (CU(cuFlushGPUDirectRDMAWrites)(
                        CU_FLUSH_GPU_DIRECT_RDMA_WRITES_TARGET_CURRENT_CTX,
                        CU_FLUSH_GPU_DIRECT_RDMA_WRITES_TO_OWNER) !=
                    CUDA_SUCCESS) {
                    d.st = StageState::Poisoned;
                    ok = false;
                }
            }
#endif
            if (ok) {
                dg.MarkInFlight();
                if (d.tier == VmmStageTier::Tier1GpuDirect) {
                    if (n_descs > 0) ok = LaunchKernel(cs->fn[dir], d, n_descs);
                    for (size_t i = 0; ok && i < hops.size(); ++i) {
                        ok = (is_put ? CU(cuMemcpyHtoDAsync)(
                                           d.gpu + hops[i].off, hops[i].ptr,
                                           hops[i].len, d.stream)
                                     : CU(cuMemcpyDtoHAsync)(
                                           hops[i].ptr, d.gpu + hops[i].off,
                                           hops[i].len, d.stream)) ==
                             CUDA_SUCCESS;
                    }
                } else if (n_descs > 0) {
                    ok = is_put
                             ? (LaunchKernel(cs->fn[0], d, n_descs) &&
                                CU(cuMemcpyDtoHAsync)(d.host, d.gpu, xfer,
                                                      d.stream) == CUDA_SUCCESS)
                             : (CU(cuMemcpyHtoDAsync)(d.gpu, d.host, xfer,
                                                      d.stream) ==
                                    CUDA_SUCCESS &&
                                LaunchKernel(cs->fn[1], d, n_descs));
                }
            }
            if (!cg.Release()) {
                d.st = StageState::Poisoned;
                ok = false;
            }
        } else {
            dg.MarkInFlight();
            char* hs = static_cast<char*>(d.host);
            for (size_t i = 0; ok && i < dops.size(); ++i) {
                CtxGuard g;
                CtxStage* scs = dops[i].cs;
                auto dp = reinterpret_cast<CUdeviceptr>(dops[i].ptr);
                ok = scs && g.Acquire(scs->ctx) &&
                     (is_put ? CU(cuMemcpyDtoHAsync)(hs + dops[i].off, dp,
                                                     dops[i].len,
                                                     scs->dir[dir].stream)
                             : CU(cuMemcpyHtoDAsync)(dp, hs + dops[i].off,
                                                     dops[i].len,
                                                     scs->dir[dir].stream)) ==
                         CUDA_SUCCESS &&
                     g.Release();
            }
        }
        const bool drained = dg.Drain();
        out_drain_failed = dg.drain_failed;
        return drained && ok;
    }

    void QuarantineChunkEntries(const std::vector<const StagedKey*>& cdescs) {
        std::lock_guard lk(reg_mu);
        for (const auto* kd : cdescs) {
            for (size_t s = 0; s < kd->ks->count; ++s) {
                if (kd->infos[s].st == SliceSt::Matched && kd->infos[s].reg) {
                    if (!kd->infos[s].reg->quarantined) {
                        kd->infos[s].reg->quarantined = true;
                        ++quarantined_regs;
                    }
                }
            }
        }
        LOG(ERROR) << "CUDA VMM stream drain failed; quarantined affected "
                      "user buffer registrations";
    }

    void RunStaged(int dir, CtxStage* cs,
                   const std::vector<const StagedKey*>& keys,
                   const ReplicateConfig* rc, bool exact,
                   const BatchWriteFn* write_fn, const BatchGetFn* get_fn,
                   PutRes* put_out, GetRes* get_out) {
        DirStage& d = cs ? cs->dir[dir] : fb[dir];
        auto set_err = [&](size_t idx, ErrorCode ec) {
            if (put_out) {
                (*put_out)[idx] = tl::unexpected(ec);
            } else {
                (*get_out)[idx] = tl::unexpected(ec);
            }
        };
        auto fail_from = [&](size_t from) {
            for (size_t i = from; i < keys.size(); ++i) {
                set_err(keys[i]->orig, ErrorCode::INTERNAL_ERROR);
            }
        };
        if (d.st != StageState::Ready || (cs && d.tier == VmmStageTier::None)) {
            return fail_from(0);
        }
        if ((dir == 0 && (!write_fn || !*write_fn)) ||
            (dir == 1 && (!get_fn || !*get_fn))) {
            return fail_from(0);
        }
        // Flexible dual-replica writes can return OK when the memory RDMA
        // replica fails with TRANSFER_FAIL while a secondary replica succeeds,
        // which would mask an uncertain DMA from the staging buffer.
        if (dir == 0 && rc &&
            DetermineReplicaWriteMode(*rc) ==
                ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
            LOG(ERROR) << "CUDA VMM staging does not support "
                          "FLEXIBLE_DUAL_REPLICA writes";
            for (const auto* kd : keys) {
                set_err(kd->orig, ErrorCode::NOT_SUPPORTED);
            }
            return;
        }

        std::vector<std::string> ckeys;
        std::vector<void*> cbufs;
        std::vector<size_t> csizes;
        std::vector<size_t> coffs;
        std::vector<size_t> cidxs;
        std::vector<const StagedKey*> cdescs;
        std::vector<SliceOp> hops;
        std::vector<SliceOp> dops;
        std::vector<std::pair<size_t, int64_t>> pending;
        std::vector<StreamRef> streams;

        for (size_t pos = 0; pos < keys.size();) {
            if (d.st != StageState::Ready) return fail_from(pos);
            streams.clear();
            if (!cs) {
                std::lock_guard lk(staging_mu);
                if (!d.host) {
                    CtxGuard g;
                    if (closed || !g.Acquire(keys[pos]->ctx) ||
                        !AllocHost(d, -1, keys[pos]->ctx) || !g.Release()) {
                        set_err(keys[pos++]->orig, ErrorCode::INTERNAL_ERROR);
                        continue;
                    }
                    d.tier = VmmStageTier::Tier3PinnedHost;
                    if (!fb_ctx) fb_ctx = keys[pos]->ctx;
                }
            }
            void* base = (cs && d.tier == VmmStageTier::Tier1GpuDirect)
                             ? reinterpret_cast<void*>(d.gpu)
                             : d.host;
            ckeys.clear();
            cbufs.clear();
            csizes.clear();
            coffs.clear();
            cidxs.clear();
            cdescs.clear();
            size_t used = 0;
            size_t gpu_descs = 0;
            while (pos < keys.size()) {
                const StagedKey* kd = keys[pos];
                size_t ksz = 0;
                size_t kdescs = 0;
                bool ovf = false;
                for (size_t s = 0; s < kd->ks->count; ++s) {
                    const size_t sl = kd->ks->sizes[s];
                    if (sl == 0) continue;
                    if (sl > SIZE_MAX - ksz) {
                        ovf = true;
                        break;
                    }
                    ksz += sl;
                    if (kd->infos[s].reg->kind == MemKind::Device) {
                        const size_t sd = CountDescs(sl);
                        if (sd > SIZE_MAX - kdescs) {
                            ovf = true;
                            break;
                        }
                        kdescs += sd;
                    }
                }
                if (ovf || ksz > d.cap || kdescs > UINT32_MAX) {
                    set_err(kd->orig, ErrorCode::INVALID_PARAMS);
                    ++pos;
                    continue;
                }
                if (used > d.cap || ksz > d.cap - used ||
                    gpu_descs > UINT32_MAX - kdescs) {
                    break;
                }
                ckeys.emplace_back(*kd->ks->key);
                cbufs.push_back(static_cast<char*>(base) + used);
                csizes.push_back(ksz);
                coffs.push_back(used);
                cidxs.push_back(kd->orig);
                cdescs.push_back(kd);
                used += ksz;
                gpu_descs += kdescs;
                ++pos;
            }
            if (ckeys.empty()) continue;

            const bool use_gpu = cs && d.tier != VmmStageTier::Tier3PinnedHost;
            if (use_gpu && gpu_descs > 0 &&
                !EnsureDescs(d, cs->ctx, gpu_descs)) {
                for (const auto* kd : cdescs) {
                    set_err(kd->orig, ErrorCode::INTERNAL_ERROR);
                }
                continue;
            }
            hops.clear();
            dops.clear();
            pending.clear();
            if (cs) streams.push_back({cs->ctx, d.stream, &d.st});
            size_t n_descs = 0;
            size_t xfer = (dir == 0 ? used : 0);
            bool ok = true;
            ErrorCode slice_err = ErrorCode::INTERNAL_ERROR;

            auto push_slices = [&](const StagedKey* kd, size_t off,
                                   size_t rem) {
                for (size_t s = 0; s < kd->ks->count && rem > 0; ++s) {
                    const size_t sl = kd->ks->sizes[s];
                    if (sl == 0) continue;
                    const size_t n = std::min(sl, rem);
                    const auto& r = *kd->infos[s].reg;
                    if (r.kind == MemKind::Host) {
                        hops.push_back({nullptr, kd->ks->buffers[s], off, n});
                    } else if (r.kind == MemKind::Device) {
                        if (use_gpu) {
                            AppendDescs(
                                d.h_descs, n_descs,
                                reinterpret_cast<uintptr_t>(kd->ks->buffers[s]),
                                off, n);
                            if (dir == 1) xfer = std::max(xfer, off + n);
                        } else {
                            CtxStage* scs =
                                cs ? cs : EnsureCtxStage(r.dev, r.ctx);
                            if (!scs ||
                                scs->dir[dir].st != StageState::Ready) {
                                ok = false;
                            } else {
                                dops.push_back(
                                    {scs, kd->ks->buffers[s], off, n});
                                if (!cs &&
                                    std::none_of(
                                        streams.begin(), streams.end(),
                                        [&](const StreamRef& e) {
                                            return e.st == scs->dir[dir].stream;
                                        })) {
                                    streams.push_back({scs->ctx,
                                                       scs->dir[dir].stream,
                                                       &scs->dir[dir].st});
                                }
                            }
                        }
                    } else {
                        // Never CPU std::memcpy() on MemKind::Unknown.
                        ok = false;
                        slice_err = ErrorCode::INVALID_PARAMS;
                    }
                    off += n;
                    rem -= n;
                }
            };

            if (dir == 0) {
                for (size_t k = 0; k < cdescs.size(); ++k) {
                    push_slices(cdescs[k], coffs[k], csizes[k]);
                }
                const bool need_cu =
                    n_descs > 0 || !dops.empty() ||
                    (cs && d.tier == VmmStageTier::Tier1GpuDirect &&
                     !hops.empty());
                bool drain_failed = false;
                if (ok && need_cu) {
                    ok = RunTransfer(0, cs, d, used, n_descs, hops, dops,
                                     streams, drain_failed);
                    if (drain_failed) QuarantineChunkEntries(cdescs);
                }
                if (!ok) {
                    for (const auto* kd : cdescs) {
                        set_err(kd->orig, slice_err);
                    }
                    if (d.st == StageState::Poisoned) return fail_from(pos);
                    continue;
                }
                if (!cs || d.tier != VmmStageTier::Tier1GpuDirect) {
                    for (const auto& h : hops) {
                        std::memcpy(static_cast<char*>(d.host) + h.off, h.ptr,
                                    h.len);
                    }
                }
                const ReplicateConfig chunk_rc =
                    rc->HasPerKeyHints() ? rc->ForKeySubset(cidxs) : *rc;
                PutRes res;
                bool threw = false;
                bool transfer_fail = false;
                try {
                    res = (*write_fn)(ckeys, cbufs, csizes, chunk_rc);
                } catch (...) {
                    threw = true;
                    transfer_fail = true;
                }
                const bool multi_tier_write =
                    rc && (rc->nof_replica_num > 0 ||
                           rc->shared_nvme_kv_replica_num > 0);
                for (size_t k = 0; k < cdescs.size(); ++k) {
                    if (!threw && k < res.size()) {
                        (*put_out)[cdescs[k]->orig] = res[k];
                        if (!res[k] &&
                            (res[k].error() == ErrorCode::TRANSFER_FAIL ||
                             (multi_tier_write &&
                              res[k].error() == ErrorCode::INTERNAL_ERROR))) {
                            transfer_fail = true;
                        }
                    } else {
                        (*put_out)[cdescs[k]->orig] = tl::unexpected(
                            threw ? ErrorCode::TRANSFER_FAIL
                                  : ErrorCode::INTERNAL_ERROR);
                    }
                }
                if (transfer_fail) {
                    LOG(ERROR)
                        << "CUDA VMM staging PUT/UPSERT observed "
                           "TRANSFER_FAIL; poisoning stage against late DMA";
                    d.st = StageState::Poisoned;
                    d.rdma_uncertain = true;
                    return fail_from(pos);
                }
            } else {
                GetRes res;
                bool threw = false;
                bool transfer_fail = false;
                try {
                    res = (*get_fn)(ckeys, cbufs, csizes);
                } catch (...) {
                    threw = true;
                    transfer_fail = true;
                }
                for (size_t k = 0; k < cdescs.size() && !transfer_fail; ++k) {
                    if (k < res.size() && !res[k] &&
                        res[k].error() == ErrorCode::TRANSFER_FAIL) {
                        transfer_fail = true;
                    }
                }
                if (transfer_fail) {
                    LOG(ERROR)
                        << "CUDA VMM staging GET observed TRANSFER_FAIL; "
                           "poisoning stage against late DMA";
                    d.st = StageState::Poisoned;
                    d.rdma_uncertain = true;
                    for (size_t k = 0; k < cdescs.size(); ++k) {
                        const StagedKey* kd = cdescs[k];
                        if (!threw && k < res.size() && !res[k]) {
                            (*get_out)[kd->orig] = res[k];
                        } else {
                            set_err(kd->orig, ErrorCode::TRANSFER_FAIL);
                        }
                    }
                    return fail_from(pos);
                }
                for (size_t k = 0; k < cdescs.size(); ++k) {
                    const StagedKey* kd = cdescs[k];
                    if (k >= res.size() || !res[k]) {
                        (*get_out)[kd->orig] =
                            (k < res.size())
                                ? res[k]
                                : tl::unexpected(ErrorCode::INTERNAL_ERROR);
                        continue;
                    }
                    const int64_t got = *res[k];
                    const uint64_t g64 = static_cast<uint64_t>(got);
                    if (got < 0 ||
                        (exact ? g64 != csizes[k] : g64 > csizes[k])) {
                        set_err(kd->orig, ErrorCode::INVALID_PARAMS);
                        continue;
                    }
                    if (got == 0) {
                        (*get_out)[kd->orig] = 0;
                        continue;
                    }
                    push_slices(kd, coffs[k], static_cast<size_t>(got));
                    pending.emplace_back(kd->orig, got);
                }
                if (pending.empty()) continue;
                if (ok && (!cs || d.tier != VmmStageTier::Tier1GpuDirect)) {
                    for (const auto& h : hops) {
                        std::memcpy(h.ptr,
                                    static_cast<const char*>(d.host) + h.off,
                                    h.len);
                    }
                }
                const bool need_cu =
                    n_descs > 0 || !dops.empty() ||
                    (cs && d.tier == VmmStageTier::Tier1GpuDirect &&
                     !hops.empty());
                bool drain_failed = false;
                if (ok && need_cu) {
                    ok = RunTransfer(1, cs, d, xfer, n_descs, hops, dops,
                                     streams, drain_failed);
                    if (drain_failed) QuarantineChunkEntries(cdescs);
                }
                for (const auto& [idx, got] : pending) {
                    (*get_out)[idx] =
                        ok ? tl::expected<int64_t, ErrorCode>(got)
                           : tl::unexpected(slice_err);
                }
                if (!ok && d.st == StageState::Poisoned) return fail_from(pos);
            }
        }
    }

    template <typename ResT, typename NativeFn, typename RunFn>
    std::optional<ResT> RunBatch(int dir, const std::vector<VmmKeySlices>& keys,
                                 const ReplicateConfig* write_cfg,
                                 const NativeFn& native_fn, RunFn&& run_fn) {
        if (keys.empty()) return std::nullopt;
        OpGate gate(this);
        if (!gate.acquired) return std::nullopt;
        if (vmm_count.load(std::memory_order_acquire) == 0) {
            return std::nullopt;
        }
        if (write_cfg && write_cfg->HasPerKeyHints() &&
            !write_cfg->HasValidBatchPerKeyHints(keys.size())) {
            return ResT(keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
        }

        size_t total = 0;
        for (const auto& k : keys) total += k.count;
        std::vector<SliceInfo> infos(total);
        std::vector<size_t> key_offsets(keys.size(), 0);
        std::vector<size_t> native_idxs;
        std::vector<StagedKey> staged;
        LeaseSet leases{this, {}};
        leases.list.reserve(total);
        bool rejected = false;
        {
            std::lock_guard lk(reg_mu);
            for (size_t i = 0, off = 0; i < keys.size(); ++i) {
                key_offsets[i] = off;
                StagedKey sk{};
                int d = ClassifyLocked(i, keys[i], infos.data() + off, sk);
                off += keys[i].count;
                if (d == 0) {
                    native_idxs.push_back(i);
                } else if (d == 1) {
                    staged.push_back(sk);
                } else {
                    rejected = true;
                }
            }
            if (staged.empty() && !rejected) return std::nullopt;
            // Acquire leases for BOTH staged keys AND native keys in mixed
            // batches so UnregisterBuffer waits for every active slice.
            for (const auto& sk : staged) {
                for (size_t s = 0; s < sk.ks->count; ++s) {
                    if (sk.infos[s].st == SliceSt::Matched) {
                        leases.list.push_back(sk.infos[s].reg);
                        ++sk.infos[s].reg->leases;
                    }
                }
            }
            for (size_t idx : native_idxs) {
                const SliceInfo* ki = infos.data() + key_offsets[idx];
                for (size_t s = 0; s < keys[idx].count; ++s) {
                    if (ki[s].st == SliceSt::Matched) {
                        leases.list.push_back(ki[s].reg);
                        ++ki[s].reg->leases;
                    }
                }
            }
        }

        // Restore caller thread's CUDA context even if native_fn mutates it.
        ThreadCtxRestorer restorer;
        ResT res(keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
        if (!native_idxs.empty()) native_fn(native_idxs, res);
        if (!staged.empty()) {
            std::lock_guard dlk(dir_mu[dir]);
            std::vector<CUcontext> order;
            std::unordered_map<CUcontext, std::vector<const StagedKey*>> by_ctx;
            std::unordered_map<CUcontext, int> ctx_dev;
            std::vector<const StagedKey*> multi;
            for (const auto& kd : staged) {
                if (kd.multi) {
                    multi.push_back(&kd);
                } else {
                    auto& v = by_ctx[kd.ctx];
                    if (v.empty()) {
                        order.push_back(kd.ctx);
                        ctx_dev[kd.ctx] = kd.dev;
                    }
                    v.push_back(&kd);
                }
            }
            for (CUcontext c : order) {
                if (CtxStage* cs = EnsureCtxStage(ctx_dev[c], c)) {
                    run_fn(cs, by_ctx[c], res);
                } else {
                    for (const auto* kd : by_ctx[c]) {
                        res[kd->orig] =
                            tl::unexpected(ErrorCode::INTERNAL_ERROR);
                    }
                }
            }
            if (!multi.empty()) run_fn(nullptr, multi, res);
        }
        return res;
    }

    bool Shutdown() noexcept {
        // 1. Stop admitting new operations and wait for all in-flight ops.
        {
            std::unique_lock olk(op_mu);
            shutdown_requested = true;
            op_cv.wait(olk, [&] { return active_ops == 0; });
        }

        // 2. Exclusive teardown of all stages and registrations.
        std::scoped_lock lk(dir_mu[0], dir_mu[1], staging_mu);
        if (closed) {
            std::lock_guard rlk(reg_mu);
            return quarantined_stage_count == 0 && quarantined_regs == 0 &&
                   !quarantine_tracking_oom && !quarantined;
        }
        closed = true;
        {
            std::lock_guard rlk(reg_mu);
            reg_closed = true;
        }

        bool all_drained[2] = {true, true};
        for (auto& [ctx, cs] : ctx_stages) {
            CtxGuard g;
            const bool acq = g.Acquire(ctx);
            for (int i = 0; i < 2; ++i) {
                auto& d = cs->dir[i];
                if (!acq || d.st == StageState::Poisoned || d.rdma_uncertain) {
                    d.drained = false;
                } else if (!d.stream) {
                    d.drained = true;
                } else if (CU(cuStreamSynchronize)(d.stream) == CUDA_SUCCESS) {
                    d.drained = true;
                    (void)CU(cuStreamDestroy)(d.stream);
                    d.stream = nullptr;
                } else {
                    d.st = StageState::Poisoned;
                    d.drained = false;
                }
            }
            if (acq && !g.Release()) {
                for (int i = 0; i < 2; ++i) {
                    cs->dir[i].drained = false;
                    cs->dir[i].st = StageState::Poisoned;
                }
            }
            for (int i = 0; i < 2; ++i) all_drained[i] &= cs->dir[i].drained;
        }

        // Unregister staging MRs while TransferEngine is still live.
        for (auto& [ctx, cs] : ctx_stages) {
            (void)ctx;
            for (int i = 0; i < 2; ++i) {
                cs->dir[i].unreg_ok = UnregDir(cs->dir[i], true);
            }
        }
        for (int i = 0; i < 2; ++i) {
            fb[i].drained = all_drained[i] &&
                            fb[i].st != StageState::Poisoned &&
                            !fb[i].rdma_uncertain;
            fb[i].unreg_ok = UnregDir(fb[i], true);
        }

        // Quarantine any undrained, RDMA-uncertain, or still-registered buffers
        // BEFORE freeing cleanly drained + unregistered buffers.
        for (auto& [ctx, cs] : ctx_stages) {
            CtxGuard g;
            const bool acq = g.Acquire(ctx);
            for (int i = 0; i < 2; ++i) {
                auto& d = cs->dir[i];
                QuarantineDirLocked(cs->dev_ord, ctx, d, true);
                if (acq && d.drained) {
                    FreeDir(d, true, false);
                }
            }
            if (acq && cs->dir[0].drained && cs->dir[1].drained && cs->mod) {
                (void)CU(cuModuleUnload)(cs->mod);
                cs->mod = nullptr;
            }
        }
        ctx_stages.clear();

        if (fb[0].host || fb[1].host || fb[0].host_reg || fb[1].host_reg) {
            CtxGuard g;
            const bool acq =
                g.Acquire(fb_ctx) ||
                g.Acquire(default_ctx.load(std::memory_order_acquire));
            for (int i = 0; i < 2; ++i) {
                QuarantineDirLocked(-1, fb_ctx, fb[i], true);
                if (acq && fb[i].drained && fb[i].unreg_ok && !fb[i].host_reg) {
                    FreeDir(fb[i], true, false);
                    fb[i] = DirStage{};
                } else {
                    fb[i].st = StageState::Poisoned;
                }
            }
            fb_ctx = nullptr;
        }

        // Release retained primary contexts ONLY for devices with no
        // quarantined stages (keep contexts alive if quarantine tracking
        // OOM'd).
        if (!quarantine_tracking_oom) {
            for (auto it = retained_ctxs.begin(); it != retained_ctxs.end();) {
                const int dev_ord = it->first;
                if (quarantined_devs.count(dev_ord) == 0 &&
                    quarantined_stage_count == 0) {
                    CUdevice dev = 0;
                    if (CU(cuDeviceGet)(&dev, dev_ord) == CUDA_SUCCESS) {
                        (void)CU(cuDevicePrimaryCtxRelease)(dev);
                    }
                    it = retained_ctxs.erase(it);
                } else {
                    ++it;
                }
            }
        }
        default_ctx.store(nullptr, std::memory_order_release);

        size_t remaining_q_regs = 0;
        size_t unresolved = 0;
        {
            std::lock_guard rlk(reg_mu);
            for (auto it = reg_map.begin(); it != reg_map.end();) {
                if (it->second->quarantined ||
                    it->second->st == RegSt::Retiring) {
                    ++remaining_q_regs;
                    ++it;
                } else {
                    it = reg_map.erase(it);
                }
            }
            quarantined_regs = std::max(quarantined_regs, remaining_q_regs);
            unresolved = quarantined_stage_count + quarantined_regs +
                         (quarantine_tracking_oom ? 1u : 0u);
            vmm_count.store(unresolved, std::memory_order_release);
        }
        reg_cv.notify_all();

        const bool clean = (unresolved == 0 && !quarantined);
        if (!clean) {
            quarantined = true;
            LOG(ERROR) << "CudaVmmStaging::Shutdown finished with quarantined "
                          "resources: stages="
                       << quarantined_stage_count
                       << ", regs=" << quarantined_regs;
        }
        return clean;
    }
};

CudaVmmStaging::CudaVmmStaging(Backend backend, CudaVmmStagingConfig config)
    : impl_(std::make_unique<Impl>(std::move(backend), config)) {}

CudaVmmStaging::~CudaVmmStaging() { (void)Shutdown(); }

bool CudaVmmStaging::HasVmmBuffers() const noexcept {
    return impl_->vmm_count.load(std::memory_order_acquire) > 0;
}

tl::expected<void, ErrorCode> CudaVmmStaging::RegisterBuffer(void* buffer,
                                                             size_t size) {
    if (!buffer || size == 0 || Overflows(buffer, size)) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    Impl::OpGate gate(impl_.get());
    if (!gate.acquired) return tl::unexpected(ErrorCode::INVALID_PARAMS);

    ThreadCtxRestorer restorer;
    impl_->CaptureCtx();
    const uintptr_t base = reinterpret_cast<uintptr_t>(buffer);
    const uintptr_t end = base + size;
    {
        std::lock_guard lk(impl_->reg_mu);
        if (impl_->reg_closed) return tl::unexpected(ErrorCode::INVALID_PARAMS);
        auto it = impl_->reg_map.upper_bound(base);
        if ((it != impl_->reg_map.end() && it->second->base < end) ||
            (it != impl_->reg_map.begin() &&
             base < std::prev(it)->second->end)) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        impl_->reg_map.emplace(base,
                               std::make_shared<RegEntry>(RegEntry{base, end}));
    }

    bool committed = false;
    struct Rollback {
        Impl* i;
        uintptr_t b;
        bool& c;
        ~Rollback() noexcept {
            if (c) return;
            {
                std::lock_guard lk(i->reg_mu);
                if (auto it = i->reg_map.find(b);
                    it != i->reg_map.end() &&
                    it->second->st == RegSt::Pending) {
                    i->reg_map.erase(it);
                }
            }
            i->reg_cv.notify_all();
        }
    } rb{impl_.get(), base, committed};

    tl::expected<void, ErrorCode> native_res =
        tl::unexpected(ErrorCode::INTERNAL_ERROR);
    bool native_reg_uncertain = false;
    try {
        native_res = impl_->backend.reg_native(buffer, size);
    } catch (...) {
        native_reg_uncertain = true;
    }
    if (native_reg_uncertain) {
        {
            std::lock_guard lk(impl_->reg_mu);
            if (auto it = impl_->reg_map.find(base);
                it != impl_->reg_map.end() &&
                it->second->st == RegSt::Pending) {
                it->second->st = RegSt::Retiring;
                it->second->quarantined = true;
                ++impl_->quarantined_regs;
                committed = true;
            }
        }
        impl_->reg_cv.notify_all();
        LOG(ERROR) << "Native register_buffer threw for " << buffer
                   << "; quarantined registration entry";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    RegMode mode = RegMode::Native;
    MemKind kind = MemKind::Unknown;
    int dev = -1;
    CUcontext pctx = nullptr;
    if (native_res) {
        if (isCudaDriverAvailable()) {
            CUmemorytype mt = CU_MEMORYTYPE_HOST;
            CUresult rc =
                impl_->QueryAttr(&mt, CU_POINTER_ATTRIBUTE_MEMORY_TYPE, buffer);
            if (rc == CUDA_SUCCESS) {
                if (mt == CU_MEMORYTYPE_DEVICE) {
                    kind = MemKind::Device;
                    if (impl_->ResolveDev(buffer, dev)) {
                        pctx = impl_->RetainPrimaryCtx(dev);
                    }
                } else if (mt == CU_MEMORYTYPE_HOST) {
                    kind = MemKind::Host;
                } else {
                    kind = MemKind::Unknown;
                }
            } else if (rc == CUDA_ERROR_INVALID_VALUE) {
                // Positively verify via cudaPointerGetAttributes that this is
                // not a CUDA device pointer before classifying as Host.
                cudaPointerAttributes attr{};
                if (cudaPointerGetAttributes(&attr, buffer) == cudaSuccess) {
                    if (attr.type == cudaMemoryTypeUnregistered ||
                        attr.type == cudaMemoryTypeHost) {
                        kind = MemKind::Host;
                    } else if (attr.type == cudaMemoryTypeDevice) {
                        kind = MemKind::Device;
                        if (attr.device >= 0) {
                            dev = attr.device;
                            pctx = impl_->RetainPrimaryCtx(dev);
                        }
                    } else {
                        kind = MemKind::Unknown;
                    }
                } else {
                    (void)cudaGetLastError();
                    kind = MemKind::Unknown;
                }
            }
        }
    } else {
        // Only activate VMM fallback on transport/registration errors (never on
        // INVALID_PARAMS from duplicates, overlaps, or uninitialized client).
        CUmemorytype mt = CU_MEMORYTYPE_HOST;
        if (!IsTransportRegError(native_res.error()) ||
            !isCudaDriverAvailable() ||
            impl_->QueryAttr(&mt, CU_POINTER_ATTRIBUTE_MEMORY_TYPE, buffer) !=
                CUDA_SUCCESS ||
            mt != CU_MEMORYTYPE_DEVICE || !impl_->ResolveDev(buffer, dev) ||
            !(pctx = impl_->RetainPrimaryCtx(dev)) ||
            !impl_->VerifyVmmRange(buffer, size, dev, pctx) ||
            !impl_->EnsureCtxStage(dev, pctx)) {
            return native_res;
        }
        mode = RegMode::Vmm;
        kind = MemKind::Device;
    }

    {
        std::lock_guard lk(impl_->reg_mu);
        auto it = impl_->reg_map.find(base);
        if (!impl_->reg_closed && it != impl_->reg_map.end() &&
            it->second->st == RegSt::Pending) {
            it->second->st = RegSt::Active;
            it->second->mode = mode;
            it->second->kind = kind;
            it->second->dev = dev;
            it->second->ctx = pctx;
            if (mode == RegMode::Vmm) {
                impl_->vmm_count.fetch_add(1u, std::memory_order_release);
            }
            committed = true;
        }
    }
    if (!committed) {
        if (mode == RegMode::Native) (void)impl_->UnregSafe(buffer);
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

std::optional<tl::expected<void, ErrorCode>> CudaVmmStaging::UnregisterBuffer(
    void* buffer) {
    if (!buffer) return std::nullopt;
    Impl::OpGate gate(impl_.get());
    if (!gate.acquired) return tl::unexpected(ErrorCode::INVALID_PARAMS);

    std::shared_ptr<RegEntry> entry;
    RegMode mode = RegMode::Native;
    {
        std::unique_lock lk(impl_->reg_mu);
        auto it = impl_->reg_map.find(reinterpret_cast<uintptr_t>(buffer));
        if (it == impl_->reg_map.end()) return std::nullopt;
        entry = it->second;
        if (entry->st == RegSt::Pending) {
            return tl::unexpected(ErrorCode::NOT_REGISTERED);
        }
        // Serialize concurrent UnregisterBuffer calls on the same entry.
        impl_->reg_cv.wait(lk, [&] { return !entry->unreg_in_progress; });
        auto cur = impl_->reg_map.find(entry->base);
        if (cur == impl_->reg_map.end() || cur->second != entry) {
            return tl::unexpected(ErrorCode::NOT_REGISTERED);
        }
        if (entry->quarantined) {
            LOG(ERROR) << "Refusing to unregister quarantined buffer "
                       << buffer << " (unconfirmed GPU stream drain)";
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        entry->st = RegSt::Retiring;
        entry->unreg_in_progress = true;
        impl_->reg_cv.wait(lk, [&] { return entry->leases == 0; });
        if (entry->quarantined) {
            entry->unreg_in_progress = false;
            lk.unlock();
            impl_->reg_cv.notify_all();
            LOG(ERROR) << "Refusing to unregister quarantined buffer "
                       << buffer << " (GPU stream drain failed during op)";
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        mode = entry->mode;
        if (mode == RegMode::Vmm) {
            if (auto c2 = impl_->reg_map.find(entry->base);
                c2 != impl_->reg_map.end() && c2->second == entry) {
                impl_->reg_map.erase(c2);
                impl_->vmm_count.fetch_sub(1u, std::memory_order_release);
            }
            entry->unreg_in_progress = false;
            lk.unlock();
            impl_->reg_cv.notify_all();
            return tl::expected<void, ErrorCode>{};
        }
    }

    // Native registration: keep RegEntry in Retiring until backend.unreg_native
    // actually succeeds so overlapping re-registration is blocked and retries
    // remain possible on failure.
    struct UnregProgressGuard {
        Impl* self;
        std::shared_ptr<RegEntry> e;
        bool active = true;
        ~UnregProgressGuard() noexcept {
            if (!active) return;
            {
                std::lock_guard lk(self->reg_mu);
                e->unreg_in_progress = false;
            }
            self->reg_cv.notify_all();
        }
    } progress_guard{impl_.get(), entry, true};

    auto res = impl_->backend.unreg_native(buffer);
    {
        std::lock_guard lk(impl_->reg_mu);
        if (res.has_value() || res.error() == ErrorCode::NOT_REGISTERED) {
            if (auto cur = impl_->reg_map.find(entry->base);
                cur != impl_->reg_map.end() && cur->second == entry) {
                impl_->reg_map.erase(cur);
            }
        }
        entry->unreg_in_progress = false;
        progress_guard.active = false;
    }
    impl_->reg_cv.notify_all();
    return res;
}

std::optional<CudaVmmStaging::PutRes> CudaVmmStaging::TryBatchPut(
    const std::vector<VmmKeySlices>& keys, const ReplicateConfig& config,
    const NativePutFn& native_fn, const BatchWriteFn& staged_write_fn) {
    const BatchWriteFn& write_fn =
        staged_write_fn ? staged_write_fn : impl_->backend.batch_put_native;
    return impl_->RunBatch<PutRes>(
        0, keys, &config, native_fn,
        [&](CtxStage* cs, const auto& v, PutRes& out) {
            impl_->RunStaged(0, cs, v, &config, false, &write_fn, nullptr, &out,
                             nullptr);
        });
}

std::optional<CudaVmmStaging::PutRes> CudaVmmStaging::TryBatchUpsert(
    const std::vector<VmmKeySlices>& keys, const ReplicateConfig& config,
    const NativePutFn& native_fn, const BatchWriteFn& staged_write_fn) {
    const BatchWriteFn& write_fn =
        staged_write_fn ? staged_write_fn : impl_->backend.batch_upsert_native;
    return impl_->RunBatch<PutRes>(
        0, keys, &config, native_fn,
        [&](CtxStage* cs, const auto& v, PutRes& out) {
            impl_->RunStaged(0, cs, v, &config, false, &write_fn, nullptr, &out,
                             nullptr);
        });
}

std::optional<CudaVmmStaging::GetRes> CudaVmmStaging::TryBatchGet(
    const std::vector<VmmKeySlices>& keys, bool exact_size_match,
    const NativeGetFn& native_fn, const BatchGetFn& staged_get_fn) {
    const BatchGetFn& get_fn =
        staged_get_fn ? staged_get_fn : impl_->backend.batch_get_native;
    return impl_->RunBatch<GetRes>(
        1, keys, nullptr, native_fn,
        [&](CtxStage* cs, const auto& v, GetRes& out) {
            impl_->RunStaged(1, cs, v, nullptr, exact_size_match, nullptr,
                             &get_fn, nullptr, &out);
        });
}

bool CudaVmmStaging::Reopen() noexcept {
    {
        std::scoped_lock lk(impl_->dir_mu[0], impl_->dir_mu[1],
                            impl_->staging_mu);
        if (impl_->quarantined || impl_->quarantined_stage_count > 0 ||
            impl_->quarantine_tracking_oom) {
            return false;
        }
        {
            std::lock_guard rlk(impl_->reg_mu);
            if (impl_->quarantined_regs > 0) return false;
            impl_->reg_closed = false;
        }
        impl_->closed = false;
        impl_->CaptureCtx();
    }
    std::lock_guard olk(impl_->op_mu);
    impl_->shutdown_requested = false;
    return true;
}

bool CudaVmmStaging::Shutdown() noexcept { return impl_->Shutdown(); }

VmmStageTier CudaVmmStaging::ActiveTierForDevice(
    int device_ordinal) const noexcept {
    std::lock_guard lk(impl_->staging_mu);
    for (const auto& [ctx, cs] : impl_->ctx_stages) {
        (void)ctx;
        if (cs->dev_ord == device_ordinal) return cs->dir[0].tier;
    }
    return VmmStageTier::None;
}

void CudaVmmStaging::PoisonStageForTesting(int device_ordinal,
                                           bool is_put) noexcept {
    const int dir = is_put ? 0 : 1;
    std::scoped_lock lk(impl_->dir_mu[dir], impl_->staging_mu);
    for (auto& [ctx, cs] : impl_->ctx_stages) {
        (void)ctx;
        if (cs->dev_ord == device_ordinal) {
            cs->dir[dir].st = StageState::Poisoned;
        }
    }
}

void CudaVmmStaging::SimulateGpuStageAllocFailureForTesting(
    bool fail) noexcept {
    impl_->force_gpu_alloc_fail_for_test.store(fail, std::memory_order_release);
}

}  // namespace mooncake::device

#else  // !USE_CUDA

namespace mooncake::device {

struct CudaVmmStaging::Impl {
    Backend backend;
};

CudaVmmStaging::CudaVmmStaging(Backend backend, CudaVmmStagingConfig)
    : impl_(std::make_unique<Impl>(Impl{std::move(backend)})) {}

CudaVmmStaging::~CudaVmmStaging() = default;

bool CudaVmmStaging::HasVmmBuffers() const noexcept { return false; }

tl::expected<void, ErrorCode> CudaVmmStaging::RegisterBuffer(void* buffer,
                                                             size_t size) {
    return impl_->backend.reg_native(buffer, size);
}

std::optional<tl::expected<void, ErrorCode>> CudaVmmStaging::UnregisterBuffer(
    void*) {
    return std::nullopt;
}

std::optional<CudaVmmStaging::PutRes> CudaVmmStaging::TryBatchPut(
    const std::vector<VmmKeySlices>&, const ReplicateConfig&,
    const NativePutFn&, const BatchWriteFn&) {
    return std::nullopt;
}

std::optional<CudaVmmStaging::PutRes> CudaVmmStaging::TryBatchUpsert(
    const std::vector<VmmKeySlices>&, const ReplicateConfig&,
    const NativePutFn&, const BatchWriteFn&) {
    return std::nullopt;
}

std::optional<CudaVmmStaging::GetRes> CudaVmmStaging::TryBatchGet(
    const std::vector<VmmKeySlices>&, bool, const NativeGetFn&,
    const BatchGetFn&) {
    return std::nullopt;
}

bool CudaVmmStaging::Reopen() noexcept { return true; }

bool CudaVmmStaging::Shutdown() noexcept { return true; }

VmmStageTier CudaVmmStaging::ActiveTierForDevice(int) const noexcept {
    return VmmStageTier::None;
}

void CudaVmmStaging::PoisonStageForTesting(int, bool) noexcept {}

void CudaVmmStaging::SimulateGpuStageAllocFailureForTesting(bool) noexcept {}

}  // namespace mooncake::device

#endif  // USE_CUDA
