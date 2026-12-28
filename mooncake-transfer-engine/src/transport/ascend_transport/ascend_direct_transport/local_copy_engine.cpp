// Copyright 2025 Huawei Co., Ltd
// Copyright 2024 KVCache.AI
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

#include "transport/ascend_transport/ascend_direct_transport/local_copy_engine.h"

#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include "transport/transport.h"
#include "transport/ascend_transport/ascend_direct_transport/utils.h"

namespace mooncake {

namespace {

constexpr uint32_t kStreamFlags = ACL_STREAM_FAST_LAUNCH | ACL_STREAM_FAST_SYNC;
constexpr size_t kFlagBytes = sizeof(uint32_t);
constexpr size_t kFlagStride = 64;
constexpr size_t kCopyStreamCount = 6;
constexpr uint32_t kDoneFlag = 1;
constexpr int64_t kFastPollThrottleNs = 750;
constexpr int64_t kSlowPollThrottleNs = 2500;
constexpr int64_t kFastPollWindowNs = 100000;
constexpr size_t kMaxScratchCapacity = 131072U;
constexpr size_t kMaxFreeGroups = 64U;

struct MergedOp {
    void* local = nullptr;
    void* remote = nullptr;
    size_t length = 0;
};

struct LocalCopyScratch {
    std::vector<MergedOp> ops;
    std::vector<UbDmaCopyOp> ubdma_ops;
    std::vector<UbDmaSlotTarget> ubdma_targets;
};

template <typename T>
void BoundVectorCapacity(std::vector<T>& vec, size_t max_cap) {
    vec.clear();
    if (vec.capacity() > max_cap) {
        std::vector<T>().swap(vec);
    }
}

LocalCopyScratch& GetLocalCopyScratch() {
    thread_local LocalCopyScratch scratch;
    return scratch;
}

int64_t SteadyNowNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

// Only ACL_MEM_LOCATION_TYPE_DEVICE is device memory.
// ACL_MEM_LOCATION_TYPE_HOST is reserved in current CANN; imported memfd
// mappings come back as UNREGISTERED/MANAGED/HOST_NUMA, which must classify as
// host or the copy kind falls back to DEFAULT and takes the slow synchronous
// aclrtMemcpy path.
uint32_t HostLikeLocation(uint32_t type) {
    return type == ACL_MEM_LOCATION_TYPE_DEVICE ? ACL_MEM_LOCATION_TYPE_DEVICE
                                                : ACL_MEM_LOCATION_TYPE_HOST;
}

}  // namespace

LocalCopyEngine::ContextGuard::ContextGuard(aclrtContext target) {
    if (aclrtGetCurrentContext(&saved_) != ACL_ERROR_NONE) {
        saved_ = nullptr;
    }
    if (target == nullptr || saved_ == target) {
        // Already bound to target (or no target requested); avoid redundant
        // aclrtSetCurrentContext calls on the fast inline-submit path.
        ok_ = (target != nullptr || saved_ != nullptr);
        return;
    }
    if (aclrtSetCurrentContext(target) != ACL_ERROR_NONE) {
        LOG(ERROR) << "Local copy cannot bind the device context, errmsg:"
                   << aclGetRecentErrMsg();
        return;
    }
    changed_ = true;
    ok_ = true;
}

LocalCopyEngine::ContextGuard::~ContextGuard() {
    if (ok_ && changed_ && saved_ != nullptr) {
        (void)aclrtSetCurrentContext(saved_);
    }
}

volatile uint32_t* LocalCopyEngine::FlagAt(void* host_flags, size_t index) {
    auto* base = static_cast<char*>(host_flags);
    return reinterpret_cast<volatile uint32_t*>(base + index * kFlagStride);
}

void* LocalCopyEngine::DestAddr(const std::vector<Slice*>& slice_list,
                                const std::vector<void*>& dest_addrs,
                                size_t index) {
    if (!dest_addrs.empty()) {
        return dest_addrs[index];
    }
    return reinterpret_cast<void*>(slice_list[index]->ascend_direct.dest_addr);
}

LocalCopyEngine::LocalCopyEngine() = default;

LocalCopyEngine::~LocalCopyEngine() { Finalize(); }

bool LocalCopyEngine::CreateStreamsLocked() {
    DestroyStreamsLocked();
    streams_.reserve(kCopyStreamCount);
    for (size_t i = 0; i < kCopyStreamCount; ++i) {
        aclrtStream stream = nullptr;
        auto ret = aclrtCreateStreamWithConfig(&stream, 0, kStreamFlags);
        if (ret != ACL_ERROR_NONE || stream == nullptr) {
            LOG(ERROR) << "aclrtCreateStreamWithConfig failed for copy stream "
                       << i << ", ret:" << ret
                       << ", errmsg:" << aclGetRecentErrMsg();
            DestroyStreamsLocked();
            return false;
        }
        streams_.push_back(stream);
    }
    return true;
}

void LocalCopyEngine::DestroyStreamsLocked() {
    // Abort before destroying so queued work is canceled here rather than
    // surfacing on a later generation of streams.
    for (aclrtStream stream : streams_) {
        if (stream != nullptr) {
            (void)aclrtStreamAbort(stream);
            (void)aclrtDestroyStream(stream);
        }
    }
    streams_.clear();
}

std::unique_ptr<LocalCopyEngine::Group> LocalCopyEngine::AcquireGroupLocked() {
    std::unique_ptr<Group> group;
    if (!free_groups_.empty()) {
        group = std::move(free_groups_.back());
        free_groups_.pop_back();
    } else {
        group = std::make_unique<Group>();
    }
    group->host_flags = nullptr;
    group->stream_count = 0;
    group->use_ubdma = false;
    group->ubdma_targets.clear();
    group->slices.clear();
    return group;
}

void LocalCopyEngine::RecycleGroupLocked(std::unique_ptr<Group> group) {
    if (!group) {
        return;
    }
    group->host_flags = nullptr;
    group->stream_count = 0;
    group->use_ubdma = false;
    BoundVectorCapacity(group->ubdma_targets, kMaxScratchCapacity);
    BoundVectorCapacity(group->slices, kMaxScratchCapacity);
    if (free_groups_.size() < kMaxFreeGroups) {
        free_groups_.push_back(std::move(group));
    }
}

void LocalCopyEngine::FailAllGroupsLocked() {
    for (auto& group : active_groups_) {
        if (!group) {
            continue;
        }
        for (auto* slice : group->slices) {
            slice->markFailed();
        }
        if (group->host_flags != nullptr) {
            (void)aclrtFreeHost(group->host_flags);
            group->host_flags = nullptr;
        }
        RecycleGroupLocked(std::move(group));
    }
    active_groups_.clear();
    has_pending_.store(false, std::memory_order_release);
}

void LocalCopyEngine::FailAndRecreateLocked() {
    // Abort and drop the streams first: the aborts cancel any queued D2H flag
    // write, which is what makes releasing the groups' host flags safe. The
    // queued copies of every pending group are canceled with them, so those
    // groups can never complete and are failed here instead of being reported
    // as successes that never happened.
    const bool had_streams = !streams_.empty();
    DestroyStreamsLocked();
    if (ubdma_engine_) {
        ubdma_engine_->ResetOnError();
    }
    FailAllGroupsLocked();
    last_poll_ns_.store(0, std::memory_order_relaxed);
    if (had_streams && !CreateStreamsLocked()) {
        LOG(ERROR) << "Local copy cannot recreate its streams; later copies "
                      "will fail";
    }
}

int LocalCopyEngine::Initialize(aclrtContext context, int32_t transfer_timeout,
                                size_t local_engine_count, int32_t device_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    context_.store(context, std::memory_order_release);
    transfer_timeout_ = transfer_timeout;
    device_id_ = device_id;
    // One engine keeps its streams ready for the first copy. A process with
    // several engines copies locally only on the devices it serves, so each of
    // those engines creates its six streams on the first copy instead of
    // leaving them unused from install on.
    const bool lazy_streams = local_engine_count > 1;
    ContextGuard guard(context);
    if (!guard.ok()) {
        return -1;
    }
    if (!lazy_streams && !CreateStreamsLocked()) {
        return -1;
    }
    // The completion value must live in device memory so the D2H flag write is
    // ordered behind the copies on that stream. A host source would let ACL
    // complete the H2H copy early.
    auto ret = aclrtMalloc(&device_one_, kFlagBytes, ACL_MEM_MALLOC_HUGE_FIRST);
    if (ret != ACL_ERROR_NONE || device_one_ == nullptr) {
        LOG(ERROR) << "aclrtMalloc device completion flag failed, ret:" << ret;
        device_one_ = nullptr;
        DestroyStreamsLocked();
        return -1;
    }
    uint32_t one = kDoneFlag;
    ret = aclrtMemcpy(device_one_, kFlagBytes, &one, kFlagBytes,
                      ACL_MEMCPY_HOST_TO_DEVICE);
    if (ret != ACL_ERROR_NONE) {
        LOG(ERROR) << "aclrtMemcpy device completion flag failed, ret:" << ret;
        DestroyStreamsLocked();
        (void)aclrtFree(device_one_);
        device_one_ = nullptr;
        return -1;
    }
    initialized_ = true;
    return 0;
}

void LocalCopyEngine::Finalize() {
    std::lock_guard<std::mutex> lock(mutex_);
    ContextGuard guard(context_.load(std::memory_order_acquire));
    task_runner_ = nullptr;
    task_runner_concurrency_ = 0;
    // Abort and destroy the streams before releasing the flags: a stream that
    // is still running may still be writing its group's host flag, and freeing
    // the flag first would leave that write pointing at released memory.
    DestroyStreamsLocked();
    if (ubdma_engine_) {
        ubdma_engine_->Finalize();
        ubdma_engine_.reset();
    }
    ubdma_probed_ = false;
    device_id_ = -1;
    FailAllGroupsLocked();
    free_groups_.clear();
    last_poll_ns_.store(0, std::memory_order_relaxed);
    last_submit_ns_.store(0, std::memory_order_relaxed);
    if (device_one_ != nullptr) {
        (void)aclrtFree(device_one_);
        device_one_ = nullptr;
    }
    initialized_ = false;
}

void LocalCopyEngine::SetTaskRunner(TaskRunner runner,
                                    size_t worker_concurrency) {
    std::lock_guard<std::mutex> lock(mutex_);
    task_runner_ = std::move(runner);
    task_runner_concurrency_ = task_runner_ ? worker_concurrency : 0;
}

bool LocalCopyEngine::HasPending() {
    return has_pending_.load(std::memory_order_acquire);
}

void LocalCopyEngine::Poll() {
    if (!has_pending_.load(std::memory_order_acquire)) {
        return;
    }
    const int64_t now_ns = SteadyNowNs();
    const int64_t prev_ns = last_poll_ns_.load(std::memory_order_relaxed);
    const int64_t submit_ns = last_submit_ns_.load(std::memory_order_relaxed);
    const int64_t throttle_ns =
        (submit_ns != 0 && now_ns - submit_ns < kFastPollWindowNs)
            ? kFastPollThrottleNs
            : kSlowPollThrottleNs;
    if (prev_ns != 0 && now_ns - prev_ns < throttle_ns) {
        return;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    if (!initialized_ || active_groups_.empty()) {
        return;
    }
    last_poll_ns_.store(now_ns, std::memory_order_relaxed);
    std::unique_ptr<ContextGuard> guard;
    auto ensure_context = [&]() {
        if (!guard) {
            guard = std::make_unique<ContextGuard>(
                context_.load(std::memory_order_acquire));
        }
    };
    const auto now = std::chrono::steady_clock::now();
    bool expired = false;
    bool ubdma_failed = false;
    for (size_t i = 0; i < active_groups_.size();) {
        Group& group = *active_groups_[i];
        bool done = true;
        if (group.use_ubdma) {
            const auto pr = ubdma_engine_
                                ? ubdma_engine_->Poll(group.ubdma_targets)
                                : UbDmaPollResult::kFailed;
            if (pr == UbDmaPollResult::kFailed) {
                ubdma_failed = true;
                break;
            }
            done = (pr == UbDmaPollResult::kCompleted);
        } else {
            for (size_t s = 0; s < group.stream_count; ++s) {
                if (*FlagAt(group.host_flags, s) != kDoneFlag) {
                    done = false;
                    break;
                }
            }
        }
        if (done) {
            // The flag writes have landed, so ACL is no longer touching this
            // group's buffers. Only bind ACL context when releasing ACL flags.
            if (group.host_flags != nullptr) {
                ensure_context();
                (void)aclrtFreeHost(group.host_flags);
                group.host_flags = nullptr;
            }
            Transport::Slice::markSuccessBatch(group.slices);
            auto completed = std::move(active_groups_[i]);
            if (i + 1 < active_groups_.size()) {
                active_groups_[i] = std::move(active_groups_.back());
            }
            active_groups_.pop_back();
            RecycleGroupLocked(std::move(completed));
            if (active_groups_.empty()) {
                has_pending_.store(false, std::memory_order_release);
            }
            continue;
        }
        if (now >= group.deadline) {
            expired = true;
            break;
        }
        ++i;
    }
    if (ubdma_failed || expired) {
        // A group failed or missed its deadline. Resetting UBDMA / recreating
        // the streams drops whatever is still queued on them; every group that
        // shared them loses its completion signals, so they all fail together
        // instead of hanging until their own deadline.
        ensure_context();
        if (ubdma_failed) {
            LOG(ERROR) << "Local copy UBDMA poll failed, resetting UBDMA "
                          "engine and aborting copy streams";
        } else {
            LOG(ERROR) << "Local copy timed out after " << transfer_timeout_
                       << " ms, aborting and recreating the copy streams";
        }
        FailAndRecreateLocked();
    }
}

aclrtMemcpyKind LocalCopyEngine::GetMemcpyKind(TransferRequest::OpCode opcode,
                                               aclrtPtrAttributes& src_attrs,
                                               aclrtPtrAttributes& dst_attrs) {
    const uint32_t src_type = HostLikeLocation(src_attrs.location.type);
    const uint32_t dst_type = HostLikeLocation(dst_attrs.location.type);
    if (src_type == ACL_MEM_LOCATION_TYPE_HOST &&
        dst_type == ACL_MEM_LOCATION_TYPE_HOST) {
        return ACL_MEMCPY_HOST_TO_HOST;
    }
    if (src_type == ACL_MEM_LOCATION_TYPE_DEVICE &&
        dst_type == ACL_MEM_LOCATION_TYPE_DEVICE) {
        return ACL_MEMCPY_DEVICE_TO_DEVICE;
    }
    if (src_type == ACL_MEM_LOCATION_TYPE_HOST &&
        dst_type == ACL_MEM_LOCATION_TYPE_DEVICE) {
        return (opcode == TransferRequest::WRITE) ? ACL_MEMCPY_HOST_TO_DEVICE
                                                  : ACL_MEMCPY_DEVICE_TO_HOST;
    }
    if (src_type == ACL_MEM_LOCATION_TYPE_DEVICE &&
        dst_type == ACL_MEM_LOCATION_TYPE_HOST) {
        return (opcode == TransferRequest::WRITE) ? ACL_MEMCPY_DEVICE_TO_HOST
                                                  : ACL_MEMCPY_HOST_TO_DEVICE;
    }
    return ACL_MEMCPY_DEFAULT;
}

void LocalCopyEngine::CopyWithSync(TransferRequest::OpCode opcode,
                                   const std::vector<Slice*>& slice_list,
                                   const std::vector<void*>& dest_addrs,
                                   aclrtMemcpyKind kind) {
    for (size_t i = 0; i < slice_list.size(); ++i) {
        auto& slice = slice_list[i];
        auto local_ptr = slice->source_addr;
        auto remote_ptr = DestAddr(slice_list, dest_addrs, i);
        aclError ret;
        if (opcode == TransferRequest::WRITE) {
            ret = aclrtMemcpy(remote_ptr, slice->length, local_ptr,
                              slice->length, kind);
        } else {
            ret = aclrtMemcpy(local_ptr, slice->length, remote_ptr,
                              slice->length, kind);
        }
        if (ret == ACL_ERROR_NONE) {
            VLOG(1) << "Copy with aclrtMemcpy suc.";
            slice->markSuccess();
        } else {
            LOG(ERROR) << "aclrtMemcpy failed, ret:" << ret;
            slice->markFailed();
        }
    }
}

bool LocalCopyEngine::IssueGroupLocked(
    size_t stream_count, const std::function<bool(size_t)>& issue_stream) {
    if (!task_runner_ || stream_count <= 1) {
        bool ok = true;
        for (size_t i = 0; i < stream_count; ++i) {
            ok = issue_stream(i) && ok;
        }
        return ok;
    }
    // One task per stream, so a worker that is slow to pick up its task cannot
    // hold back the streams the others own. Every task is done issuing before
    // this returns, and none of them waits on a stream; that is why the caller
    // can hold mutex_ across the whole group.
    struct IssueState {
        std::mutex mutex;
        std::condition_variable cv;
        size_t done = 0;
        bool failed = false;
    };
    auto state = std::make_shared<IssueState>();
    for (size_t i = 0; i < stream_count; ++i) {
        task_runner_([this, &issue_stream, state, i]() {
            // The worker issues on this engine's streams, so it needs the
            // engine's context, not whatever the pool thread last had.
            bool ok = false;
            try {
                ContextGuard worker_guard(
                    context_.load(std::memory_order_acquire));
                ok = worker_guard.ok() && issue_stream(i);
            } catch (...) {
                // The submitter waits on this counter, so a thrown task must
                // still report itself instead of leaving it blocked forever.
                ok = false;
            }
            {
                std::lock_guard<std::mutex> lock(state->mutex);
                state->failed = state->failed || !ok;
                ++state->done;
            }
            state->cv.notify_one();
        });
    }
    std::unique_lock<std::mutex> wait_lock(state->mutex);
    state->cv.wait(wait_lock, [&state, stream_count] {
        return state->done == stream_count;
    });
    return !state->failed;
}

void LocalCopyEngine::Copy(TransferRequest::OpCode opcode,
                           const std::vector<Slice*>& slice_list,
                           const std::vector<void*>& dest_addrs) {
    if (slice_list.empty()) {
        return;
    }
    if (!dest_addrs.empty() && dest_addrs.size() != slice_list.size()) {
        LOG(ERROR) << "Rebased destination count " << dest_addrs.size()
                   << " does not match slice count " << slice_list.size();
        for (auto* slice : slice_list) {
            slice->markFailed();
        }
        return;
    }

    // Bind the owning device context before querying ACL pointer attributes or
    // running synchronous copies (inline dispatch callers may have no context
    // or another device's context bound), while keeping classification and
    // coalescing outside mutex_ so Poll() is not stalled.
    const aclrtContext ctx = context_.load(std::memory_order_acquire);
    ContextGuard guard(ctx);
    if (!guard.ok()) {
        for (auto* slice : slice_list) {
            slice->markFailed();
        }
        return;
    }
    aclrtPtrAttributes src_attrs;
    if (aclrtPointerGetAttributes(slice_list[0]->source_addr, &src_attrs) !=
        ACL_ERROR_NONE) {
        LOG(ERROR) << "aclrtPointerGetAttributes failed for source";
        for (auto* slice : slice_list) {
            slice->markFailed();
        }
        return;
    }
    aclrtPtrAttributes dst_attrs;
    auto* first_dest = DestAddr(slice_list, dest_addrs, 0);
    if (aclrtPointerGetAttributes(first_dest, &dst_attrs) != ACL_ERROR_NONE) {
        LOG(ERROR) << "aclrtPointerGetAttributes failed for destination";
        for (auto* slice : slice_list) {
            slice->markFailed();
        }
        return;
    }
    const auto kind = GetMemcpyKind(opcode, src_attrs, dst_attrs);
    LocalCopyScratch& scratch = GetLocalCopyScratch();
    std::vector<MergedOp>& ops = scratch.ops;
    ops.clear();
    if (ops.capacity() < slice_list.size()) {
        ops.reserve(slice_list.size());
    }
    struct ScratchGuard {
        LocalCopyScratch& s;
        ~ScratchGuard() {
            BoundVectorCapacity(s.ops, kMaxScratchCapacity);
            BoundVectorCapacity(s.ubdma_ops, kMaxScratchCapacity);
            BoundVectorCapacity(s.ubdma_targets, kMaxScratchCapacity);
        }
    } scratch_guard{scratch};
    bool already_sorted = true;
    uintptr_t prev_remote = 0;
    uintptr_t prev_local = 0;
    const bool has_dest_addrs = !dest_addrs.empty();
    for (size_t i = 0; i < slice_list.size(); ++i) {
        const size_t len = slice_list[i]->length;
        if (len == 0) {
            continue;
        }
        void* local_ptr = slice_list[i]->source_addr;
        void* remote_ptr = has_dest_addrs
                               ? dest_addrs[i]
                               : reinterpret_cast<void*>(
                                     slice_list[i]->ascend_direct.dest_addr);
        const auto remote_addr = reinterpret_cast<uintptr_t>(remote_ptr);
        const auto local_addr = reinterpret_cast<uintptr_t>(local_ptr);
        if (!ops.empty() && already_sorted &&
            (remote_addr < prev_remote ||
             (remote_addr == prev_remote && local_addr < prev_local))) {
            already_sorted = false;
        }
        prev_remote = remote_addr;
        prev_local = local_addr;
        ops.push_back(MergedOp{local_ptr, remote_ptr, len});
    }
    if (!ops.empty()) {
        if (!already_sorted) {
            // TENT sorts merged candidates by target offset before merging. Do
            // the same so slices that arrive interleaved (for example K/V
            // pairs) still coalesce.
            std::sort(ops.begin(), ops.end(),
                      [](const MergedOp& a, const MergedOp& b) {
                          if (a.remote != b.remote) {
                              return reinterpret_cast<uintptr_t>(a.remote) <
                                     reinterpret_cast<uintptr_t>(b.remote);
                          }
                          return reinterpret_cast<uintptr_t>(a.local) <
                                 reinterpret_cast<uintptr_t>(b.local);
                      });
        }
        size_t write_idx = 0;
        for (size_t i = 1; i < ops.size(); ++i) {
            auto& last = ops[write_idx];
            const auto& cur = ops[i];
            const auto last_local = reinterpret_cast<uintptr_t>(last.local);
            const auto last_remote = reinterpret_cast<uintptr_t>(last.remote);
            const auto cur_local = reinterpret_cast<uintptr_t>(cur.local);
            const auto cur_remote = reinterpret_cast<uintptr_t>(cur.remote);
            if (cur.length > 0 &&
                last.length <=
                    std::numeric_limits<size_t>::max() - cur.length &&
                last_local <=
                    std::numeric_limits<uintptr_t>::max() - last.length &&
                last_remote <=
                    std::numeric_limits<uintptr_t>::max() - last.length &&
                last_local + last.length == cur_local &&
                last_remote + last.length == cur_remote) {
                last.length += cur.length;
            } else {
                ++write_idx;
                if (write_idx != i) {
                    ops[write_idx] = cur;
                }
            }
        }
        ops.resize(write_idx + 1);
    }
    if (VLOG_IS_ON(1)) {
        size_t total_bytes = 0;
        for (const auto& op : ops) {
            total_bytes += op.length;
        }
        VLOG(1) << "LocalCopy kind=" << static_cast<int>(kind)
                << " slices=" << slice_list.size() << " ops=" << ops.size()
                << " bytes=" << total_bytes
                << " src_type=" << src_attrs.location.type
                << " dst_type=" << dst_attrs.location.type
                << " opcode=" << static_cast<int>(opcode);
    }
    if (kind == ACL_MEMCPY_HOST_TO_HOST || kind == ACL_MEMCPY_DEFAULT) {
        CopyWithSync(opcode, slice_list, dest_addrs, kind);
        return;
    }

    std::lock_guard<std::mutex> lock(mutex_);
    if (!initialized_ || device_one_ == nullptr) {
        LOG(ERROR) << "Local copy engine is not initialized";
        for (auto* slice : slice_list) {
            slice->markFailed();
        }
        return;
    }
    // Ascend A5 (950) special path: use Host HAL UB DMA directly for batched
    // H2D/D2H transfers instead of per-slice aclrtMemcpyAsync. Falls back
    // seamlessly to ACL stream copy on unregistered memory or small batches.
    if ((kind == ACL_MEMCPY_HOST_TO_DEVICE ||
         kind == ACL_MEMCPY_DEVICE_TO_HOST) &&
        ops.size() >= UbDmaCopyEngine::MinOpsForUbDma()) {
        if (!ubdma_probed_) {
            ubdma_probed_ = true;
            if (device_id_ < 0) {
                int32_t resolved_dev = -1;
                if (aclrtGetDevice(&resolved_dev) == ACL_ERROR_NONE) {
                    device_id_ = resolved_dev;
                }
            }
            if (device_id_ >= 0 && UbDmaCopyEngine::IsEnabledForCurrentSoc()) {
                auto eng = std::make_unique<UbDmaCopyEngine>();
                if (eng->Initialize(device_id_, transfer_timeout_)) {
                    ubdma_engine_ = std::move(eng);
                }
            }
        }
        if (ubdma_engine_) {
            std::vector<UbDmaCopyOp>& ubdma_ops = scratch.ubdma_ops;
            ubdma_ops.clear();
            if (ubdma_ops.capacity() < ops.size()) {
                ubdma_ops.reserve(ops.size());
            }
            const bool is_write = (opcode == TransferRequest::WRITE);
            for (const auto& op : ops) {
                ubdma_ops.push_back(UbDmaCopyOp{
                    reinterpret_cast<uintptr_t>(is_write ? op.local
                                                         : op.remote),
                    reinterpret_cast<uintptr_t>(is_write ? op.remote
                                                         : op.local),
                    op.length});
            }
            std::vector<UbDmaSlotTarget>& targets = scratch.ubdma_targets;
            targets.clear();
            const auto ures = ubdma_engine_->Submit(
                kind == ACL_MEMCPY_HOST_TO_DEVICE, ubdma_ops, task_runner_,
                targets, task_runner_concurrency_);
            if (ures == UbDmaSubmitResult::kSubmitted) {
                auto group = AcquireGroupLocked();
                group->use_ubdma = true;
                group->ubdma_targets.assign(targets.begin(), targets.end());
                group->slices.assign(slice_list.begin(), slice_list.end());
                group->deadline = std::chrono::steady_clock::now() +
                                  std::chrono::milliseconds(transfer_timeout_);
                active_groups_.push_back(std::move(group));
                last_submit_ns_.store(SteadyNowNs(), std::memory_order_relaxed);
                last_poll_ns_.store(0, std::memory_order_relaxed);
                has_pending_.store(true, std::memory_order_release);
                return;
            }
            if (ures == UbDmaSubmitResult::kFailed) {
                FailAndRecreateLocked();
                for (auto* slice : slice_list) {
                    slice->markFailed();
                }
                return;
            }
        }
    }

    // An engine of a multi-engine process creates its six streams on its first
    // copy, under the lock and with the device context already bound.
    if (streams_.empty() && !CreateStreamsLocked()) {
        LOG(ERROR) << "Local copy cannot create its streams on first use";
        for (auto* slice : slice_list) {
            slice->markFailed();
        }
        return;
    }

    auto group = AcquireGroupLocked();
    // An empty group still takes one stream, so that its flag reports the
    // copies that preceded it on that stream.
    group->stream_count =
        std::min(streams_.size(), std::max<size_t>(ops.size(), 1));
    group->slices.assign(slice_list.begin(), slice_list.end());
    group->deadline = std::chrono::steady_clock::now() +
                      std::chrono::milliseconds(transfer_timeout_);
    if (aclrtMallocHost(&group->host_flags,
                        group->stream_count * kFlagStride) != ACL_ERROR_NONE ||
        group->host_flags == nullptr) {
        LOG(ERROR) << "Alloc local copy host flags failed";
        RecycleGroupLocked(std::move(group));
        for (auto* slice : slice_list) {
            slice->markFailed();
        }
        return;
    }
    for (size_t i = 0; i < group->stream_count; ++i) {
        *FlagAt(group->host_flags, i) = 0;
    }

    const size_t stream_count = group->stream_count;
    auto issue_stream = [&](size_t stream_index) {
        aclrtStream stream = streams_[stream_index];
        for (size_t index = stream_index; index < ops.size();
             index += stream_count) {
            const auto& op = ops[index];
            aclError ret;
            if (opcode == TransferRequest::WRITE) {
                ret = aclrtMemcpyAsync(op.remote, op.length, op.local,
                                       op.length, kind, stream);
            } else {
                ret = aclrtMemcpyAsync(op.local, op.length, op.remote,
                                       op.length, kind, stream);
            }
            if (ret != ACL_ERROR_NONE) {
                LOG(ERROR) << "Local copy aclrtMemcpyAsync failed, ret:" << ret
                           << ", errmsg:" << aclGetRecentErrMsg();
                return false;
            }
        }
        auto* host_flag =
            const_cast<uint32_t*>(FlagAt(group->host_flags, stream_index));
        auto ret =
            aclrtMemcpyAsync(host_flag, kFlagBytes, device_one_, kFlagBytes,
                             ACL_MEMCPY_DEVICE_TO_HOST, stream);
        if (ret != ACL_ERROR_NONE) {
            LOG(ERROR) << "Local copy aclrtMemcpyAsync host flag failed, ret:"
                       << ret << ", errmsg:" << aclGetRecentErrMsg();
            return false;
        }
        return true;
    };

    if (!IssueGroupLocked(stream_count, issue_stream)) {
        // The group has work queued on the streams; the abort in
        // FailAndRecreateLocked cancels it, so it is safe to release the flags
        // and fail the slices after it. This group is not in active_groups_
        // yet, so FailAllGroupsLocked does not touch it.
        FailAndRecreateLocked();
        for (auto* slice : slice_list) {
            slice->markFailed();
        }
        (void)aclrtFreeHost(group->host_flags);
        group->host_flags = nullptr;
        RecycleGroupLocked(std::move(group));
        return;
    }
    active_groups_.push_back(std::move(group));
    last_submit_ns_.store(SteadyNowNs(), std::memory_order_relaxed);
    last_poll_ns_.store(0, std::memory_order_relaxed);
    has_pending_.store(true, std::memory_order_release);
}

}  // namespace mooncake
