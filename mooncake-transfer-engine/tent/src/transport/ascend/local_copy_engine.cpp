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

#include "tent/transport/ascend/local_copy_engine.h"

#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <thread>

#include "tent/common/utils/os.h"

namespace mooncake {
namespace tent {
namespace {
constexpr uint32_t kStreamFlags = ACL_STREAM_FAST_LAUNCH | ACL_STREAM_FAST_SYNC;
constexpr uint32_t kDoneFlag = 1;
constexpr size_t kFlagBytes = sizeof(uint32_t);
// One flag per stream, each on its own cache line.
constexpr size_t kFlagStride = 64;
// Matches the classic Ascend transport, whose copy bandwidth needs more than
// one stream to saturate a device link.
constexpr size_t kCopyStreamCount = 6;
constexpr size_t kMaxScratchCapacity = 131072U;
constexpr size_t kMaxFreeGroups = 64U;

struct LocalCopyScratch {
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

bool DestroyEventInContext(aclrtEvent event) {
    if (!event) return true;
    auto ret = aclrtDestroyEvent(event);
    if (ret == ACL_ERROR_NONE) return true;
    LOG(ERROR) << "aclrtDestroyEvent failed, ret=" << ret;
    return false;
}
}  // namespace

LocalCopyEngine::ContextGuard::ContextGuard(aclrtContext target) {
    // Same as the HIXL engine guard: a caller without a bound context, such as
    // the thread that releases the engine during shutdown, leaves nothing to
    // restore but can still run under the context passed in here.
    if (aclrtGetCurrentContext(&saved_) != ACL_ERROR_NONE) {
        saved_ = nullptr;
    }
    if (target == nullptr || saved_ == target) {
        ok_ = target != nullptr || saved_ != nullptr;
        return;
    }
    if (aclrtSetCurrentContext(target) != ACL_ERROR_NONE) {
        LOG(ERROR) << "aclrtSetCurrentContext failed, errmsg: "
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

LocalCopyEngine::~LocalCopyEngine() { finalize(); }

void LocalCopyEngine::releaseEvents(std::vector<aclrtEvent>& events,
                                    bool completed) {
    ContextGuard guard(context_);
    if (completed && event_pool_capacity_ && guard.ok()) {
        std::lock_guard<std::mutex> lock(mutex_);
        // Ex events preserve the record captured by already submitted waits.
        if (initialized_ && !acl_disabled_) {
            std::erase_if(events, [&](aclrtEvent event) {
                aclrtEventRecordedStatus status{};
                if (!event || idle_events_.size() >= event_pool_capacity_ ||
                    aclrtQueryEventStatus(event, &status) != ACL_ERROR_NONE ||
                    status != ACL_EVENT_RECORDED_STATUS_COMPLETE)
                    return false;
                idle_events_.push_back(event);
                return true;
            });
        }
    }
    if (guard.ok()) std::erase_if(events, DestroyEventInContext);
    if (events.empty()) return;
    std::lock_guard<std::mutex> lock(mutex_);
    deferred_events_.insert(deferred_events_.end(), events.begin(),
                            events.end());
    events.clear();
}

void LocalCopyEngine::destroyStreamsLocked() {
    // Never cancel a record that a consumer may already be waiting on.
    if (recoveryPendingLocked()) return;
    const bool idle = acl_disabled_;
    std::erase_if(streams_, [this, idle](aclrtStream stream) {
        if (!stream) return true;
        // A failed submit or timeout can leave work queued on the old stream.
        // Abort it before destroying the stream so a later device copy cannot
        // observe stale work from the previous generation.
        const auto abort_rc = idle ? ACL_ERROR_NONE : aclrtStreamAbort(stream);
        // Destroy can block indefinitely while work is still queued.
        auto ret = abort_rc;
        if (ret == ACL_ERROR_NONE) {
            ret = aclrtDestroyStream(stream);
            if (ret == ACL_ERROR_NONE) return true;
        }
        LOG(ERROR) << "ACL stream teardown failed on device " << device_id_
                   << " abort=" << abort_rc << " ret=" << ret;
        acl_disabled_ = true;
        return false;
    });
    if (streams_.empty()) {
        for (auto* flags : deferred_flags_) (void)aclrtFreeHost(flags);
        deferred_flags_.clear();
        acl_disabled_ = false;
    }
}

Status LocalCopyEngine::createStreamsLocked() {
    streams_.reserve(kCopyStreamCount);
    for (size_t i = 0; i < kCopyStreamCount; ++i) {
        aclrtStream stream = nullptr;
        auto ret = aclrtCreateStreamWithConfig(&stream, 0, kStreamFlags);
        if (ret != ACL_ERROR_NONE || stream == nullptr) {
            LOG(ERROR) << "aclrtCreateStreamWithConfig failed for copy stream "
                       << i << ", ret:" << ret
                       << ", errmsg:" << aclGetRecentErrMsg();
            destroyStreamsLocked();
            return Status::InternalError(
                "Create local copy stream failed" LOC_MARK);
        }
        streams_.push_back(stream);
    }
    return Status::OK();
}

std::unique_ptr<LocalCopyEngine::Group> LocalCopyEngine::acquireGroupLocked() {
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
    group->failure.reset();
    return group;
}

void LocalCopyEngine::recycleGroupLocked(std::unique_ptr<Group> group) {
    if (!group) {
        return;
    }
    group->host_flags = nullptr;
    group->stream_count = 0;
    group->use_ubdma = false;
    group->failure.reset();
    BoundVectorCapacity(group->ubdma_targets, kMaxScratchCapacity);
    if (free_groups_.size() < kMaxFreeGroups) {
        free_groups_.push_back(std::move(group));
    }
}

Status LocalCopyEngine::initialize(aclrtContext context, int32_t device_id,
                                   size_t local_engine_count,
                                   int32_t transfer_timeout_ms) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (device_one_ || !streams_.empty() || !deferred_events_.empty())
        return Status::InternalError("Local copy engine busy" LOC_MARK);
    acl_disabled_ = false;
    context_ = context;
    device_id_ = device_id;
    transfer_timeout_ms_ =
        transfer_timeout_ms > 0 ? transfer_timeout_ms : 10000;
    groups_.reserve(kMaxFreeGroups);
    // One engine keeps its streams ready for the first copy. A process with
    // several engines copies locally only on the devices it serves, so each of
    // those engines creates its six streams on the first submit instead of
    // leaving them unused from install on.
    const bool lazy_streams = local_engine_count > 1;
    ContextGuard guard(context_);
    if (!guard.ok()) {
        return Status::InternalError("Set ACL context failed" LOC_MARK);
    }
    if (!lazy_streams) {
        CHECK_STATUS(createStreamsLocked());
    }
    auto tear_down = [this]() {
        destroyStreamsLocked();
        if (device_one_ != nullptr) {
            (void)aclrtFree(device_one_);
            device_one_ = nullptr;
        }
    };
    auto ret = aclrtMalloc(&device_one_, kFlagBytes, ACL_MEM_MALLOC_HUGE_FIRST);
    if (ret != ACL_ERROR_NONE || device_one_ == nullptr) {
        device_one_ = nullptr;
        LOG(ERROR) << "aclrtMalloc device flag failed, ret:" << ret;
        tear_down();
        return Status::InternalError(
            "Alloc local copy device flag failed" LOC_MARK);
    }
    uint32_t one = kDoneFlag;
    ret = aclrtMemcpy(device_one_, kFlagBytes, &one, kFlagBytes,
                      ACL_MEMCPY_HOST_TO_DEVICE);
    if (ret != ACL_ERROR_NONE) {
        LOG(ERROR) << "aclrtMemcpy device flag failed, ret:" << ret;
        tear_down();
        return Status::InternalError(
            "Init local copy device flag failed" LOC_MARK);
    }
    initialized_ = true;
    return Status::OK();
}

void LocalCopyEngine::finalize() {
    std::lock_guard<std::mutex> lock(mutex_);
    ContextGuard guard(context_);
    task_runner_ = nullptr;
    task_runner_concurrency_ = 0;
    if (initialized_ && guard.ok() && !acl_disabled_ && !groups_.empty())
        (void)drainStreamsLocked();
    // Abort and destroy the streams before releasing the flags: a stream that
    // is still running may still be writing its group's host flag, and freeing
    // the flag first would leave that write pointing at released memory.
    if (guard.ok()) destroyStreamsLocked();
    if (ubdma_engine_) {
        ubdma_engine_->Finalize();
        ubdma_engine_.reset();
    }
    ubdma_probed_ = false;
    initialized_ = false;
    // Keep both ends of outstanding flag writes until teardown succeeds.
    if (!streams_.empty()) return;
    deferred_events_.insert(deferred_events_.end(), idle_events_.begin(),
                            idle_events_.end());
    idle_events_.clear();
    if (guard.ok()) std::erase_if(deferred_events_, DestroyEventInContext);
    retried_events_ = 0;
    for (auto& [handle, group] : groups_) {
        (void)handle;
        if (group) {
            freeHostFlags(*group);
        }
    }
    groups_.clear();
    free_groups_.clear();
    if (device_one_ != nullptr) {
        (void)aclrtFree(device_one_);
        device_one_ = nullptr;
    }
}

void LocalCopyEngine::setTaskRunner(TaskRunner runner,
                                    size_t worker_concurrency) {
    std::lock_guard<std::mutex> lock(mutex_);
    task_runner_ = std::move(runner);
    task_runner_concurrency_ = task_runner_ ? worker_concurrency : 0;
}

volatile uint32_t* LocalCopyEngine::flagAt(const Group& group, size_t index) {
    auto* base = static_cast<char*>(group.host_flags);
    return reinterpret_cast<volatile uint32_t*>(base + index * kFlagStride);
}

Status LocalCopyEngine::allocHostFlags(Group& group) {
    void* ptr = nullptr;
    auto ret = aclrtMallocHost(&ptr, group.stream_count * kFlagStride);
    if (ret != ACL_ERROR_NONE || ptr == nullptr) {
        group.host_flags = nullptr;
        return Status::InternalError(
            "Alloc local copy host flag failed" LOC_MARK);
    }
    group.host_flags = ptr;
    for (size_t i = 0; i < group.stream_count; ++i) {
        *flagAt(group, i) = 0;
    }
    return Status::OK();
}

void LocalCopyEngine::freeHostFlags(Group& group) {
    if (group.host_flags != nullptr) {
        if (acl_disabled_ && !streams_.empty()) {
            deferred_flags_.push_back(group.host_flags);
        } else {
            (void)aclrtFreeHost(group.host_flags);
        }
        group.host_flags = nullptr;
    }
}

aclrtMemcpyKind LocalCopyEngine::memcpyKind(void* src, void* dst) {
    aclrtPtrAttributes src_attrs{};
    aclrtPtrAttributes dst_attrs{};
    if (aclrtPointerGetAttributes(src, &src_attrs) != ACL_ERROR_NONE ||
        aclrtPointerGetAttributes(dst, &dst_attrs) != ACL_ERROR_NONE) {
        return ACL_MEMCPY_DEFAULT;
    }
    // ACL_MEM_LOCATION_TYPE_HOST is reserved in current CANN; real host
    // buffers report UNREGISTERED/MANAGED/HOST_NUMA. Only DEVICE is device.
    const bool src_host =
        src_attrs.location.type != ACL_MEM_LOCATION_TYPE_DEVICE;
    const bool dst_host =
        dst_attrs.location.type != ACL_MEM_LOCATION_TYPE_DEVICE;
    if (src_host && dst_host) {
        return ACL_MEMCPY_HOST_TO_HOST;
    }
    if (!src_host && !dst_host) {
        return ACL_MEMCPY_DEVICE_TO_DEVICE;
    }
    if (src_host) {
        return ACL_MEMCPY_HOST_TO_DEVICE;
    }
    return ACL_MEMCPY_DEVICE_TO_HOST;
}

// Aborting a producer can discard a record that a consumer already waits on.
bool LocalCopyEngine::drainStreamsLocked() {
    using namespace std::chrono;
    const auto deadline = steady_clock::now() + seconds(10);
    const int count = static_cast<int>(streams_.size());
    int synced = 0;
    for (int i = 0; i < count; ++i) {
        const auto share = (deadline - steady_clock::now()) / (count - i);
        if (share <= milliseconds::zero()) break;
        const auto ms = static_cast<int32_t>(ceil<milliseconds>(share).count());
        const auto ret = aclrtSynchronizeStreamWithTimeout(streams_[i], ms);
        if (ret == ACL_ERROR_NONE) {
            ++synced;
        } else {
            LOG(ERROR) << "ACL copy drain failed on device " << device_id_
                       << ", stream " << i << ", ret=" << ret;
        }
    }

    // A flag confirms a published record, not a partially submitted copy.
    // Even if all flags arrive after a sync error, discard the streams.
    for (const auto& [handle, group] : groups_) {
        if (!group || group->failure || group->use_ubdma) continue;
        while (!flagsReady(*group)) {
            if (synced == count) return false;
            if (steady_clock::now() >= deadline) {
                LOG(ERROR) << "Unconfirmed ACL records on device "
                           << device_id_;
                acl_disabled_ = true;
                return false;
            }
            std::this_thread::sleep_for(milliseconds(1));
        }
    }
    return synced == count;
}

// Failed teardown retains streams that may still write user buffers.
bool LocalCopyEngine::recoveryPendingLocked() {
    if (!acl_disabled_ || streams_.empty()) return false;
    ContextGuard guard(context_);
    if (!guard.ok()) return true;
    for (auto stream : streams_) {
        aclrtStreamStatus status{};
        if (aclrtStreamQuery(stream, &status) != ACL_ERROR_NONE ||
            status != ACL_STREAM_STATUS_COMPLETE)
            return true;
    }
    return false;
}

std::vector<void*> LocalCopyEngine::failAndRecreateLocked(
    void* failed_req, bool use_ubdma, TransferStatusEnum reason) {
    if (use_ubdma) {
        ubdma_engine_->ResetOnError();
    } else if (!drainStreamsLocked()) {
        destroyStreamsLocked();
    }
    std::vector<void*> handles;
    handles.reserve(groups_.size());
    for (auto& [handle, group] : groups_) {
        if (group->failure || group->use_ubdma != use_ubdma) continue;
        // The host flag follows the record on each participating ACL stream.
        if (!use_ubdma && handle != failed_req && flagsReady(*group)) {
            continue;
        }
        group->failure = reason;
        handles.push_back(handle);
    }
    if (!use_ubdma && !handles.empty() && recoveryPendingLocked()) return {};
    return handles;
}

std::vector<void*> LocalCopyEngine::failAndRecreate(void* failed_req,
                                                    TransferStatusEnum reason) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = groups_.find(failed_req);
    if (it == groups_.end()) return {};
    // A previous reset already failed this group. Leave newer requests alone.
    if (it->second->failure) {
        if (!it->second->use_ubdma && recoveryPendingLocked()) return {};
        return {failed_req};
    }
    // A completed copy can time out without draining newer submissions.
    if (!it->second->use_ubdma && flagsReady(*it->second)) {
        it->second->failure = reason;
        return {failed_req};
    }
    ContextGuard guard(context_);
    if (!guard.ok()) return {};
    return failAndRecreateLocked(failed_req, it->second->use_ubdma, reason);
}

Status LocalCopyEngine::submit(bool write, const std::vector<HixlOpDesc>& ops,
                               void*& req, std::vector<void*>& failed_handles,
                               std::vector<aclrtEvent>& completion_events,
                               bool uniform_kind, bool native_stream_wait) {
    req = nullptr;
    failed_handles.clear();
    std::lock_guard<std::mutex> lock(mutex_);
    if (!initialized_ || device_one_ == nullptr) {
        return Status::InternalError(
            "Local copy engine is not initialized" LOC_MARK);
    }
    ContextGuard guard(context_);
    if (!guard.ok()) {
        return Status::InternalError("Set ACL context failed" LOC_MARK);
    }
    aclrtMemcpyKind hoisted_kind = ACL_MEMCPY_DEFAULT;
    if (uniform_kind && !ops.empty()) {
        void* first_local = reinterpret_cast<void*>(ops[0].local_addr);
        void* first_remote = reinterpret_cast<void*>(ops[0].remote_addr);
        void* first_src = write ? first_local : first_remote;
        void* first_dst = write ? first_remote : first_local;
        hoisted_kind = memcpyKind(first_src, first_dst);
    }

    // Ascend A5 (950) special path: use Host HAL UB DMA directly for uniform
    // H2D/D2H batches instead of per-slice aclrtMemcpyAsync.
    if (!native_stream_wait && uniform_kind &&
        (hoisted_kind == ACL_MEMCPY_HOST_TO_DEVICE ||
         hoisted_kind == ACL_MEMCPY_DEVICE_TO_HOST) &&
        device_id_ >= 0 && ops.size() >= UbDmaCopyEngine::MinOpsForUbDma()) {
        if (!ubdma_probed_) {
            ubdma_probed_ = true;
            if (UbDmaCopyEngine::IsEnabledForCurrentSoc()) {
                auto eng = std::make_unique<UbDmaCopyEngine>();
                if (eng->Initialize(device_id_, transfer_timeout_ms_)) {
                    ubdma_engine_ = std::move(eng);
                }
            }
        }
        if (ubdma_engine_) {
            LocalCopyScratch& scratch = GetLocalCopyScratch();
            struct ScratchGuard {
                LocalCopyScratch& s;
                ~ScratchGuard() {
                    BoundVectorCapacity(s.ubdma_ops, kMaxScratchCapacity);
                    BoundVectorCapacity(s.ubdma_targets, kMaxScratchCapacity);
                }
            } scratch_guard{scratch};
            std::vector<UbDmaCopyOp>& ubdma_ops = scratch.ubdma_ops;
            ubdma_ops.clear();
            if (ubdma_ops.capacity() < ops.size()) {
                ubdma_ops.reserve(ops.size());
            }
            for (const auto& op : ops) {
                if (op.len == 0) {
                    continue;
                }
                ubdma_ops.push_back(
                    UbDmaCopyOp{write ? static_cast<uint64_t>(op.local_addr)
                                      : static_cast<uint64_t>(op.remote_addr),
                                write ? static_cast<uint64_t>(op.remote_addr)
                                      : static_cast<uint64_t>(op.local_addr),
                                op.len});
            }
            if (ubdma_ops.size() >= UbDmaCopyEngine::MinOpsForUbDma()) {
                std::vector<UbDmaSlotTarget>& targets = scratch.ubdma_targets;
                targets.clear();
                const auto ures = ubdma_engine_->Submit(
                    hoisted_kind == ACL_MEMCPY_HOST_TO_DEVICE, ubdma_ops,
                    task_runner_, targets, task_runner_concurrency_);
                if (ures == UbDmaSubmitResult::kSubmitted) {
                    auto ugroup = acquireGroupLocked();
                    ugroup->use_ubdma = true;
                    ugroup->ubdma_targets.assign(targets.begin(),
                                                 targets.end());
                    uint64_t handle_id = next_handle_id_++;
                    if (handle_id == 0) {
                        handle_id = next_handle_id_++;
                    }
                    req = reinterpret_cast<void*>(
                        static_cast<uintptr_t>(handle_id));
                    groups_[req] = std::move(ugroup);
                    return Status::OK();
                }
                if (ures == UbDmaSubmitResult::kFailed) {
                    failed_handles =
                        failAndRecreateLocked(nullptr, /*use_ubdma=*/true);
                    return Status::InternalError(
                        "UB DMA submit failed" LOC_MARK);
                }
            }
        }
    }

    if (acl_disabled_ &&
        std::all_of(groups_.begin(), groups_.end(), [](const auto& entry) {
            return entry.second->use_ubdma;
        })) {
        destroyStreamsLocked();
    }
    if (acl_disabled_) {
        return Status::InternalError("ACL copy streams unavailable" LOC_MARK);
    }
    // Retry each handle once, at most one stream set per ACL submission.
    for (size_t i = 0;
         i < kCopyStreamCount && retried_events_ < deferred_events_.size();
         ++i) {
        auto& event = deferred_events_[retried_events_];
        if (DestroyEventInContext(event)) {
            event = deferred_events_.back();
            deferred_events_.pop_back();
        } else {
            ++retried_events_;
        }
    }
    // Create streams on first use or after an unsuccessful drain.
    if (streams_.empty()) {
        CHECK_STATUS(createStreamsLocked());
    }

    auto group = acquireGroupLocked();
    // An empty group still takes one stream, so that its flag reports the
    // copies that preceded it on that stream.
    group->stream_count =
        std::min(streams_.size(), std::max<size_t>(ops.size(), 1));
    auto flag_status = allocHostFlags(*group);
    if (!flag_status.ok()) {
        recycleGroupLocked(std::move(group));
        return flag_status;
    }

    auto discard_group = [&](const char* error) {
        std::erase_if(completion_events, DestroyEventInContext);
        deferred_events_.insert(deferred_events_.end(),
                                completion_events.begin(),
                                completion_events.end());
        completion_events.clear();
        freeHostFlags(*group);
        recycleGroupLocked(std::move(group));
        return Status::InternalError(error);
    };
    const size_t stream_count = group->stream_count;
    // Reserve all events before issuing DMA so allocation failure stays local.
    completion_events.resize(stream_count);
    for (auto& event : completion_events) {
        if (!idle_events_.empty()) {
            event = idle_events_.back();
            idle_events_.pop_back();
            continue;
        }
        auto ret = event_pool_capacity_
                       ? aclrtCreateEventExWithFlag(&event, ACL_EVENT_SYNC)
                       : aclrtCreateEventWithFlag(&event, ACL_EVENT_SYNC);
        if (ret != ACL_ERROR_NONE) {
            event = nullptr;
            LOG(ERROR) << "Create ACL copy event failed on device "
                       << device_id_ << ", ret=" << ret;
            return discard_group("Create ACL copy event failed" LOC_MARK);
        }
    }
    auto issue_stream = [&](size_t stream_index) {
        aclrtStream stream = streams_[stream_index];
        for (size_t i = stream_index; i < ops.size(); i += stream_count) {
            const auto& op = ops[i];
            void* local = reinterpret_cast<void*>(op.local_addr);
            void* remote = reinterpret_cast<void*>(op.remote_addr);
            void* src = write ? local : remote;
            void* dst = write ? remote : local;
            const aclrtMemcpyKind kind =
                uniform_kind ? hoisted_kind : memcpyKind(src, dst);
            auto ret = aclrtMemcpyAsync(dst, op.len, src, op.len, kind, stream);
            if (ret != ACL_ERROR_NONE) {
                LOG(ERROR) << "aclrtMemcpyAsync failed, ret:" << ret
                           << ", errmsg:" << aclGetRecentErrMsg();
                return false;
            }
        }
        if (aclrtRecordEvent(completion_events[stream_index], stream) !=
            ACL_ERROR_NONE) {
            LOG(ERROR) << "Failed to record ACL copy completion";
            return false;
        }
        auto* host_flag = const_cast<uint32_t*>(flagAt(*group, stream_index));
        auto ret =
            aclrtMemcpyAsync(host_flag, kFlagBytes, device_one_, kFlagBytes,
                             ACL_MEMCPY_DEVICE_TO_HOST, stream);
        if (ret != ACL_ERROR_NONE) {
            LOG(ERROR) << "aclrtMemcpyAsync host flag failed, ret:" << ret
                       << ", errmsg:" << aclGetRecentErrMsg();
            return false;
        }
        return true;
    };

    if (!issueGroupLocked(stream_count, issue_stream)) {
        // Drain queued writes before releasing this unpublished group's flags.
        failed_handles = failAndRecreateLocked(nullptr, /*use_ubdma=*/false);
        if (!acl_disabled_ || streams_.empty()) {
            return discard_group("ACL copy submission failed" LOC_MARK);
        }
        group->failure = TransferStatusEnum::FAILED;
    }

    // Monotonic opaque token so a released group handle is never reused by a
    // later submission while another thread is finishing a stale poll.
    uint64_t handle_id = next_handle_id_++;
    if (handle_id == 0) {
        handle_id = next_handle_id_++;
    }
    req = reinterpret_cast<void*>(static_cast<uintptr_t>(handle_id));
    groups_[req] = std::move(group);
    return Status::OK();
}

bool LocalCopyEngine::issueGroupLocked(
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
    // this returns, and none of them waits on a stream.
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
                ContextGuard worker_guard(context_);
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

TransferStatusEnum LocalCopyEngine::poll(void* req) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = groups_.find(req);
    if (it == groups_.end() || !it->second) {
        return TransferStatusEnum::FAILED;
    }
    if (it->second->failure) {
        if (!it->second->use_ubdma && recoveryPendingLocked())
            return TransferStatusEnum::PENDING;
        return *it->second->failure;
    }
    const auto& group = *it->second;
    if (group.use_ubdma) {
        if (!ubdma_engine_) {
            return TransferStatusEnum::FAILED;
        }
        const auto pr = ubdma_engine_->Poll(group.ubdma_targets);
        if (pr == UbDmaPollResult::kCompleted) {
            return TransferStatusEnum::COMPLETED;
        }
        if (pr == UbDmaPollResult::kFailed) {
            ContextGuard guard(context_);
            failAndRecreateLocked(req, /*use_ubdma=*/true);
            return TransferStatusEnum::FAILED;
        }
        return TransferStatusEnum::PENDING;
    }
    return flagsReady(group) ? TransferStatusEnum::COMPLETED
                             : TransferStatusEnum::PENDING;
}

bool LocalCopyEngine::flagsReady(const Group& group) {
    if (!group.host_flags) return false;
    for (size_t i = 0; i < group.stream_count; ++i) {
        if (*flagAt(group, i) != kDoneFlag) return false;
    }
    return true;
}

bool LocalCopyEngine::release(void* req) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = groups_.find(req);
    if (it == groups_.end()) {
        return false;
    }
    if (it->second) {
        freeHostFlags(*it->second);
        recycleGroupLocked(std::move(it->second));
    }
    groups_.erase(it);
    return true;
}

}  // namespace tent
}  // namespace mooncake
