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

#ifndef TENT_ASCEND_LOCAL_COPY_ENGINE_H_
#define TENT_ASCEND_LOCAL_COPY_ENGINE_H_

#include <acl/acl.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <vector>

#include "tent/common/status.h"
#include "tent/common/types.h"
#include "tent/transport/ascend/hixl_engine.h"
#include "ubdma_copy.h"

namespace mooncake {
namespace tent {

// Same-engine copies: one aclrtMemcpyAsync per slice spread over several
// streams, each closed by a D2H of a host completion flag. A group is done
// when every stream it used has set its flag. Recovery reuses drained streams
// and protects consumer waits before discarding streams that failed to drain.
class LocalCopyEngine {
   public:
    // Runs one stream's issue work. The transport supplies a pool so a group
    // spread over several streams does not issue one stream at a time.
    using TaskRunner = std::function<void(std::function<void()>)>;

    explicit LocalCopyEngine(size_t event_pool_capacity = 0)
        : event_pool_capacity_(event_pool_capacity) {}
    ~LocalCopyEngine();

    LocalCopyEngine(const LocalCopyEngine&) = delete;
    LocalCopyEngine& operator=(const LocalCopyEngine&) = delete;

    // local_engine_count: how many local engines this process runs. With more
    // than one, the six copy streams are created on the first submit instead of
    // at initialize: a multi-engine process copies locally only on the devices
    // it actually serves, so creating six streams for every engine at install
    // would leave most of them unused.
    Status initialize(aclrtContext context, int32_t device_id,
                      size_t local_engine_count,
                      int32_t transfer_timeout_ms = 10000);
    void finalize();
    void setTaskRunner(TaskRunner runner, size_t worker_concurrency = 0);

    // Pass an empty vector. ACL copies record one event per participating
    // stream. Ownership passes to the caller only on successful submission.
    // A partial copy that could not be stopped returns a tracked request.
    // Poll it to a terminal status before reusing either buffer.
    Status submit(bool write, const std::vector<HixlOpDesc>& ops, void*& req,
                  std::vector<void*>& failed_handles,
                  std::vector<aclrtEvent>& completion_events,
                  bool uniform_kind = false, bool native_stream_wait = false);

    TransferStatusEnum poll(void* req);
    bool release(void* req);
    void releaseEvents(std::vector<aclrtEvent>& events, bool completed = false);
    bool aclWaitAllowed() const { return !acl_disabled_.load(); }
    std::vector<void*> failAndRecreate(
        void* failed_req,
        TransferStatusEnum reason = TransferStatusEnum::FAILED);

   private:
    struct Group {
        // One flag per stream this group used, padded apart so two streams
        // never land their completion write in the same cache line.
        void* host_flags = nullptr;
        size_t stream_count = 0;
        bool use_ubdma = false;
        std::vector<UbDmaSlotTarget> ubdma_targets;
        // A sibling can poll before the transport publishes the failure.
        std::optional<TransferStatusEnum> failure;
    };

    class ContextGuard {
       public:
        explicit ContextGuard(aclrtContext target);
        ~ContextGuard();
        bool ok() const { return ok_; }

       private:
        aclrtContext saved_{nullptr};
        bool changed_{false};
        bool ok_{false};
    };

    std::unique_ptr<Group> acquireGroupLocked();
    void recycleGroupLocked(std::unique_ptr<Group> group);
    Status createStreamsLocked();
    void destroyStreamsLocked();
    bool issueGroupLocked(size_t stream_count,
                          const std::function<bool(size_t)>& issue_stream);
    static bool flagsReady(const Group& group);
    Status allocHostFlags(Group& group);
    void freeHostFlags(Group& group);
    static volatile uint32_t* flagAt(const Group& group, size_t index);
    // True only when the streams are safe to reuse. A timeout with
    // outstanding records disables further ACL submissions.
    bool drainStreamsLocked();
    bool recoveryPendingLocked();
    std::vector<void*> failAndRecreateLocked(
        void* failed_req, bool use_ubdma,
        TransferStatusEnum reason = TransferStatusEnum::FAILED);
    static aclrtMemcpyKind memcpyKind(void* src, void* dst);

    mutable std::mutex mutex_;
    aclrtContext context_{nullptr};
    int32_t device_id_{-1};
    std::vector<aclrtStream> streams_;
    std::atomic<bool> acl_disabled_{false};
    std::vector<void*> deferred_flags_;
    const size_t event_pool_capacity_;
    std::vector<aclrtEvent> idle_events_;
    std::vector<aclrtEvent> deferred_events_;
    // Under mutex_, entries before this index wait for finalize().
    size_t retried_events_{0};
    std::unique_ptr<UbDmaCopyEngine> ubdma_engine_;
    bool ubdma_probed_{false};
    void* device_one_{nullptr};
    std::unordered_map<void*, std::unique_ptr<Group>> groups_;
    std::vector<std::unique_ptr<Group>> free_groups_;
    uint64_t next_handle_id_{1};
    TaskRunner task_runner_;
    size_t task_runner_concurrency_{0};
    int32_t transfer_timeout_ms_{10000};
    bool initialized_{false};
};

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_ASCEND_LOCAL_COPY_ENGINE_H_
