#pragma once

#include <chrono>
#include <cstdint>
#include <limits>
#include <utility>

#include "common/heap_optional.h"
#include "object_runtime_state.h"

namespace mooncake {
namespace route {

// The per-object runtime state kept next to the object's metadata: the task
// in flight for the key, at most one of each kind, and the promotion retry
// candidate. It lives and dies with the object, under the same lock as its
// metadata.
//
// Every object carries one, and almost every object carries neither a task nor
// a candidate. Keep the optional task pointers and cooldown in one block.
struct ObjectState {
    // A primary write or a background task is in flight for this key.
    bool is_processing{false};
    // KV event state fits in the padding after `is_processing`, so it adds
    // zero bytes to KeySlot. Announcements may outlive availability while a
    // removed replica waits for durable finalization.
    uint8_t announced_kv_media{0};
    uint8_t live_kv_media{0};
    // An in-place overwrite invalidates the old contents even if a pending
    // REMOVED replica still retains their tier. Consumed on write release.
    bool kv_content_invalidated{false};
    // Async offload-on-evict: eviction does not try to queue this object's
    // offload again before this second of the system clock (0: no wait), set
    // when its copy failed or could not be queued for a reason other than a
    // full destination. The key stays filed at its rank in the eviction index
    // (its memory is free), so a round meets it again in its turn and passes
    // it over until then, and a round that may drop (force_evict under
    // pressure) ignores it. Fits in the padding after the fields above.
    uint32_t offload_retry_after{0};

    bool HasWorkInFlight() const noexcept {
        return is_processing || replication_task() || offloading_task() ||
               promotion_task();
    }
    bool HasTaskFields() const noexcept { return tasks_.has_value(); }

    const PieceWriteState* piece_write() const noexcept {
        if (!tasks_ || !tasks_->piece_write) {
            return nullptr;
        }
        return &*tasks_->piece_write;
    }
    PieceWriteState* piece_write() noexcept {
        if (!tasks_ || !tasks_->piece_write) {
            return nullptr;
        }
        return &*tasks_->piece_write;
    }
    PieceWriteState& EmplacePieceWrite(PieceWriteState value) {
        return Emplace(&TaskFields::piece_write, std::move(value));
    }
    void ClearPieceWrite() noexcept { Clear(&TaskFields::piece_write); }

    const ReplicationTask* replication_task() const noexcept {
        if (!tasks_ || !tasks_->replication_task) {
            return nullptr;
        }
        return &*tasks_->replication_task;
    }
    ReplicationTask* replication_task() noexcept {
        if (!tasks_ || !tasks_->replication_task) {
            return nullptr;
        }
        return &*tasks_->replication_task;
    }
    ReplicationTask& EmplaceReplicationTask(ReplicationTask value) {
        return Emplace(&TaskFields::replication_task, std::move(value));
    }
    void ClearReplicationTask() noexcept {
        Clear(&TaskFields::replication_task);
    }

    const OffloadingTask* offloading_task() const noexcept {
        if (!tasks_ || !tasks_->offloading_task) {
            return nullptr;
        }
        return &*tasks_->offloading_task;
    }
    OffloadingTask* offloading_task() noexcept {
        if (!tasks_ || !tasks_->offloading_task) {
            return nullptr;
        }
        return &*tasks_->offloading_task;
    }
    OffloadingTask& EmplaceOffloadingTask(OffloadingTask value) {
        return Emplace(&TaskFields::offloading_task, std::move(value));
    }
    void ClearOffloadingTask() noexcept { Clear(&TaskFields::offloading_task); }

    const PromotionTask* promotion_task() const noexcept {
        if (!tasks_ || !tasks_->promotion_task) {
            return nullptr;
        }
        return &*tasks_->promotion_task;
    }
    PromotionTask* promotion_task() noexcept {
        if (!tasks_ || !tasks_->promotion_task) {
            return nullptr;
        }
        return &*tasks_->promotion_task;
    }
    PromotionTask& EmplacePromotionTask(PromotionTask value) {
        return Emplace(&TaskFields::promotion_task, std::move(value));
    }
    void ClearPromotionTask() noexcept { Clear(&TaskFields::promotion_task); }

    const DynamicReplicaPending* dynamic_replication_pending() const noexcept {
        if (!tasks_ || !tasks_->dynamic_replication_pending) {
            return nullptr;
        }
        return &*tasks_->dynamic_replication_pending;
    }
    DynamicReplicaPending* dynamic_replication_pending() noexcept {
        if (!tasks_ || !tasks_->dynamic_replication_pending) {
            return nullptr;
        }
        return &*tasks_->dynamic_replication_pending;
    }
    DynamicReplicaPending& EmplaceDynamicReplicaPending(
        DynamicReplicaPending value) {
        return Emplace(&TaskFields::dynamic_replication_pending,
                       std::move(value));
    }
    void ClearDynamicReplicaPending() noexcept {
        Clear(&TaskFields::dynamic_replication_pending);
    }

    const PromotionCandidate* promotion_candidate() const noexcept {
        if (!tasks_ || !tasks_->promotion_candidate) {
            return nullptr;
        }
        return &*tasks_->promotion_candidate;
    }
    PromotionCandidate* promotion_candidate() noexcept {
        if (!tasks_ || !tasks_->promotion_candidate) {
            return nullptr;
        }
        return &*tasks_->promotion_candidate;
    }
    PromotionCandidate& EmplacePromotionCandidate(PromotionCandidate value) {
        return Emplace(&TaskFields::promotion_candidate, std::move(value));
    }
    void ClearPromotionCandidate() noexcept {
        Clear(&TaskFields::promotion_candidate);
    }

    using TimePoint = std::chrono::steady_clock::time_point;
    TimePoint dynamic_replication_cooldown() const noexcept {
        return tasks_ ? tasks_->dynamic_replication_cooldown : TimePoint{};
    }
    void SetDynamicReplicationCooldown(TimePoint until) {
        if (until != TimePoint{}) {
            EnsureTasks().dynamic_replication_cooldown = until;
        } else if (tasks_) {
            tasks_->dynamic_replication_cooldown = {};
            ReleaseIdleTasks();
        }
    }
    bool dynamic_replication_pending_indexed() const noexcept {
        return tasks_ && tasks_->dynamic_replication_pending_indexed;
    }
    void SetDynamicReplicationPendingIndexed(bool indexed) {
        if (indexed) {
            EnsureTasks().dynamic_replication_pending_indexed = true;
        } else if (tasks_) {
            tasks_->dynamic_replication_pending_indexed = false;
            ReleaseIdleTasks();
        }
    }
    bool dynamic_replication_lease_indexed() const noexcept {
        return tasks_ && tasks_->dynamic_replication_lease_indexed;
    }
    void SetDynamicReplicationLeaseIndexed(bool indexed) {
        if (indexed) {
            EnsureTasks().dynamic_replication_lease_indexed = true;
        } else if (tasks_) {
            tasks_->dynamic_replication_lease_indexed = false;
            ReleaseIdleTasks();
        }
    }

    // Whether eviction may try to queue this object's offload at `now`.
    bool OffloadRetryDue(std::chrono::system_clock::time_point now) const {
        return offload_retry_after == 0 ||
               SecondsOf(now) >= offload_retry_after;
    }
    // Holds eviction's next offload attempt back until at least `until`.
    void DelayOffloadRetry(std::chrono::system_clock::time_point until) {
        offload_retry_after = SecondsOf(until) + 1;
    }

   private:
    static uint32_t SecondsOf(std::chrono::system_clock::time_point at) {
        const auto seconds = std::chrono::duration_cast<std::chrono::seconds>(
                                 at.time_since_epoch())
                                 .count();
        return seconds <= 0 ? 0
               : seconds >= std::numeric_limits<uint32_t>::max() - 1
                   ? std::numeric_limits<uint32_t>::max() - 1
                   : static_cast<uint32_t>(seconds);
    }

    struct TaskFields {
        // Present only while is_processing is true (PiecePut).
        HeapOptional<PieceWriteState> piece_write;
        HeapOptional<ReplicationTask> replication_task;
        HeapOptional<OffloadingTask> offloading_task;
        HeapOptional<PromotionTask> promotion_task;
        // The dynamic replica proposal admitted for this key and not yet
        // started by its CopyStart, and how long the key waits before the next
        // one. Owned by DynamicReplicationController; neither is work in
        // flight.
        HeapOptional<DynamicReplicaPending> dynamic_replication_pending;
        std::chrono::steady_clock::time_point dynamic_replication_cooldown{};
        // Whether DynamicReplicationController may hold an entry for this key
        // in its pending_keys_ index or leases_ table, kept across
        // RegisterCopyStartLocked until ClearPendingLocked / unindex runs.
        bool dynamic_replication_pending_indexed{false};
        bool dynamic_replication_lease_indexed{false};
        // A promotion a transient gate turned away, waiting for a retry. It is
        // not work in flight: no task holds anything for it.
        HeapOptional<PromotionCandidate> promotion_candidate;
    };

    HeapOptional<TaskFields> tasks_;

    TaskFields& EnsureTasks() { return tasks_ ? *tasks_ : tasks_.emplace(); }

    template <typename T>
    T& Emplace(HeapOptional<T> TaskFields::* field, T&& value) {
        // Construct the task before publishing an empty block on the object.
        HeapOptional<T> task;
        task.emplace(std::move(value));
        auto& slot = EnsureTasks().*field;
        slot = std::move(task);
        return *slot;
    }

    template <typename T>
    void Clear(HeapOptional<T> TaskFields::* field) noexcept {
        if (tasks_) {
            ((*tasks_).*field).reset();
            ReleaseIdleTasks();
        }
    }

    void ReleaseIdleTasks() noexcept {
        if (!tasks_->piece_write && !tasks_->replication_task &&
            !tasks_->offloading_task && !tasks_->promotion_task &&
            !tasks_->promotion_candidate &&
            !tasks_->dynamic_replication_pending &&
            !tasks_->dynamic_replication_pending_indexed &&
            !tasks_->dynamic_replication_lease_indexed &&
            (tasks_->dynamic_replication_cooldown == TimePoint{} ||
             tasks_->dynamic_replication_cooldown <=
                 std::chrono::steady_clock::now())) {
            tasks_.reset();
        }
    }
};

}  // namespace route
}  // namespace mooncake
