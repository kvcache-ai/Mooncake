#pragma once

// OffloadingReclaimer: a Reclaimer that keeps an object's data on local disk
// before its memory goes. Layered over the reclaimer that does the releasing:
//
// - An object that already has a completed local-disk replica loses nothing,
//   so its memory goes through the inner reclaimer as it is.
// - An object with an offload already in flight keeps its data through the
//   replica that offload pinned, which no plan names while pinned, so its
//   memory goes through the inner reclaimer too.
// - Otherwise one memory replica the plan names is pinned and queued for
//   offload through OffloadQueue (which owns the task and its ReplicaPin),
//   and the rest are released now.
// - Supports parallel execution whenever `inner_` does, using lock-free atomic
//   cap reservation and bounded non-forced scan early-stop (Effect::exhausted).

#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>

#include <ylt/util/tl/expected.hpp>

#include "eviction/reclaimer.h"
#include "replica.h"
#include "tenant_id.h"
#include "types.h"

namespace mooncake {
namespace eviction {

// Where offloads are queued and tracked (implemented by OffloadManager).
class OffloadQueue {
   public:
    using Clock = std::chrono::system_clock;

    struct Pushed {
        enum class Result : uint8_t {
            kQueued,
            // The destination already has as many offloads in flight as it
            // may.
            kOwnerFull,
            kRejected,
        };
        Result result = Result::kRejected;
        // The id the copy was queued with, kept on the task; 0 for none.
        uint64_t token = 0;

        [[nodiscard]] bool queued() const { return result == Result::kQueued; }
    };

    virtual ~OffloadQueue() = default;

    // Whether an active offload already pins a replica of `(tenant_id, key)`.
    [[nodiscard]] virtual bool HasActiveOffload(const TenantId& tenant_id,
                                                std::string_view key) const = 0;
    // Async: whether eviction may try to queue `(tenant_id, key)` at `now`.
    [[nodiscard]] virtual bool IsRetryDue(const TenantId& tenant_id,
                                          std::string_view key,
                                          Clock::time_point now) const {
        (void)tenant_id;
        (void)key;
        (void)now;
        return true;
    }
    // Async: holds the next offload attempt for `(tenant_id, key)` until at
    // least `until`.
    virtual void DelayRetry(const TenantId& tenant_id, std::string_view key,
                            Clock::time_point until) {
        (void)tenant_id;
        (void)key;
        (void)until;
    }
    // Pins `source` and queues a copy to its host's local disk.
    virtual Pushed Push(const TenantId& tenant_id, const std::string& key,
                        Replica& source, Clock::time_point now) = 0;
    // Whether every destination is full, so no push can succeed now.
    [[nodiscard]] virtual bool AllFull() const { return false; }
};

class OffloadingReclaimer final : public Reclaimer {
   public:
    // How long an object whose offload a destination refused (other than
    // for being full) waits before eviction asks again.
    static constexpr Clock::duration kRetryBackoff = std::chrono::seconds(1);
    // Consecutive offload rejections before a sync non-forced run stops early
    // to avoid O(N) full-table scans when queues are saturated.
    static constexpr uint32_t kMaxConsecutiveRejections = 256;

    struct Options {
        // How many offloads one sync run may queue (0 = unlimited unless
        // force_evict).
        long cap = 0;
        // Let an object go without its offload rather than keep it.
        bool force_evict = false;
        // Async offload-on-evict: no cap, and force_evict only under
        // pressure.
        bool async = false;
    };

    // `inner` and `queue` outlive the reclaimer.
    OffloadingReclaimer(Reclaimer& inner, OffloadQueue& queue, Options options)
        : inner_(inner), queue_(queue), options_(options) {}

    bool SupportsParallel() const override { return inner_.SupportsParallel(); }
    void OnRunBegin() override {
        run_queued_.store(0, std::memory_order_relaxed);
        consecutive_rejections_.store(0, std::memory_order_relaxed);
    }

    tl::expected<Effect, ErrorCode> Apply(metadata::Namespace& ns,
                                          const route::WriteGuard& hold,
                                          const Plan& plan,
                                          const Report& so_far) override;
    void TearDown(metadata::Namespace& ns,
                  const route::WriteGuard& hold) override {
        inner_.TearDown(ns, hold);
    }

    // Async: whether the runs from now on free memory a write is waiting for
    // (an allocation failed), the only time force_evict drops an object it
    // cannot queue. Set by the one thread that runs memory eviction, around
    // its run.
    void SetPressure(bool pressure) {
        pressure_.store(pressure, std::memory_order_relaxed);
    }
    // Async: whether the runs from now on may queue new offloads; without,
    // only objects already on disk (or with a copy in flight) give up
    // memory, as while eviction waits for the copies in flight to land.
    void SetQueueing(bool queueing) {
        queueing_.store(queueing, std::memory_order_relaxed);
    }

    class RunScope {
       public:
        RunScope(OffloadingReclaimer& reclaimer, bool pressure, bool queueing)
            : reclaimer_(reclaimer) {
            reclaimer_.SetPressure(pressure);
            reclaimer_.SetQueueing(queueing);
        }
        RunScope(const RunScope&) = delete;
        RunScope& operator=(const RunScope&) = delete;
        ~RunScope() {
            reclaimer_.SetPressure(false);
            reclaimer_.SetQueueing(true);
        }

       private:
        OffloadingReclaimer& reclaimer_;
    };

   private:
    // Lock-free atomic slot reservation against `options_.cap`. Returns the
    // 1-based slot index on success, or 0 if the cap is reached.
    long TryReserveCapSlot(const Report& so_far);

    // The plan carried out by the inner reclaimer, without an offload.
    tl::expected<Effect, ErrorCode> WithoutOffload(
        metadata::Namespace& ns, const route::WriteGuard& hold,
        const Plan& plan, const Report& so_far, DropReason reason);

    Reclaimer& inner_;
    OffloadQueue& queue_;
    const Options options_;
    std::atomic<bool> pressure_{false};
    std::atomic<bool> queueing_{true};
    std::atomic<long> run_queued_{0};
    std::atomic<uint32_t> consecutive_rejections_{0};
};

}  // namespace eviction
}  // namespace mooncake
