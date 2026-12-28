#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <optional>

namespace mooncake {
namespace test {
class MasterServiceTestPeer;
}  // namespace test

namespace eviction {

// Coordinates event-driven memory eviction wakeups, continuous draining,
// below-watermark failure coalescing, and no-progress backoff for the
// background eviction thread.
class EvictionCoordinator {
   public:
    struct Options {
        std::chrono::milliseconds idle_sleep{10};
        std::chrono::milliseconds no_progress_backoff{10};
        // A put over the high watermark wakes the thread only when it is
        // idle, not out of the idle_sleep pacing after a round. For async
        // offload-on-evict, whose memory goes as copies land: usage stays
        // over the watermark while they are in flight, and every put would
        // otherwise run a round.
        bool coalesce_high_watermark{false};
    };

    explicit EvictionCoordinator(Options options);
    EvictionCoordinator() : EvictionCoordinator(Options{}) {}

    // Returns true while memory eviction is in its no-progress backoff window.
    [[nodiscard]] bool IsInMemoryNoProgressBackoff() const noexcept {
        return mem_state_.load(std::memory_order_acquire) == MemState::kBackoff;
    }

    // Returns true while below-watermark allocation failures are being
    // coalesced to the idle_sleep cadence.
    [[nodiscard]] bool IsInMemoryAllocCooldown() const noexcept {
        return mem_state_.load(std::memory_order_acquire) ==
               MemState::kAllocCooldown;
    }

    // Wakes the eviction thread immediately when global memory exceeds the
    // high watermark (bypasses below-watermark alloc-failure cooldown, unless
    // coalesce_high_watermark).
    void NotifyMemoryHighWatermark() {
        auto state = mem_state_.load(std::memory_order_relaxed);
        while (state == MemState::kIdle ||
               (state == MemState::kAllocCooldown &&
                !options_.coalesce_high_watermark)) {
            if (mem_state_.compare_exchange_weak(state, MemState::kWakePending,
                                                 std::memory_order_acq_rel,
                                                 std::memory_order_relaxed)) {
                NotifyMemoryPressureSlow();
                return;
            }
        }
    }

    // Wakes the eviction thread on a memory allocation failure when idle.
    // Subsequent below-watermark failures are coalesced during cooldown.
    void NotifyMemoryAllocFailure() {
        auto expected = MemState::kIdle;
        if (mem_state_.load(std::memory_order_relaxed) != MemState::kIdle ||
            !mem_state_.compare_exchange_strong(
                expected, MemState::kWakePending, std::memory_order_acq_rel,
                std::memory_order_relaxed)) {
            return;
        }
        NotifyMemoryPressureSlow();
    }

    // Records whether a memory eviction round freed space.
    // When pace_alloc_failures is true for a productive round, subsequent
    // below-watermark allocation failures are coalesced to idle_sleep.
    // A round over which async progress was notified (since the previous
    // round was recorded) counts as productive: what it found shut may have
    // opened meanwhile.
    void RecordMemoryRound(bool freed_memory, bool pace_alloc_failures = false);

    // Async work that eviction waits on made progress (an offload ended, so
    // its memory went or its owner has room again): ends a no-progress
    // backoff and wakes the eviction thread.
    void NotifyAsyncProgress();

    // Waits until the next eviction cycle, or returns immediately when
    // draining.
    void WaitForNextCycle(bool keep_draining_memory);

    // Signals shutdown and wakes the eviction thread immediately.
    void Stop();

   private:
    friend class ::mooncake::test::MasterServiceTestPeer;

    enum class MemState : uint8_t {
        kIdle,
        kAllocCooldown,
        kWakePending,
        kBackoff,
    };

    void NotifyMemoryPressureSlow();

    void SetIdleSleepForTesting(std::chrono::milliseconds idle_sleep) {
        {
            std::lock_guard lock(mutex_);
            options_.idle_sleep = idle_sleep;
            mem_state_.store(MemState::kWakePending, std::memory_order_release);
        }
        wake_cv_.notify_all();
    }

    // Guarded by mutex_.
    Options options_;

    alignas(64) std::atomic<MemState> mem_state_{MemState::kIdle};

    alignas(64) mutable std::mutex mutex_;
    std::condition_variable wake_cv_;
    std::optional<std::chrono::steady_clock::time_point> mem_backoff_until_;
    std::optional<std::chrono::steady_clock::time_point>
        mem_alloc_cooldown_until_;
    // NotifyAsyncProgress calls, and their count when the last round was
    // recorded.
    uint64_t async_progress_{0};
    uint64_t async_progress_recorded_{0};
    std::atomic<bool> waiting_{false};
    bool stopped_{false};
};

}  // namespace eviction
}  // namespace mooncake
