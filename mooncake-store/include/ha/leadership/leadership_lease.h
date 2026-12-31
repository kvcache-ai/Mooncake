#pragma once
#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>

namespace mooncake::ha {

// Local lower bound on one leadership session's expiry; backends publish only
// acknowledged renewals measured from request start.
class LeadershipLease {
   public:
    using Clock = std::chrono::steady_clock;
    using Ms = std::chrono::milliseconds;
    using Observer = int64_t (*)(void*, int64_t, int64_t);

    bool Valid() const noexcept { return ValidAt(Clock::now()); }
    bool ValidAt(Clock::time_point now) const noexcept {
        return deadline_ms_.load(std::memory_order_acquire) > ToMillis(now);
    }
    void Confirm(Clock::time_point started, Ms ttl) noexcept {
        if (ttl > Ms::zero()) {
            ConfirmFrom(ToMillis(started), ttl.count());
        }
    }
    // Permanent for this term, even if a renewal races it.
    void Invalidate() noexcept {
        deadline_ms_.store(kInvalid, std::memory_order_release);
    }
    // ttl_ms <= 0 samples the monotonic clock; > 0 publishes acked duration.
    static int64_t Observe(void* p, int64_t started_ms,
                           int64_t ttl_ms) noexcept {
        if (ttl_ms <= 0) return ToMillis(Clock::now());
        if (p)
            static_cast<LeadershipLease*>(p)->ConfirmFrom(started_ms, ttl_ms);
        return 0;
    }

   private:
    static int64_t ToMillis(Clock::time_point time) noexcept {
        return std::chrono::duration_cast<Ms>(time.time_since_epoch()).count();
    }
    void ConfirmFrom(int64_t started_ms, int64_t ttl_ms) noexcept {
        constexpr auto kMax = std::numeric_limits<int64_t>::max();
        const int64_t deadline = (started_ms > 0 && ttl_ms > kMax - started_ms)
                                     ? kMax
                                     : started_ms + ttl_ms;
        auto prev = deadline_ms_.load(std::memory_order_acquire);
        while (prev != kInvalid && prev < deadline &&
               !deadline_ms_.compare_exchange_weak(prev, deadline,
                                                   std::memory_order_release,
                                                   std::memory_order_relaxed)) {
        }
    }

    static constexpr auto kInvalid = std::numeric_limits<int64_t>::min();
    std::atomic<int64_t> deadline_ms_{kInvalid + 1};
};

}  // namespace mooncake::ha
