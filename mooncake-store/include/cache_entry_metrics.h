#pragma once

#include <chrono>
#include <optional>

namespace mooncake {

// One sampled store entry's lifetime. All access needs its exclusive key lock.
class CacheEntryMetrics {
   public:
    using Clock = std::chrono::steady_clock;

    // Moving between storage tiers preserves the same store residency.
    void Sync(bool resident, Clock::time_point now) {
        if (!resident) {
            born_.reset();
            return;
        }
        if (!born_) born_ = now;
    }

    std::optional<double> Evict(Clock::time_point now) {
        if (!born_) return std::nullopt;
        const double lifetime =
            std::chrono::duration<double>(now - *born_).count();
        born_.reset();
        return lifetime;
    }

   private:
    std::optional<Clock::time_point> born_;
};

}  // namespace mooncake
