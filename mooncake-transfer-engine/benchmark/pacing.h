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

#ifndef TEBENCH_PACING_H
#define TEBENCH_PACING_H

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <thread>

namespace mooncake {
namespace tent {

enum class PacingMode {
    CLOSED,
    OPEN,
};

// Coordinates per-worker request pacing in either closed-loop (delay after
// completion) or open-loop (fixed-rate absolute deadlines using sleep+spin).
class RequestPacer {
   public:
    static constexpr uint64_t kSpinThresholdNs = 200000ull;  // 200 us

    using ClockFn = std::function<uint64_t()>;
    using SleepFn = std::function<void(uint64_t)>;

    static uint64_t defaultClockNs() {
        const auto now = std::chrono::steady_clock::now().time_since_epoch();
        return static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(now).count());
    }

    static void defaultSleepNs(uint64_t ns) {
        std::this_thread::sleep_for(std::chrono::nanoseconds(ns));
    }

    RequestPacer(PacingMode mode, uint64_t interval_ns,
                 ClockFn now_ns = defaultClockNs,
                 SleepFn sleep_ns = defaultSleepNs)
        : mode_(mode),
          interval_ns_(interval_ns),
          now_ns_(std::move(now_ns)),
          sleep_ns_(std::move(sleep_ns)) {}

    void reset(uint64_t first_deadline_ns = 0) {
        next_deadline_ns_ = first_deadline_ns;
    }

    // Waits until the next request may be issued and returns the request's
    // scheduled issue timestamp in nanoseconds.
    uint64_t waitForNextSlot() {
        if (interval_ns_ == 0) {
            return now_ns_();
        }
        if (mode_ == PacingMode::CLOSED) {
            const uint64_t target_ns = now_ns_() + interval_ns_;
            while (now_ns_() < target_ns) {
                std::this_thread::yield();
            }
            return now_ns_();
        }
        uint64_t scheduled_ns = next_deadline_ns_;
        if (scheduled_ns == 0) {
            scheduled_ns = now_ns_();
        }
        next_deadline_ns_ = scheduled_ns + interval_ns_;
        while (true) {
            const uint64_t current_ns = now_ns_();
            if (current_ns >= scheduled_ns) {
                break;
            }
            const uint64_t remaining_ns = scheduled_ns - current_ns;
            if (remaining_ns > kSpinThresholdNs) {
                sleep_ns_(remaining_ns - kSpinThresholdNs);
            } else {
                std::this_thread::yield();
            }
        }
        return scheduled_ns;
    }

    PacingMode mode() const { return mode_; }
    uint64_t intervalNs() const { return interval_ns_; }

   private:
    PacingMode mode_;
    uint64_t interval_ns_;
    ClockFn now_ns_;
    SleepFn sleep_ns_;
    uint64_t next_deadline_ns_ = 0;
};

// Computes end-to-end latency in microseconds for an open-loop request from
// its scheduled issue timestamp to completion, guarding against clock skew.
inline double openLoopLatencyUs(uint64_t scheduled_ns, uint64_t done_ns,
                                double transfer_us) {
    if (done_ns <= scheduled_ns) {
        return transfer_us;
    }
    const double e2e_us = static_cast<double>(done_ns - scheduled_ns) / 1000.0;
    return std::max(transfer_us, e2e_us);
}

}  // namespace tent
}  // namespace mooncake

#endif  // TEBENCH_PACING_H
