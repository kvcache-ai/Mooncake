#pragma once

#include <algorithm>
#include <chrono>
#include <optional>
#include <thread>
#include <type_traits>
#include <utility>

namespace mooncake {

using CompletionDeadline = std::optional<std::chrono::steady_clock::time_point>;

// Overflow-safe deadline calculation relative to steady_clock::now().
inline std::chrono::steady_clock::time_point ComputeCompletionDeadline(
    std::chrono::nanoseconds timeout) {
    const auto now = std::chrono::steady_clock::now();
    if (timeout <= std::chrono::nanoseconds::zero()) {
        return now;
    }
    const auto max_timeout =
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::time_point::max() - now);
    return timeout >= max_timeout ? std::chrono::steady_clock::time_point::max()
                                  : now + timeout;
}

inline bool HasFiniteDeadline(CompletionDeadline deadline) {
    return deadline.has_value() &&
           *deadline != std::chrono::steady_clock::time_point::max();
}

// Shared backend-neutral completion wait loop for Classic TE and TENT.
//
// Backends supply:
// - `is_done()`: true once the operation has reached a terminal state.
// - `poll()`: advances / inspects batch or per-task completion status.
// - `wait_event(deadline)`: optional event-driven wait (e.g. condition
//   variable). Returning true means the backend blocked on a notification
//   channel (so the polling sleep is skipped); returning false falls back to
//   sleeping up to `poll_interval`.
//
// Returns true if `is_done()` became true before `deadline`, false on timeout.
template <typename IsDoneFn, typename PollFn, typename WaitEventFn>
    requires std::is_invocable_r_v<bool, WaitEventFn&, CompletionDeadline>
bool WaitForCompletion(
    CompletionDeadline deadline, IsDoneFn&& is_done, PollFn&& poll,
    WaitEventFn&& wait_event,
    std::chrono::nanoseconds poll_interval = std::chrono::microseconds(10)) {
    const bool finite_deadline = HasFiniteDeadline(deadline);
    while (!is_done()) {
        if (wait_event(deadline)) {
            poll();
            if (is_done()) return true;
            if (finite_deadline &&
                std::chrono::steady_clock::now() >= *deadline) {
                return false;
            }
            continue;
        }
        poll();
        if (is_done()) return true;
        if (finite_deadline) {
            const auto now = std::chrono::steady_clock::now();
            if (now >= *deadline) return false;
            const auto remaining = *deadline - now;
            std::this_thread::sleep_for(
                std::min<std::chrono::nanoseconds>(poll_interval, remaining));
        } else {
            std::this_thread::sleep_for(poll_interval);
        }
    }
    return true;
}

template <typename IsDoneFn, typename PollFn>
bool WaitForCompletion(
    CompletionDeadline deadline, IsDoneFn&& is_done, PollFn&& poll,
    std::chrono::nanoseconds poll_interval = std::chrono::microseconds(10)) {
    return WaitForCompletion(
        deadline, std::forward<IsDoneFn>(is_done), std::forward<PollFn>(poll),
        [](CompletionDeadline) { return false; }, poll_interval);
}

}  // namespace mooncake
