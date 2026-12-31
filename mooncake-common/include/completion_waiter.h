#pragma once

#include <algorithm>
#include <chrono>
#include <optional>
#include <thread>
#include <type_traits>
#include <utility>

namespace mooncake {

using CompletionDeadline = std::optional<std::chrono::steady_clock::time_point>;

// Overflow-safe deadline calculation relative to `base`.
// Returns `std::nullopt` (unbounded) when `base + timeout` would overflow.
inline CompletionDeadline ComputeCompletionDeadlineFrom(
    std::chrono::steady_clock::time_point base,
    std::chrono::nanoseconds timeout) {
    if (timeout <= std::chrono::nanoseconds::zero()) {
        return base;
    }
    const auto max_timeout =
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::time_point::max() - base);
    if (timeout >= max_timeout) {
        return std::nullopt;
    }
    return base + timeout;
}

// Overflow-safe deadline calculation relative to steady_clock::now().
inline CompletionDeadline ComputeCompletionDeadline(
    std::chrono::nanoseconds timeout) {
    return ComputeCompletionDeadlineFrom(std::chrono::steady_clock::now(),
                                         timeout);
}

// Shared backend-neutral completion wait loop for Classic TE and TENT.
//
// Backends supply:
// - `is_done()`: true once the operation has reached a terminal state.
// - `poll()`: advances / inspects batch or per-task completion status.
// - `wait_event(deadline)`: optional event-driven wait (e.g. condition
//   variable). `deadline` is normalized so `std::nullopt` is the single
//   unbounded sentinel (`time_point::max()` is converted to `std::nullopt`).
//   Returning true means the backend blocked on a notification channel (so the
//   polling sleep is skipped); returning false falls back to sleeping up to
//   `poll_interval`.
//
// Returns true if `is_done()` became true before `deadline`, false on timeout.
template <typename IsDoneFn, typename PollFn, typename WaitEventFn>
    requires std::is_invocable_r_v<bool, WaitEventFn&, CompletionDeadline>
bool WaitForCompletion(
    CompletionDeadline deadline, IsDoneFn&& is_done, PollFn&& poll,
    WaitEventFn&& wait_event,
    std::chrono::nanoseconds poll_interval = std::chrono::microseconds(10)) {
    if (deadline && *deadline == std::chrono::steady_clock::time_point::max()) {
        deadline.reset();
    }
    while (!is_done()) {
        const bool waited_on_event = wait_event(deadline);
        poll();
        if (is_done()) return true;
        if (deadline) {
            const auto now = std::chrono::steady_clock::now();
            if (now >= *deadline) return false;
            if (!waited_on_event) {
                const auto remaining = *deadline - now;
                std::this_thread::sleep_for(std::min<std::chrono::nanoseconds>(
                    poll_interval, remaining));
            }
        } else if (!waited_on_event) {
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
