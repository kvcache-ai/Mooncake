#pragma once

#include <chrono>
#include <cstddef>
#include <functional>
#include <memory>

namespace mooncake {

// Asio-backed timer scheduler modeled after Envoy's Event::Dispatcher +
// Event::Timer (`asio::io_context` + `asio::steady_timer`).
//
// Each scheduler owns its own `asio::io_context` and worker thread(s), keeping
// blocking timer callbacks isolated from the global RPC I/O context pool.
// Every Timer runs on its own strand so invocations of the same timer never
// overlap. Timers are one-shot by default: periodic or dynamic-backoff tasks
// simply call `Enable(next_delay)` from within their callback, and on-demand
// workers call `Enable()` from producer threads (concurrent calls coalesce).
class TimerScheduler {
   public:
    using Clock = std::chrono::steady_clock;
    using Duration = std::chrono::milliseconds;

    class Timer {
       public:
        // Permanently closes the timer and waits for any in-flight callback to
        // finish (unless destroyed from inside its own callback).
        ~Timer();

        Timer(const Timer&) = delete;
        Timer& operator=(const Timer&) = delete;

        // Arm (or reschedule) the timer to fire once after `delay`.
        // Thread-safe; calling Enable() again before firing resets the
        // deadline and coalesces concurrent wakes. While the scheduler is not
        // running, records the armed state for the next Start() without firing.
        // No-op after ~Timer() or ~TimerScheduler().
        void Enable(Duration delay = Duration::zero());

        // Arm (or reschedule) the timer to fire once at `deadline` (immediately
        // if `deadline <= Clock::now()`). Thread-safe.
        void EnableAt(Clock::time_point deadline);

        // Cancel any pending trigger without destroying the timer.
        // Non-blocking; the timer may be re-armed later via Enable/EnableAt.
        void Disable();

        // True while the timer is armed and pending.
        bool Enabled() const;

       private:
        friend class TimerScheduler;
        struct State;
        explicit Timer(std::shared_ptr<State> state);

        std::shared_ptr<State> state_;
    };

    using TimerPtr = std::unique_ptr<Timer>;
    using Callback = std::function<void(Timer&)>;

    explicit TimerScheduler(size_t thread_count = 1);
    ~TimerScheduler();

    TimerScheduler(const TimerScheduler&) = delete;
    TimerScheduler& operator=(const TimerScheduler&) = delete;

    // Create a disabled timer owned by the caller.
    TimerPtr CreateTimer(Callback callback);
    TimerPtr CreateTimer(std::function<void()> callback);

    // Clamp an unsigned second count into a safe Duration without overflow.
    static Duration ClampSeconds(uint64_t seconds);

    // Start worker thread(s) and arm any timers already enabled.
    // Idempotent while running; safe to call again after Stop() to resume
    // armed timers, and safe no-op if called from a scheduler worker thread.
    void Start();

    // Non-blocking stop signal: marks the scheduler stopped and cancels
    // pending timers without joining worker threads. In-flight callbacks run
    // to completion and cannot re-arm until a subsequent Stop()/Start() cycle.
    void RequestStop();

    // Cancel pending timers, drain in-flight callbacks, and join worker
    // threads. Existing timers remain reusable across Stop()/Start() and are
    // permanently closed on ~Timer() or ~TimerScheduler(). Idempotent and safe
    // even if Start() was never called.
    // A call from this scheduler's own worker is ignored. Stop from the owner.
    void Stop();

    bool IsRunning() const;

   private:
    struct Impl;
    std::shared_ptr<Impl> impl_;
};

}  // namespace mooncake
