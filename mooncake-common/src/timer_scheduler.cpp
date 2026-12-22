#include "timer_scheduler.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <exception>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/steady_timer.hpp>
#include <asio/strand.hpp>

namespace mooncake {
namespace {

constexpr auto kMaxSafeTimerDelay =
    std::chrono::duration_cast<TimerScheduler::Duration>(
        std::chrono::hours(24 * 365));

thread_local const void* current_timer_state = nullptr;
thread_local const void* current_scheduler_impl = nullptr;

}  // namespace

struct TimerScheduler::Impl {
    explicit Impl(size_t threads)
        : thread_count(std::max<size_t>(1, threads)) {}

    using WorkGuard =
        asio::executor_work_guard<asio::io_context::executor_type>;

    size_t thread_count;
    asio::io_context io_context;
    std::optional<WorkGuard> work_guard;

    std::mutex lifecycle_mutex;
    std::mutex timers_mutex;
    bool destroyed{false};
    std::atomic<bool> running{false};
    std::atomic<bool> io_active{false};
    std::vector<std::weak_ptr<Timer::State>> timers;
    std::vector<std::thread> threads;

    void StopLocked(bool permanent);
};

struct TimerScheduler::Timer::State
    : std::enable_shared_from_this<TimerScheduler::Timer::State> {
    using Strand = asio::strand<asio::io_context::executor_type>;
    using AsioTimer =
        asio::basic_waitable_timer<Clock, asio::wait_traits<Clock>, Strand>;

    State(std::shared_ptr<Impl> sched, Callback cb, bool initial_io_running,
          bool initial_closed)
        : scheduler(std::move(sched)),
          strand(asio::make_strand(scheduler->io_context)),
          timer(strand),
          callback(std::move(cb)),
          closed(initial_closed),
          io_running(initial_io_running) {}

    // Keep the scheduler's io_context alive even if a Timer outlives its
    // TimerScheduler handle.
    std::shared_ptr<Impl> scheduler;
    Strand strand;
    AsioTimer timer;  // Accessed exclusively on `strand`.
    Callback callback;
    Timer* owner{nullptr};

    mutable std::mutex mutex;
    std::condition_variable done_cv;
    bool closed{false};
    bool io_running{false};
    bool enabled{false};
    bool running_callback{false};
    uint64_t generation{0};
    uint64_t synced_generation{0};  // Accessed exclusively on `strand`.
    Clock::time_point desired_deadline{};

    void EnableAt(Clock::time_point deadline) {
        std::lock_guard<std::mutex> lock(mutex);
        if (closed) {
            return;
        }
        enabled = true;
        desired_deadline = deadline;
        const uint64_t gen = ++generation;
        if (io_running) {
            PostSyncLocked(gen);
        }
    }

    void Disable() {
        std::lock_guard<std::mutex> lock(mutex);
        if (closed || !enabled) {
            return;
        }
        enabled = false;
        const uint64_t gen = ++generation;
        if (io_running) {
            PostSyncLocked(gen);
        }
    }

    bool Enabled() const {
        std::lock_guard<std::mutex> lock(mutex);
        return !closed && enabled;
    }

    void OnSchedulerStart() {
        std::lock_guard<std::mutex> lock(mutex);
        if (closed) {
            return;
        }
        io_running = true;
        if (enabled) {
            PostSyncLocked(generation);
        }
    }

    void OnSchedulerStop(bool permanent) {
        std::lock_guard<std::mutex> lock(mutex);
        io_running = false;
        enabled = false;
        if (permanent) {
            closed = true;
        }
        ++generation;
        // Post cancel if the io_context may have a live timer armed; safe even
        // when stopped because io_context is owned by `scheduler`.
        if (scheduler->io_active.load(std::memory_order_acquire)) {
            asio::post(strand,
                       [self = shared_from_this()]() { self->timer.cancel(); });
        }
    }

    void CloseOnly() {
        std::lock_guard<std::mutex> lock(mutex);
        if (closed) {
            return;
        }
        closed = true;
        io_running = false;
        enabled = false;
        ++generation;
        if (scheduler->io_active.load(std::memory_order_acquire)) {
            asio::post(strand,
                       [self = shared_from_this()]() { self->timer.cancel(); });
        }
    }

    void CloseAndWait() {
        CloseOnly();
        if (current_timer_state == this) {
            return;
        }
        std::unique_lock<std::mutex> lock(mutex);
        done_cv.wait(lock, [this]() { return !running_callback; });
    }

   private:
    void PostSyncLocked(uint64_t gen) {
        asio::post(strand, [self = shared_from_this(), gen]() {
            self->SyncOnStrand(gen);
        });
    }

    // Runs exclusively on `strand`.
    void SyncOnStrand(uint64_t gen) {
        if (gen <= synced_generation) {
            return;
        }
        Clock::time_point deadline{};
        bool should_arm = false;
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (gen != generation) {
                return;
            }
            synced_generation = gen;
            should_arm = !closed && enabled;
            deadline = desired_deadline;
        }
        if (!should_arm) {
            timer.cancel();
            return;
        }
        const auto now = Clock::now();
        if (deadline <= now) {
            timer.cancel();
            Execute(gen);
            return;
        }
        const auto max_deadline = now + kMaxSafeTimerDelay;
        const auto clamped = deadline > max_deadline ? max_deadline : deadline;
        timer.expires_at(clamped);
        timer.async_wait(
            [self = shared_from_this(), gen](const asio::error_code& ec) {
                self->OnTimerComplete(gen, ec);
            });
    }

    // Runs exclusively on `strand`.
    void OnTimerComplete(uint64_t gen, const asio::error_code& ec) {
        if (ec == asio::error::operation_aborted) {
            return;
        }
        if (ec) {
            std::fprintf(stderr, "TimerScheduler steady_timer error: %s\n",
                         ec.message().c_str());
            return;
        }
        Execute(gen);
    }

    // Runs exclusively on `strand`.
    void Execute(uint64_t gen) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (closed || !enabled || gen != generation) {
                return;
            }
            enabled = false;
            running_callback = true;
        }

        struct Guard {
            State* state;
            const void* previous;
            explicit Guard(State* s) : state(s), previous(current_timer_state) {
                current_timer_state = s;
            }
            ~Guard() {
                current_timer_state = previous;
                {
                    std::lock_guard<std::mutex> lock(state->mutex);
                    state->running_callback = false;
                }
                state->done_cv.notify_all();
            }
        } guard(this);

        try {
            callback(*owner);
        } catch (const std::exception& e) {
            std::fprintf(stderr,
                         "TimerScheduler callback threw exception: %s\n",
                         e.what());
        } catch (...) {
            std::fprintf(stderr,
                         "TimerScheduler callback threw unknown exception\n");
        }
    }
};

TimerScheduler::Timer::Timer(std::shared_ptr<State> state)
    : state_(std::move(state)) {
    state_->owner = this;
}

TimerScheduler::Timer::~Timer() {
    if (state_) {
        state_->CloseAndWait();
    }
}

void TimerScheduler::Timer::Enable(Duration delay) {
    if (delay <= Duration::zero()) {
        state_->EnableAt(Clock::now());
        return;
    }
    const auto clamped = std::min(delay, kMaxSafeTimerDelay);
    state_->EnableAt(Clock::now() + clamped);
}

void TimerScheduler::Timer::EnableAt(Clock::time_point deadline) {
    state_->EnableAt(deadline);
}

void TimerScheduler::Timer::Disable() { state_->Disable(); }

bool TimerScheduler::Timer::Enabled() const { return state_->Enabled(); }

void TimerScheduler::Impl::StopLocked(bool permanent) {
    std::vector<std::shared_ptr<Timer::State>> live_timers;
    {
        std::lock_guard<std::mutex> lock(timers_mutex);
        if (destroyed) {
            return;
        }
        running.store(false, std::memory_order_release);
        if (permanent) {
            destroyed = true;
        }
        std::vector<std::weak_ptr<Timer::State>> kept;
        if (!permanent) {
            kept.reserve(timers.size());
        }
        live_timers.reserve(timers.size());
        for (const auto& weak : timers) {
            if (auto state = weak.lock()) {
                live_timers.push_back(std::move(state));
                if (!permanent) {
                    kept.push_back(weak);
                }
            }
        }
        timers.swap(kept);
    }

    for (const auto& state : live_timers) {
        state->OnSchedulerStop(permanent);
    }
    work_guard.reset();

    for (auto& thread : threads) {
        if (thread.joinable()) {
            thread.join();
        }
    }
    threads.clear();
    io_active.store(false, std::memory_order_release);
}

TimerScheduler::Duration TimerScheduler::ClampSeconds(uint64_t seconds) {
    constexpr uint64_t kMaxSeconds =
        static_cast<uint64_t>(kMaxSafeTimerDelay.count() / 1000);
    return std::chrono::seconds(std::min(seconds, kMaxSeconds));
}

TimerScheduler::TimerScheduler(size_t thread_count)
    : impl_(std::make_shared<Impl>(thread_count)) {}

TimerScheduler::~TimerScheduler() {
    std::lock_guard<std::mutex> lifecycle_lock(impl_->lifecycle_mutex);
    impl_->StopLocked(/*permanent=*/true);
}

TimerScheduler::TimerPtr TimerScheduler::CreateTimer(Callback callback) {
    std::shared_ptr<Timer::State> state;
    {
        std::lock_guard<std::mutex> lock(impl_->timers_mutex);
        const bool closed = impl_->destroyed;
        const bool io_running =
            !closed && impl_->running.load(std::memory_order_relaxed);
        state = std::make_shared<Timer::State>(impl_, std::move(callback),
                                               io_running, closed);
        if (!closed) {
            std::erase_if(impl_->timers,
                          [](const auto& weak) { return weak.expired(); });
            impl_->timers.push_back(state);
        }
    }
    return TimerPtr(new Timer(std::move(state)));
}

TimerScheduler::TimerPtr TimerScheduler::CreateTimer(
    std::function<void()> callback) {
    return CreateTimer([fn = std::move(callback)](Timer&) mutable { fn(); });
}

void TimerScheduler::Start() {
    // Worker threads already belong to a running scheduler; returning early
    // prevents ABBA deadlock if a callback invokes Start() concurrently with
    // Stop() holding lifecycle_mutex across thread.join().
    if (current_scheduler_impl == impl_.get()) {
        return;
    }
    std::lock_guard<std::mutex> lifecycle_lock(impl_->lifecycle_mutex);
    if (impl_->running.load(std::memory_order_relaxed)) {
        return;
    }

    std::vector<std::shared_ptr<Timer::State>> live_timers;
    {
        std::lock_guard<std::mutex> lock(impl_->timers_mutex);
        if (impl_->destroyed) {
            return;
        }
        impl_->io_context.restart();
        impl_->work_guard.emplace(asio::make_work_guard(impl_->io_context));
        impl_->io_active.store(true, std::memory_order_release);
        impl_->running.store(true, std::memory_order_release);
        std::vector<std::weak_ptr<Timer::State>> kept;
        kept.reserve(impl_->timers.size());
        live_timers.reserve(impl_->timers.size());
        for (const auto& weak : impl_->timers) {
            if (auto state = weak.lock()) {
                live_timers.push_back(std::move(state));
                kept.push_back(weak);
            }
        }
        impl_->timers.swap(kept);
    }

    for (const auto& state : live_timers) {
        state->OnSchedulerStart();
    }

    impl_->threads.reserve(impl_->thread_count);
    for (size_t i = 0; i < impl_->thread_count; ++i) {
        impl_->threads.emplace_back([impl = impl_]() {
            struct ThreadGuard {
                const void* previous;
                explicit ThreadGuard(const void* cur)
                    : previous(current_scheduler_impl) {
                    current_scheduler_impl = cur;
                }
                ~ThreadGuard() { current_scheduler_impl = previous; }
            } guard(impl.get());
            impl->io_context.run();
        });
    }
}

void TimerScheduler::Stop() {
    // A worker cannot join itself or wait for an owner already joining it.
    // Reject before taking lifecycle_mutex or changing any timer state.
    if (current_scheduler_impl == impl_.get()) {
        std::fprintf(stderr,
                     "TimerScheduler::Stop ignored on its own worker\n");
        return;
    }
    std::lock_guard<std::mutex> lifecycle_lock(impl_->lifecycle_mutex);
    impl_->StopLocked(/*permanent=*/false);
}

bool TimerScheduler::IsRunning() const {
    return impl_->running.load(std::memory_order_acquire);
}

}  // namespace mooncake
