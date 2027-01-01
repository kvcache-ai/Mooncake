#include "timer_scheduler.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <vector>

namespace mooncake {
namespace {

using namespace std::chrono_literals;

TEST(TimerSchedulerTest, StopInterruptsLongSleepImmediately) {
    TimerScheduler scheduler;
    std::atomic<int> runs{0};
    auto timer = scheduler.CreateTimer([&] { runs.fetch_add(1); });
    timer->Enable(60s);
    EXPECT_TRUE(timer->Enabled());
    scheduler.Start();
    EXPECT_TRUE(scheduler.IsRunning());

    const auto start = std::chrono::steady_clock::now();
    scheduler.Stop();
    const auto elapsed = std::chrono::steady_clock::now() - start;

    EXPECT_FALSE(scheduler.IsRunning());
    EXPECT_FALSE(timer->Enabled());
    EXPECT_EQ(runs.load(), 0);
    EXPECT_LT(elapsed, 500ms);
    // Repeated Stop() is idempotent, and Enable() while stopped does not fire.
    timer->Enable(0ms);
    EXPECT_TRUE(timer->Enabled());
    EXPECT_EQ(runs.load(), 0);
    scheduler.Stop();
    EXPECT_FALSE(timer->Enabled());
}

TEST(TimerSchedulerTest, EnableCoalescesWhileRunningAndWakesEarly) {
    TimerScheduler scheduler;
    std::mutex mutex;
    std::condition_variable cv;
    int runs = 0;
    bool block_first = true;
    bool in_first = false;

    auto timer = scheduler.CreateTimer([&] {
        std::unique_lock<std::mutex> lock(mutex);
        ++runs;
        if (runs == 1) {
            in_first = true;
            cv.notify_all();
            cv.wait(lock, [&] { return !block_first; });
        } else {
            cv.notify_all();
        }
    });
    timer->Enable(60s);
    scheduler.Start();

    // Reschedule to 0ms to wake out of the 60s wait immediately.
    timer->Enable();
    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, 5s, [&] { return in_first; }));
    }

    // Multiple Enable() calls while executing coalesce into one follow-up run.
    timer->Enable();
    timer->Enable();
    timer->Enable();
    {
        std::lock_guard<std::mutex> lock(mutex);
        block_first = false;
    }
    cv.notify_all();

    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, 5s, [&] { return runs == 2; }));
    }
    scheduler.Stop();
    EXPECT_EQ(runs, 2);
}

TEST(TimerSchedulerTest,
     DestroyingTimerDrainsInFlightCallbackAndAllowsSelfReset) {
    TimerScheduler scheduler;
    std::promise<void> entered;
    std::promise<void> release;
    std::atomic<bool> finished{false};

    auto blocked = scheduler.CreateTimer([&](TimerScheduler::Timer& self) {
        entered.set_value();
        release.get_future().wait();
        finished.store(true);
        // Must not re-arm once closing.
        self.Enable(0ms);
    });
    blocked->Enable();
    scheduler.Start();

    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);
    auto close_future =
        std::async(std::launch::async, [&] { blocked.reset(); });
    EXPECT_EQ(close_future.wait_for(20ms), std::future_status::timeout);
    EXPECT_FALSE(finished.load());

    release.set_value();
    ASSERT_EQ(close_future.wait_for(5s), std::future_status::ready);
    EXPECT_TRUE(finished.load());

    // Self-reset from inside a callback must not deadlock.
    std::promise<void> self_destroyed;
    TimerScheduler::TimerPtr self_timer;
    self_timer = scheduler.CreateTimer([&] {
        self_timer.reset();
        self_destroyed.set_value();
    });
    self_timer->Enable();
    ASSERT_EQ(self_destroyed.get_future().wait_for(5s),
              std::future_status::ready);
}

TEST(TimerSchedulerTest, EnableAtRunsInOrderReschedulesAndDisables) {
    TimerScheduler scheduler;
    scheduler.Start();

    std::mutex mutex;
    std::condition_variable cv;
    std::vector<int> fired;
    auto record = [&](int id) {
        std::lock_guard<std::mutex> lock(mutex);
        fired.push_back(id);
        cv.notify_all();
    };

    const auto now = TimerScheduler::Clock::now();
    auto late = scheduler.CreateTimer([&] { record(3); });
    auto disabled = scheduler.CreateTimer([&] { record(99); });
    auto rescheduled = scheduler.CreateTimer([&] { record(2); });
    auto past = scheduler.CreateTimer([&] { record(1); });

    late->EnableAt(now + 80ms);
    disabled->EnableAt(now + 20ms);
    rescheduled->EnableAt(now + 60s);
    past->EnableAt(now - 5ms);

    // Disable cancels pending; EnableAt atomically reschedules earlier.
    disabled->Disable();
    EXPECT_FALSE(disabled->Enabled());
    rescheduled->EnableAt(now + 30ms);

    {
        std::unique_lock<std::mutex> lock(mutex);
        ASSERT_TRUE(cv.wait_for(lock, 5s, [&] { return fired.size() == 3; }));
    }
    EXPECT_EQ(fired, (std::vector<int>{1, 2, 3}));
    EXPECT_FALSE(past->Enabled());
    EXPECT_FALSE(rescheduled->Enabled());
    EXPECT_FALSE(late->Enabled());
    scheduler.Stop();
}

TEST(TimerSchedulerTest, TimerOutlivingSchedulerAndRestartAreSafe) {
    TimerScheduler::TimerPtr survivor;
    {
        TimerScheduler scheduler;
        survivor = scheduler.CreateTimer([] {});
        survivor->Enable(60s);
        scheduler.Start();
    }
    // Scheduler is destroyed; survivor is inert and safe to touch/destroy.
    EXPECT_FALSE(survivor->Enabled());
    survivor->Enable(0ms);
    survivor->Disable();
    survivor.reset();

    // Defensive Stop() before initial Start() followed by
    // CreateTimer() -> Enable() -> Start() must arm and fire (used by
    // DummyClient, RealClient, TransferEngineImpl, TransferMetadata, etc.).
    {
        TimerScheduler defensive;
        defensive.Stop();
        std::promise<void> fired;
        auto t = defensive.CreateTimer([&] { fired.set_value(); });
        t->Enable();
        defensive.Start();
        ASSERT_EQ(fired.get_future().wait_for(5s), std::future_status::ready);
        defensive.Stop();
    }

    // Scheduler can be stopped and restarted cleanly while reusing an existing
    // timer, both when armed before Start() and when armed after Start().
    TimerScheduler reusable;
    int reusable_runs = 0;
    std::mutex mu;
    std::condition_variable cv;
    auto timer = reusable.CreateTimer([&] {
        {
            std::lock_guard<std::mutex> lock(mu);
            ++reusable_runs;
        }
        cv.notify_all();
    });
    reusable.Start();
    reusable.Stop();
    EXPECT_FALSE(reusable.IsRunning());

    // Pre-arming while stopped does not execute until Start().
    timer->Enable();
    EXPECT_TRUE(timer->Enabled());
    {
        std::lock_guard<std::mutex> lock(mu);
        EXPECT_EQ(reusable_runs, 0);
    }

    reusable.Start();
    EXPECT_TRUE(reusable.IsRunning());
    {
        std::unique_lock<std::mutex> lock(mu);
        ASSERT_TRUE(cv.wait_for(lock, 5s, [&] { return reusable_runs == 1; }));
    }

    // Re-arming while running after restart also fires.
    timer->Enable();
    {
        std::unique_lock<std::mutex> lock(mu);
        ASSERT_TRUE(cv.wait_for(lock, 5s, [&] { return reusable_runs == 2; }));
    }
    reusable.Stop();
}

TEST(TimerSchedulerTest, ClampSecondsHandlesLargeValues) {
    EXPECT_EQ(TimerScheduler::ClampSeconds(0), 0ms);
    EXPECT_EQ(TimerScheduler::ClampSeconds(30), 30s);
    const auto max_clamped =
        TimerScheduler::ClampSeconds(std::numeric_limits<uint64_t>::max());
    EXPECT_GT(max_clamped, 0ms);
    EXPECT_EQ(max_clamped, std::chrono::hours(24 * 365));
}

TEST(TimerSchedulerTest, StopFromCallbackLeavesOwnerInControl) {
    TimerScheduler scheduler;
    std::promise<void> returned;
    auto timer = scheduler.CreateTimer([&] {
        scheduler.Stop();
        returned.set_value();
    });
    timer->Enable();
    scheduler.Start();

    EXPECT_EQ(returned.get_future().wait_for(5s), std::future_status::ready);
    EXPECT_TRUE(scheduler.IsRunning());
    scheduler.Stop();
    EXPECT_FALSE(scheduler.IsRunning());
}

TEST(TimerSchedulerTest, StartFromCallbackDuringStopDoesNotDeadlock) {
    TimerScheduler scheduler;
    std::promise<void> entered;
    std::promise<void> release;

    auto timer = scheduler.CreateTimer([&] {
        entered.set_value();
        release.get_future().wait();
        // Calling Start() from a worker thread while Stop() holds
        // lifecycle_mutex across thread.join() must not deadlock.
        scheduler.Start();
    });
    timer->Enable();
    scheduler.Start();

    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);
    auto stop_future =
        std::async(std::launch::async, [&] { scheduler.Stop(); });
    // Let Stop() acquire lifecycle_mutex and block on thread.join().
    EXPECT_EQ(stop_future.wait_for(20ms), std::future_status::timeout);
    release.set_value();
    ASSERT_EQ(stop_future.wait_for(5s), std::future_status::ready);
    EXPECT_FALSE(scheduler.IsRunning());
}

TEST(TimerSchedulerTest, MultiThreadRunsDistinctTimersConcurrently) {
    TimerScheduler scheduler(2);
    std::promise<void> a_entered;
    std::promise<void> b_entered;
    std::promise<void> release;
    auto release_future = release.get_future().share();

    auto timer_a = scheduler.CreateTimer([&] {
        a_entered.set_value();
        release_future.wait();
    });
    auto timer_b = scheduler.CreateTimer([&] {
        b_entered.set_value();
        release_future.wait();
    });
    timer_a->Enable();
    timer_b->Enable();
    scheduler.Start();

    ASSERT_EQ(a_entered.get_future().wait_for(5s), std::future_status::ready);
    ASSERT_EQ(b_entered.get_future().wait_for(5s), std::future_status::ready);

    release.set_value();
    scheduler.Stop();
}

TEST(TimerSchedulerTest, RequestStopDuringJoinReleasesCallbackCaptures) {
    // Thread-local destruction runs after io_context::run() returns but
    // before Stop() can finish joining the last worker.
    struct ExitGate {
        std::promise<void>& exiting;
        std::shared_future<void> resume;
        ~ExitGate() {
            exiting.set_value();
            resume.wait();
        }
    };
    std::promise<void> entered, exiting, resume;
    auto release = resume.get_future().share();
    std::weak_ptr<int> captured;
    {
        TimerScheduler scheduler;
        auto token = std::make_shared<int>(0);
        captured = token;
        auto timer = scheduler.CreateTimer([&, token = std::move(token)] {
            thread_local ExitGate gate{exiting, release};
            entered.set_value();
        });
        timer->Enable();
        scheduler.Start();
        EXPECT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);
        auto stop = std::async(std::launch::async, [&] { scheduler.Stop(); });
        EXPECT_EQ(exiting.get_future().wait_for(5s), std::future_status::ready);
        auto signal =
            std::async(std::launch::async, [&] { scheduler.RequestStop(); });
        EXPECT_EQ(signal.wait_for(5s), std::future_status::ready);
        resume.set_value();
        signal.get();
        stop.get();
    }
    EXPECT_TRUE(captured.expired());
}

TEST(TimerSchedulerTest, RequestStopIsNonBlockingAndPreventsRearming) {
    TimerScheduler scheduler(2);
    std::promise<void> entered;
    std::promise<void> release;
    std::atomic<int> runs{0};
    std::atomic<int> pending_runs{0};

    auto active = scheduler.CreateTimer([&](TimerScheduler::Timer& self) {
        if (runs.fetch_add(1) == 0) {
            entered.set_value();
            release.get_future().wait();
        }
        // Re-arming after RequestStop() must not fire until a future Start().
        self.Enable(0ms);
    });
    auto pending = scheduler.CreateTimer([&] { pending_runs.fetch_add(1); });
    active->Enable();
    pending->Enable(60s);
    scheduler.Start();

    ASSERT_EQ(entered.get_future().wait_for(5s), std::future_status::ready);
    const auto before = std::chrono::steady_clock::now();
    scheduler.RequestStop();
    EXPECT_LT(std::chrono::steady_clock::now() - before, 500ms);
    EXPECT_FALSE(scheduler.IsRunning());
    EXPECT_FALSE(pending->Enabled());

    release.set_value();
    scheduler.Stop();
    EXPECT_EQ(runs.load(), 1);
    EXPECT_EQ(pending_runs.load(), 0);
}

}  // namespace
}  // namespace mooncake
