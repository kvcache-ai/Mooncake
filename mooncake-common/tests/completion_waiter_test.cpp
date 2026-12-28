#include "completion_waiter.h"

#include <gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

namespace mooncake {
namespace {

TEST(CompletionWaiterTest, ComputeDeadlineHandlesBoundsAndOverflow) {
    const auto before = std::chrono::steady_clock::now();
    const auto zero_deadline =
        ComputeCompletionDeadline(std::chrono::nanoseconds::zero());
    const auto neg_deadline =
        ComputeCompletionDeadline(std::chrono::milliseconds(-5));
    const auto after = std::chrono::steady_clock::now();

    ASSERT_TRUE(zero_deadline.has_value());
    ASSERT_TRUE(neg_deadline.has_value());
    EXPECT_GE(*zero_deadline, before);
    EXPECT_LE(*zero_deadline, after);
    EXPECT_GE(*neg_deadline, before);
    EXPECT_LE(*neg_deadline, after);

    const auto max_deadline =
        ComputeCompletionDeadline(std::chrono::nanoseconds::max());
    EXPECT_FALSE(max_deadline.has_value());
}

TEST(CompletionWaiterTest, PollingCompletesAndRespectsTimeout) {
    int polls = 0;
    bool done = false;
    EXPECT_TRUE(WaitForCompletion(
        ComputeCompletionDeadline(std::chrono::seconds(1)),
        [&] { return done; },
        [&] {
            if (++polls >= 3) done = true;
        },
        std::chrono::microseconds(1)));
    EXPECT_EQ(polls, 3);

    int timeout_polls = 0;
    EXPECT_FALSE(WaitForCompletion(
        ComputeCompletionDeadline(std::chrono::milliseconds(2)),
        [] { return false; }, [&] { ++timeout_polls; },
        std::chrono::microseconds(100)));
    EXPECT_GE(timeout_polls, 1);

    // Zero timeout still polls once before reporting timeout.
    int zero_polls = 0;
    EXPECT_FALSE(WaitForCompletion(
        ComputeCompletionDeadline(std::chrono::nanoseconds::zero()),
        [] { return false; }, [&] { ++zero_polls; }));
    EXPECT_EQ(zero_polls, 1);
}

TEST(CompletionWaiterTest, EventDrivenCompletionAndTimeout) {
    std::mutex mu;
    std::condition_variable cv;
    bool ready = false;
    bool done = false;
    int polls = 0;

    std::thread notifier([&] {
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
        {
            std::lock_guard<std::mutex> lock(mu);
            ready = true;
        }
        cv.notify_one();
    });

    EXPECT_TRUE(WaitForCompletion(
        ComputeCompletionDeadline(std::chrono::seconds(1)),
        [&] { return done; },
        [&] {
            ++polls;
            if (ready) done = true;
        },
        [&](CompletionDeadline deadline) {
            std::unique_lock<std::mutex> lock(mu);
            if (deadline) {
                cv.wait_until(lock, *deadline, [&] { return ready; });
            } else {
                cv.wait(lock, [&] { return ready; });
            }
            return true;
        }));
    notifier.join();
    EXPECT_TRUE(done);
    EXPECT_EQ(polls, 1);

    // time_point::max() is normalized to std::nullopt before reaching
    // wait_event.
    bool saw_unbounded = false;
    bool normalized_done = false;
    EXPECT_TRUE(WaitForCompletion(
        std::chrono::steady_clock::time_point::max(),
        [&] { return normalized_done; }, [&] { normalized_done = true; },
        [&](CompletionDeadline deadline) {
            saw_unbounded = !deadline.has_value();
            return true;
        }));
    EXPECT_TRUE(saw_unbounded);

    // Event-driven timeout returns false without spinning.
    int timeout_polls = 0;
    EXPECT_FALSE(WaitForCompletion(
        ComputeCompletionDeadline(std::chrono::milliseconds(2)),
        [] { return false; }, [&] { ++timeout_polls; },
        [&](CompletionDeadline deadline) {
            std::unique_lock<std::mutex> lock(mu);
            cv.wait_until(lock, *deadline, [] { return false; });
            return true;
        }));
    EXPECT_EQ(timeout_polls, 1);
}

}  // namespace
}  // namespace mooncake
