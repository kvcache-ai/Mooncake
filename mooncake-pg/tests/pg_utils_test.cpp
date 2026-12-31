#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <thread>

#include "pg_utils.h"

namespace mooncake {
namespace {

TEST(PgUtilsTest, SpinDurationReturnsImmediatelyWhenSatisfied) {
    BackoffWaiter waiter(BackoffWaiterConfig{
        .spin_limit = 0,
        .yield_limit = 0,
        .init_sleep = std::chrono::milliseconds(50),
        .max_sleep = std::chrono::milliseconds(50),
        .spin_duration = std::chrono::milliseconds(50),
    });
    int calls = 0;
    const auto start = std::chrono::steady_clock::now();
    const bool ok = waiter.wait_for(std::chrono::milliseconds(50), [&] {
        ++calls;
        return true;
    });
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_TRUE(ok);
    EXPECT_EQ(calls, 1);
    EXPECT_LT(elapsed, std::chrono::milliseconds(25));

    calls = 0;
    waiter.wait([&] {
        ++calls;
        return true;
    });
    EXPECT_EQ(calls, 1);
}

TEST(PgUtilsTest, SpinDurationObservesConcurrentUpdateWithinWindow) {
    BackoffWaiter waiter(BackoffWaiterConfig{
        .spin_limit = 0,
        .yield_limit = 0,
        .init_sleep = std::chrono::milliseconds(50),
        .max_sleep = std::chrono::milliseconds(50),
        .spin_duration = std::chrono::milliseconds(500),
    });
    std::atomic<bool> ready{false};
    std::promise<void> thread_started;
    auto started_future = thread_started.get_future();

    std::thread producer([&] {
        thread_started.set_value();
        ready.store(true, std::memory_order_release);
    });

    started_future.wait();
    const bool ok = waiter.wait_for(std::chrono::milliseconds(500), [&] {
        return ready.load(std::memory_order_acquire);
    });
    producer.join();

    EXPECT_TRUE(ok);
}

TEST(PgUtilsTest, SpinDurationTransitionsToFallbackAfterExpiry) {
    BackoffWaiter waiter(BackoffWaiterConfig{
        .spin_limit = 0,
        .yield_limit = 0,
        .init_sleep = std::chrono::milliseconds(20),
        .max_sleep = std::chrono::milliseconds(20),
        .spin_duration = std::chrono::milliseconds(2),
    });

    // First step starts the spin window and returns without sleeping.
    const auto spin_start = std::chrono::steady_clock::now();
    waiter.step();
    const auto spin_elapsed = std::chrono::steady_clock::now() - spin_start;
    EXPECT_LT(spin_elapsed, std::chrono::milliseconds(15));

    // Wait past the spin window; the next step must enter the sleep fallback.
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    const auto fallback_start = std::chrono::steady_clock::now();
    waiter.step();
    const auto fallback_elapsed =
        std::chrono::steady_clock::now() - fallback_start;
    EXPECT_GE(fallback_elapsed, std::chrono::milliseconds(15));
}

TEST(PgUtilsTest, ResetRestoresFreshSpinWindow) {
    BackoffWaiter waiter(BackoffWaiterConfig{
        .spin_limit = 0,
        .yield_limit = 0,
        .init_sleep = std::chrono::milliseconds(30),
        .max_sleep = std::chrono::milliseconds(30),
        .spin_duration = std::chrono::milliseconds(15),
    });

    // Start and expire the first spin window, confirming fallback sleeps.
    waiter.step();
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    const auto expired_start = std::chrono::steady_clock::now();
    waiter.step();
    const auto expired_elapsed =
        std::chrono::steady_clock::now() - expired_start;
    EXPECT_GE(expired_elapsed, std::chrono::milliseconds(20));

    // After reset(), step() must start a new spin window instead of sleeping.
    waiter.reset();
    const auto reset_start = std::chrono::steady_clock::now();
    waiter.step();
    const auto reset_elapsed = std::chrono::steady_clock::now() - reset_start;
    EXPECT_LT(reset_elapsed, std::chrono::milliseconds(20));
}

}  // namespace
}  // namespace mooncake
