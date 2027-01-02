// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include "owner_push_budget.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <future>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace mooncake::store {
namespace {

constexpr uint64_t kMiB = 1ULL << 20;
constexpr uint64_t kWindow = 8 * kMiB;

OwnerPushBudgetConfig Config(uint64_t max_bytes, uint32_t max_owners = 0,
                             int64_t wait_ms = 0, bool observe = false,
                             uint32_t max_inflight_ops = 0,
                             uint32_t max_inflight_per_owner = 0) {
    OwnerPushBudgetConfig config;
    config.max_bytes = max_bytes;
    config.max_active_owners = max_owners;
    config.wait_timeout = std::chrono::milliseconds(wait_ms);
    config.observe_only = observe;
    config.max_inflight_ops = max_inflight_ops;
    config.max_inflight_per_owner = max_inflight_per_owner;
    return config;
}

bool WaitUntil(const std::function<bool()>& predicate,
               std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!predicate() && std::chrono::steady_clock::now() < deadline)
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    return predicate();
}

class JoinOnExit {
   public:
    explicit JoinOnExit(std::thread& thread) : thread_(thread) {}
    ~JoinOnExit() {
        if (thread_.joinable()) thread_.join();
    }

   private:
    std::thread& thread_;
};

class ScopedEnvironmentVariable {
   public:
    ScopedEnvironmentVariable(const char* name, const char* value)
        : name_(name) {
        const char* previous = std::getenv(name);
        if (previous) previous_ = std::string(previous);
        if (value)
            setenv(name, value, 1);
        else
            unsetenv(name);
    }
    ~ScopedEnvironmentVariable() {
        if (previous_)
            setenv(name_.c_str(), previous_->c_str(), 1);
        else
            unsetenv(name_.c_str());
    }

   private:
    std::string name_;
    std::optional<std::string> previous_;
};

TEST(OwnerPushBudgetTest, EnvironmentDefaultsDisableBudget) {
    ScopedEnvironmentVariable bytes("MC_STORE_OWNER_PUSH_READER_BUDGET_BYTES",
                                    nullptr);
    ScopedEnvironmentVariable owners("MC_STORE_OWNER_PUSH_READER_MAX_OWNERS",
                                     nullptr);
    ScopedEnvironmentVariable inflight(
        "MC_STORE_OWNER_PUSH_READER_MAX_INFLIGHT_OPS", nullptr);
    ScopedEnvironmentVariable per_owner(
        "MC_STORE_OWNER_PUSH_READER_MAX_INFLIGHT_PER_OWNER", nullptr);
    ScopedEnvironmentVariable wait("MC_STORE_OWNER_PUSH_BUDGET_WAIT_MS",
                                   nullptr);
    ScopedEnvironmentVariable observe("MC_STORE_OWNER_PUSH_BUDGET_OBSERVE",
                                      nullptr);
    const auto config = OwnerPushBudgetConfig::FromEnvironment();
    EXPECT_FALSE(config.enabled());
    EXPECT_EQ(config.max_bytes, 0);
    EXPECT_EQ(config.max_active_owners, 0);
    EXPECT_EQ(config.max_inflight_ops, 0);
    EXPECT_EQ(config.max_inflight_per_owner, 0);
    EXPECT_EQ(config.wait_timeout.count(), 5000);
    EXPECT_FALSE(config.observe_only);
    EXPECT_EQ(OwnerPushBudget::FromEnvironment(), nullptr);
}

TEST(OwnerPushBudgetTest, EnvironmentOverridesAndClamps) {
    ScopedEnvironmentVariable bytes("MC_STORE_OWNER_PUSH_READER_BUDGET_BYTES",
                                    "16777216");
    ScopedEnvironmentVariable owners("MC_STORE_OWNER_PUSH_READER_MAX_OWNERS",
                                     "100000");
    ScopedEnvironmentVariable inflight(
        "MC_STORE_OWNER_PUSH_READER_MAX_INFLIGHT_OPS", "100000");
    ScopedEnvironmentVariable per_owner(
        "MC_STORE_OWNER_PUSH_READER_MAX_INFLIGHT_PER_OWNER", "100000");
    ScopedEnvironmentVariable wait("MC_STORE_OWNER_PUSH_BUDGET_WAIT_MS", "-10");
    ScopedEnvironmentVariable observe("MC_STORE_OWNER_PUSH_BUDGET_OBSERVE",
                                      "1");
    auto config = OwnerPushBudgetConfig::FromEnvironment();
    EXPECT_TRUE(config.enabled());
    EXPECT_EQ(config.max_bytes, 16 * kMiB);
    EXPECT_EQ(config.max_active_owners, 4096u);
    EXPECT_EQ(config.max_inflight_ops, 4096u);
    EXPECT_EQ(config.max_inflight_per_owner, 4096u);
    EXPECT_EQ(config.wait_timeout.count(), 0);
    EXPECT_TRUE(config.observe_only);

    ScopedEnvironmentVariable huge_wait("MC_STORE_OWNER_PUSH_BUDGET_WAIT_MS",
                                        "999999999");
    config = OwnerPushBudgetConfig::FromEnvironment();
    EXPECT_EQ(config.wait_timeout.count(), 60 * 60 * 1000);
    EXPECT_NE(OwnerPushBudget::FromEnvironment(), nullptr);
}

TEST(OwnerPushBudgetTest, RejectsInvalidInputs) {
    auto budget = OwnerPushBudget(Config(16 * kMiB));
    EXPECT_EQ(budget.Acquire("", kWindow, kMiB), nullptr);
    EXPECT_EQ(budget.Acquire("owner", 0, kMiB), nullptr);
    EXPECT_EQ(budget.Acquire("owner", kWindow, 0), nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 0u);
    EXPECT_EQ(budget.GetSnapshot().active_owners, 0u);
}

TEST(OwnerPushBudgetTest, AllowsBudgetSmallerThanOwnerWindow) {
    auto budget = OwnerPushBudget(Config(kMiB / 2));
    auto first = budget.Acquire("owner-a", kWindow, kMiB / 2);
    ASSERT_NE(first, nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, kMiB / 2);
    EXPECT_EQ(budget.GetSnapshot().inflight_ops, 1u);

    EXPECT_EQ(budget.Acquire("owner-b", kWindow, kMiB / 2), nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, kMiB / 2);
    first->Release();
    auto second = budget.Acquire("owner-b", kWindow, kMiB / 2);
    ASSERT_NE(second, nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, kMiB / 2);
    second->Release();
}

TEST(OwnerPushBudgetTest, RejectsRequestWhoseReservationExceedsBudget) {
    auto budget = OwnerPushBudget(Config(4 * kMiB, 0, 5000));
    const auto start = std::chrono::steady_clock::now();
    EXPECT_EQ(budget.Acquire("owner", kWindow, 8 * kMiB), nullptr);
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::milliseconds(500));
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 0u);
    EXPECT_EQ(budget.GetSnapshot().wait_timeouts, 0u);
}

TEST(OwnerPushBudgetTest, ObserveModeAdmitsOverBudgetRequest) {
    auto budget = OwnerPushBudget(Config(kMiB / 2, 0, 0, /*observe=*/true));
    auto lease = budget.Acquire("owner", 8 * kMiB, kMiB);
    ASSERT_NE(lease, nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, kMiB);
    EXPECT_EQ(budget.GetSnapshot().observe_over_budget, 1u);
    lease->Release();
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 0u);
}

TEST(OwnerPushBudgetTest, SharesOneAccountPerOwnerUpToWindow) {
    auto budget = OwnerPushBudget(Config(32 * kMiB));
    auto first = budget.Acquire("owner-a", kWindow, 4 * kMiB);
    ASSERT_NE(first, nullptr);
    EXPECT_EQ(first->reserved_bytes(), 4 * kMiB);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 4 * kMiB);

    // The same owner shares one account; a second request only charges the
    // increment up to the owner's window.
    auto second = budget.Acquire("owner-a", kWindow, 4 * kMiB);
    ASSERT_NE(second, nullptr);
    EXPECT_EQ(second->reserved_bytes(), kWindow);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, kWindow);
    EXPECT_EQ(budget.GetSnapshot().active_owners, 1u);

    // Further requests stay free once the owner is charged its full window.
    auto third = budget.Acquire("owner-a", kWindow, 4 * kMiB);
    ASSERT_NE(third, nullptr);
    EXPECT_EQ(third->reserved_bytes(), kWindow);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, kWindow);

    second->Release();
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, kWindow);
    first->Release();
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 4 * kMiB);
    third->Release();
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 0u);
    EXPECT_EQ(budget.GetSnapshot().active_owners, 0u);
}

TEST(OwnerPushBudgetTest, EnforcesMaxBytesAndRecoversOnRelease) {
    auto budget = OwnerPushBudget(Config(8 * kMiB));
    auto first = budget.Acquire("owner-a", kWindow, 4 * kMiB);
    ASSERT_NE(first, nullptr);
    auto second = budget.Acquire("owner-a", kWindow, 4 * kMiB);
    ASSERT_NE(second, nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, kWindow);

    EXPECT_EQ(budget.Acquire("owner-b", kWindow, kMiB), nullptr);
    EXPECT_EQ(budget.GetSnapshot().wait_timeouts, 1u);
    EXPECT_EQ(budget.GetSnapshot().active_owners, 1u);

    first->Release();
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 4 * kMiB);
    auto other = budget.Acquire("owner-b", kWindow, 4 * kMiB);
    ASSERT_NE(other, nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, kWindow);
    EXPECT_EQ(budget.GetSnapshot().active_owners, 2u);
}

TEST(OwnerPushBudgetTest, SmallRequestChargesOnlyIncrement) {
    auto budget = OwnerPushBudget(Config(2 * kMiB));
    auto large = budget.Acquire("owner-a", kMiB, kMiB);
    ASSERT_NE(large, nullptr);
    // owner-a is at its window; a tiny request adds nothing to the total.
    auto tiny = budget.Acquire("owner-a", kMiB, 4096);
    ASSERT_NE(tiny, nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, kMiB);

    auto other = budget.Acquire("owner-b", kMiB, kMiB);
    ASSERT_NE(other, nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 2 * kMiB);
    // owner-b grows toward its window by the increment only.
    auto grow = budget.Acquire("owner-b", kMiB, kMiB / 2);
    ASSERT_NE(grow, nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 2 * kMiB);
}

TEST(OwnerPushBudgetTest, EnforcesMaxActiveOwners) {
    auto budget = OwnerPushBudget(Config(0, 1));
    auto first = budget.Acquire("owner-a", kWindow, kMiB);
    ASSERT_NE(first, nullptr);
    EXPECT_EQ(budget.Acquire("owner-b", kWindow, kMiB), nullptr);
    EXPECT_EQ(budget.GetSnapshot().limit_active_owners, 1u);
    EXPECT_EQ(budget.GetSnapshot().active_owners, 1u);

    // Existing owners keep working while the owner slots are full.
    auto same = budget.Acquire("owner-a", kWindow, kMiB);
    ASSERT_NE(same, nullptr);

    first->Release();
    same->Release();
    EXPECT_EQ(budget.GetSnapshot().active_owners, 0u);
    auto second = budget.Acquire("owner-b", kWindow, kMiB);
    ASSERT_NE(second, nullptr);
}

TEST(OwnerPushBudgetTest, EnforcesMaxInflightOps) {
    auto budget =
        OwnerPushBudget(Config(0, 0, 0, false, /*max_inflight_ops=*/2));
    auto first = budget.Acquire("owner-a", kWindow, kMiB);
    auto second = budget.Acquire("owner-a", kWindow, kMiB);
    ASSERT_NE(first, nullptr);
    ASSERT_NE(second, nullptr);
    EXPECT_EQ(budget.GetSnapshot().inflight_ops, 2u);
    EXPECT_EQ(budget.Acquire("owner-b", kWindow, kMiB), nullptr);
    EXPECT_EQ(budget.GetSnapshot().wait_timeouts, 1u);

    first->Release();
    auto third = budget.Acquire("owner-b", kWindow, kMiB);
    ASSERT_NE(third, nullptr);
    EXPECT_EQ(budget.GetSnapshot().inflight_ops, 2u);
    second->Release();
    third->Release();
    EXPECT_EQ(budget.GetSnapshot().inflight_ops, 0u);
}

TEST(OwnerPushBudgetTest, EnforcesMaxInflightPerOwner) {
    auto budget = OwnerPushBudget(Config(0, 0, 0, false, /*max_inflight_ops=*/0,
                                         /*max_inflight_per_owner=*/1));
    auto first = budget.Acquire("owner-a", kWindow, kMiB);
    ASSERT_NE(first, nullptr);
    EXPECT_EQ(budget.Acquire("owner-a", kWindow, kMiB), nullptr);
    auto other = budget.Acquire("owner-b", kWindow, kMiB);
    ASSERT_NE(other, nullptr);
    EXPECT_EQ(budget.GetSnapshot().inflight_ops, 2u);

    first->Release();
    auto second = budget.Acquire("owner-a", kWindow, kMiB);
    ASSERT_NE(second, nullptr);
    EXPECT_EQ(budget.GetSnapshot().inflight_ops, 2u);
    other->Release();
    second->Release();
}

TEST(OwnerPushBudgetTest, FairFifoWaiterOrdering) {
    auto budget =
        OwnerPushBudget(Config(0, 0, 5000, false, /*max_inflight_ops=*/1));
    auto held = budget.Acquire("owner-a", kWindow, kMiB);
    ASSERT_NE(held, nullptr);

    std::atomic<int> sequence{0};
    std::atomic<int> first_order{0};
    std::atomic<int> second_order{0};
    std::atomic<bool> first_done{false};
    std::atomic<bool> second_done{false};
    std::thread first([&] {
        auto lease = budget.Acquire("owner-b", kWindow, kMiB);
        if (lease) first_order.store(sequence.fetch_add(1) + 1);
        first_done.store(true);
        if (lease) lease->Release();
    });
    JoinOnExit first_join(first);
    ASSERT_TRUE(
        WaitUntil([&] { return budget.GetSnapshot().wait_calls == 1u; }));
    std::thread second([&] {
        auto lease = budget.Acquire("owner-c", kWindow, kMiB);
        if (lease) second_order.store(sequence.fetch_add(1) + 1);
        second_done.store(true);
        if (lease) lease->Release();
    });
    JoinOnExit second_join(second);
    ASSERT_TRUE(
        WaitUntil([&] { return budget.GetSnapshot().wait_calls == 2u; }));
    held->Release();
    first.join();
    second.join();
    EXPECT_TRUE(first_done.load());
    EXPECT_TRUE(second_done.load());
    EXPECT_EQ(first_order.load(), 1);
    EXPECT_EQ(second_order.load(), 2);
    EXPECT_EQ(budget.GetSnapshot().wait_timeouts, 0u);
    EXPECT_EQ(budget.GetSnapshot().inflight_ops, 0u);
}

TEST(OwnerPushBudgetTest, GlobalLimitsDoNotLetNewRequestsBypassWaiters) {
    for (bool limit_owners : {true, false}) {
        SCOPED_TRACE(limit_owners);
        auto config =
            limit_owners ? Config(0, 1, 3000) : Config(2 * kMiB, 0, 3000);
        OwnerPushBudget budget(config);
        auto held = budget.Acquire("busy", kWindow, kMiB);
        ASSERT_NE(held, nullptr);
        auto first = std::async(std::launch::async, [&] {
            return budget.Acquire("new", kWindow, 2 * kMiB);
        });
        ASSERT_TRUE(
            WaitUntil([&] { return budget.GetSnapshot().wait_calls == 1; }));

        // Another request for the busy owner fits right now, but granting
        // it would keep the older waiter from ever getting enough capacity.
        auto later = std::async(std::launch::async, [&] {
            return budget.Acquire("busy", kWindow, kMiB);
        });
        ASSERT_TRUE(WaitUntil([&] {
            return budget.GetSnapshot().wait_calls == 2 ||
                   later.wait_for(std::chrono::seconds(0)) ==
                       std::future_status::ready;
        }));
        ASSERT_EQ(budget.GetSnapshot().wait_calls, 2u);
        held->Release();
        auto granted = first.get();
        ASSERT_NE(granted, nullptr);
        EXPECT_EQ(later.wait_for(std::chrono::seconds(0)),
                  std::future_status::timeout);
        granted->Release();
        EXPECT_NE(later.get(), nullptr);
        EXPECT_EQ(budget.GetSnapshot().wait_timeouts, 0u);
    }
}

TEST(OwnerPushBudgetTest, FairDispatchSkipsBlockedOwner) {
    auto budget =
        OwnerPushBudget(Config(2 * kMiB, 0, 5000, false, /*max_inflight_ops=*/0,
                               /*max_inflight_per_owner=*/1));
    auto owner_a = budget.Acquire("owner-a", kWindow, kMiB);
    auto owner_b = budget.Acquire("owner-b", kWindow, kMiB);
    ASSERT_NE(owner_a, nullptr);
    ASSERT_NE(owner_b, nullptr);

    std::shared_ptr<OwnerPushBudgetLease> owner_a_retry;
    std::shared_ptr<OwnerPushBudgetLease> owner_c;
    std::atomic<bool> a_retry_done{false};
    std::atomic<bool> c_done{false};
    std::thread a_waiter([&] {
        owner_a_retry = budget.Acquire("owner-a", kWindow, kMiB);
        a_retry_done.store(true);
    });
    JoinOnExit a_join(a_waiter);
    ASSERT_TRUE(
        WaitUntil([&] { return budget.GetSnapshot().wait_calls == 1u; }));
    std::thread c_waiter([&] {
        owner_c = budget.Acquire("owner-c", kWindow, kMiB);
        c_done.store(true);
    });
    JoinOnExit c_join(c_waiter);
    ASSERT_TRUE(
        WaitUntil([&] { return budget.GetSnapshot().wait_calls == 2u; }));

    // owner-a is blocked by its per-owner cap, but owner-c can use the bytes
    // released by owner-b without waiting for owner-a.
    owner_b->Release();
    ASSERT_TRUE(WaitUntil([&] { return c_done.load(); }));
    EXPECT_NE(owner_c, nullptr);
    EXPECT_FALSE(a_retry_done.load());

    owner_a->Release();
    ASSERT_TRUE(WaitUntil([&] { return a_retry_done.load(); }));
    EXPECT_NE(owner_a_retry, nullptr);
    owner_c->Release();
    owner_a_retry->Release();
    a_waiter.join();
    c_waiter.join();
    EXPECT_EQ(budget.GetSnapshot().wait_timeouts, 0u);
    EXPECT_EQ(budget.GetSnapshot().inflight_ops, 0u);
}

TEST(OwnerPushBudgetTest, LimitsSmallRequestsByInflightWindow) {
    auto budget =
        OwnerPushBudget(Config(2 * kMiB, 0, 0, false, /*max_inflight_ops=*/24,
                               /*max_inflight_per_owner=*/4));
    std::vector<std::shared_ptr<OwnerPushBudgetLease>> leases;
    for (int i = 0; i < 24; ++i) {
        auto lease = budget.Acquire("owner-" + std::to_string(i % 8), kWindow,
                                    64 * 1024);
        ASSERT_NE(lease, nullptr);
        leases.push_back(std::move(lease));
    }
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 24u * 64 * 1024);
    EXPECT_EQ(budget.GetSnapshot().inflight_ops, 24u);
    EXPECT_EQ(budget.Acquire("owner-0", kWindow, 64 * 1024), nullptr);
    leases.clear();
    EXPECT_EQ(budget.GetSnapshot().inflight_ops, 0u);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 0u);
}

TEST(OwnerPushBudgetTest, WaitsForCapacityAndAdmitsAfterRelease) {
    auto budget = OwnerPushBudget(Config(kMiB, 0, 5000));
    auto held = budget.Acquire("owner-a", kMiB, kMiB);
    ASSERT_NE(held, nullptr);

    std::atomic<bool> finished{false};
    std::shared_ptr<OwnerPushBudgetLease> granted;
    std::thread waiter([&] {
        granted = budget.Acquire("owner-b", kMiB, kMiB);
        finished.store(true);
    });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (budget.GetSnapshot().wait_calls == 0 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(budget.GetSnapshot().wait_calls, 1u);
    EXPECT_FALSE(finished.load());
    held->Release();
    waiter.join();
    ASSERT_NE(granted, nullptr);
    EXPECT_EQ(budget.GetSnapshot().wait_timeouts, 0u);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, kMiB);
    EXPECT_EQ(budget.GetSnapshot().active_owners, 1u);
    granted->Release();
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 0u);
}

TEST(OwnerPushBudgetTest, WaitTimesOutAndRejects) {
    auto budget = OwnerPushBudget(Config(kMiB, 0, 50));
    auto held = budget.Acquire("owner-a", kMiB, kMiB);
    ASSERT_NE(held, nullptr);
    const auto start = std::chrono::steady_clock::now();
    EXPECT_EQ(budget.Acquire("owner-b", kMiB, kMiB), nullptr);
    const auto elapsed = std::chrono::steady_clock::now() - start;
    EXPECT_GE(elapsed, std::chrono::milliseconds(40));
    EXPECT_EQ(budget.GetSnapshot().wait_calls, 1u);
    EXPECT_EQ(budget.GetSnapshot().wait_timeouts, 1u);
}

TEST(OwnerPushBudgetTest, ObserveModeDoesNotBlockAndCounts) {
    auto budget = OwnerPushBudget(Config(kMiB, 0, 5000, /*observe=*/true));
    auto first = budget.Acquire("owner-a", kMiB, kMiB);
    ASSERT_NE(first, nullptr);
    const auto start = std::chrono::steady_clock::now();
    auto second = budget.Acquire("owner-b", kMiB, kMiB);
    ASSERT_NE(second, nullptr);
    EXPECT_LT(std::chrono::steady_clock::now() - start,
              std::chrono::milliseconds(500));
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 2 * kMiB);
    EXPECT_EQ(budget.GetSnapshot().observe_over_budget, 1u);
    EXPECT_EQ(budget.GetSnapshot().wait_calls, 0u);
}

TEST(OwnerPushBudgetTest, QuarantineKeepsReservationCharged) {
    auto budget = OwnerPushBudget(Config(2 * kMiB));
    auto quarantined = budget.Acquire("owner-a", kMiB, kMiB);
    ASSERT_NE(quarantined, nullptr);
    auto active = budget.Acquire("owner-b", kMiB, kMiB);
    ASSERT_NE(active, nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 2 * kMiB);

    quarantined->Quarantine();
    // The quarantined owner's bytes stay charged after the lease is consumed.
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 2 * kMiB);
    EXPECT_EQ(budget.GetSnapshot().quarantined_owners, 1u);
    active->Release();
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, kMiB);
    EXPECT_EQ(budget.GetSnapshot().quarantined_owners, 1u);

    // One more owner fits in the remaining budget; a second does not.
    auto other = budget.Acquire("owner-c", kMiB, kMiB);
    ASSERT_NE(other, nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 2 * kMiB);
    EXPECT_EQ(budget.Acquire("owner-d", kMiB, kMiB), nullptr);

    // A new request for the quarantined owner shares its charged account, so
    // it is admitted without growing the reservation past the window.
    auto retry = budget.Acquire("owner-a", kMiB, kMiB);
    ASSERT_NE(retry, nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 2 * kMiB);
    // Quarantine and release are idempotent on a consumed lease.
    quarantined->Quarantine();
    quarantined->Release();
    retry->Release();
    other->Release();
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, kMiB);
    EXPECT_EQ(budget.GetSnapshot().quarantined_owners, 1u);
}

TEST(OwnerPushBudgetTest, ExpiredChargeWakesWaiterForRestartedOwner) {
    OwnerPushBudget budget(Config(kMiB, 1, 3000));
    auto lost = budget.Acquire("host:1000", kWindow, kMiB);
    ASSERT_NE(lost, nullptr);
    auto restarted = std::async(std::launch::async, [&] {
        return budget.Acquire("host:2000", kWindow, kMiB);
    });
    ASSERT_TRUE(
        WaitUntil([&] { return budget.GetSnapshot().wait_calls == 1; }));
    lost->Quarantine();
    EXPECT_EQ(budget.GetSnapshot().quarantined_owners, 1u);

    // No subsequent release or admission can wake the waiter.
    auto lease = restarted.get();
    ASSERT_NE(lease, nullptr);
    auto snapshot = budget.GetSnapshot();
    EXPECT_EQ(snapshot.quarantined_owners, 0u);
    EXPECT_EQ(snapshot.active_owners, 1u);
    EXPECT_EQ(snapshot.reserved_bytes, kMiB);
    EXPECT_EQ(snapshot.wait_timeouts, 0u);
    lease->Release();
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 0u);
}

TEST(OwnerPushBudgetTest, ExpiryPreservesLiveBytesOnTheSameOwner) {
    OwnerPushBudget budget(Config(2 * kMiB));
    auto live = budget.Acquire("owner", kWindow, kMiB);
    auto lost = budget.Acquire("owner", kWindow, kMiB);
    ASSERT_NE(live, nullptr);
    ASSERT_NE(lost, nullptr);
    lost->Quarantine();
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 2 * kMiB);
    ASSERT_TRUE(
        WaitUntil([&] { return budget.GetSnapshot().quarantined_owners == 0; },
                  std::chrono::seconds(3)));
    auto snapshot = budget.GetSnapshot();
    EXPECT_EQ(snapshot.reserved_bytes, kMiB);
    EXPECT_EQ(snapshot.active_owners, 1u);
    EXPECT_EQ(snapshot.inflight_ops, 1u);
    live->Release();
    EXPECT_EQ(budget.GetSnapshot().active_owners, 0u);
}

TEST(OwnerPushBudgetTest, SnapshotReportsLimits) {
    auto budget = OwnerPushBudget(Config(16 * kMiB, 4, 0, false, 12, 3));
    auto lease = budget.Acquire("owner-a", kWindow, kMiB);
    ASSERT_NE(lease, nullptr);
    const auto snapshot = budget.GetSnapshot();
    EXPECT_EQ(snapshot.limit_bytes, 16 * kMiB);
    EXPECT_EQ(snapshot.limit_active_owners, 4u);
    EXPECT_EQ(snapshot.limit_inflight_ops, 12u);
    EXPECT_EQ(snapshot.limit_inflight_per_owner, 3u);
    EXPECT_EQ(snapshot.reserved_bytes, kMiB);
    EXPECT_EQ(snapshot.inflight_ops, 1u);
    EXPECT_EQ(snapshot.active_owners, 1u);
    EXPECT_EQ(snapshot.quarantined_owners, 0u);
}

}  // namespace
}  // namespace mooncake::store
