// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include "owner_push_budget.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <optional>
#include <string>
#include <thread>

namespace mooncake::store {
namespace {

constexpr uint64_t kMiB = 1ULL << 20;
constexpr uint64_t kWindow = 8 * kMiB;

OwnerPushBudgetConfig Config(uint64_t max_bytes, uint32_t max_owners = 0,
                             int64_t wait_ms = 0, bool observe = false) {
    OwnerPushBudgetConfig config;
    config.max_bytes = max_bytes;
    config.max_active_owners = max_owners;
    config.wait_timeout = std::chrono::milliseconds(wait_ms);
    config.observe_only = observe;
    return config;
}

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
    ScopedEnvironmentVariable wait("MC_STORE_OWNER_PUSH_BUDGET_WAIT_MS",
                                   nullptr);
    ScopedEnvironmentVariable observe("MC_STORE_OWNER_PUSH_BUDGET_OBSERVE",
                                      nullptr);
    const auto config = OwnerPushBudgetConfig::FromEnvironment();
    EXPECT_FALSE(config.enabled());
    EXPECT_EQ(config.max_bytes, 0);
    EXPECT_EQ(config.max_active_owners, 0);
    EXPECT_EQ(config.wait_timeout.count(), 5000);
    EXPECT_FALSE(config.observe_only);
    EXPECT_EQ(OwnerPushBudget::FromEnvironment(), nullptr);
}

TEST(OwnerPushBudgetTest, EnvironmentOverridesAndClamps) {
    ScopedEnvironmentVariable bytes("MC_STORE_OWNER_PUSH_READER_BUDGET_BYTES",
                                    "16777216");
    ScopedEnvironmentVariable owners("MC_STORE_OWNER_PUSH_READER_MAX_OWNERS",
                                     "100000");
    ScopedEnvironmentVariable wait("MC_STORE_OWNER_PUSH_BUDGET_WAIT_MS", "-10");
    ScopedEnvironmentVariable observe("MC_STORE_OWNER_PUSH_BUDGET_OBSERVE",
                                      "1");
    auto config = OwnerPushBudgetConfig::FromEnvironment();
    EXPECT_TRUE(config.enabled());
    EXPECT_EQ(config.max_bytes, 16 * kMiB);
    EXPECT_EQ(config.max_active_owners, 4096u);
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

TEST(OwnerPushBudgetTest, RejectsOwnerWindowLargerThanBudget) {
    auto budget = OwnerPushBudget(Config(4 * kMiB));
    EXPECT_EQ(budget.Acquire("owner", 8 * kMiB, kMiB), nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, 0u);
    EXPECT_EQ(budget.GetSnapshot().active_owners, 0u);
}

TEST(OwnerPushBudgetTest, ObserveModeAdmitsOverBudgetWindow) {
    auto budget = OwnerPushBudget(Config(4 * kMiB, 0, 0, /*observe=*/true));
    auto lease = budget.Acquire("owner", 8 * kMiB, kMiB);
    ASSERT_NE(lease, nullptr);
    EXPECT_EQ(budget.GetSnapshot().reserved_bytes, kMiB);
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

TEST(OwnerPushBudgetTest, SnapshotReportsLimits) {
    auto budget = OwnerPushBudget(Config(16 * kMiB, 4));
    auto lease = budget.Acquire("owner-a", kWindow, kMiB);
    ASSERT_NE(lease, nullptr);
    const auto snapshot = budget.GetSnapshot();
    EXPECT_EQ(snapshot.limit_bytes, 16 * kMiB);
    EXPECT_EQ(snapshot.limit_active_owners, 4u);
    EXPECT_EQ(snapshot.reserved_bytes, kMiB);
    EXPECT_EQ(snapshot.active_owners, 1u);
    EXPECT_EQ(snapshot.quarantined_owners, 0u);
}

}  // namespace
}  // namespace mooncake::store
