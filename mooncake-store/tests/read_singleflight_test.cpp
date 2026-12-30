#include <gtest/gtest.h>

#include <chrono>
#include <string>
#include <vector>

#include "common/read_singleflight.h"

namespace mooncake {
namespace {

TEST(ReadSingleFlightTest, SharesOnlyAnActiveRead) {
    ReadSingleFlight<std::string, int> reads;
    auto leader = reads.Acquire("key");
    auto follower = reads.Acquire("key");
    EXPECT_TRUE(leader.IsLeader());
    EXPECT_FALSE(follower.IsLeader());
    EXPECT_EQ(follower.Result().wait_for(std::chrono::seconds(0)),
              std::future_status::timeout);
    leader.Publish(42);
    EXPECT_EQ(follower.Result().get(), 42);
    EXPECT_TRUE(reads.Acquire("key").IsLeader());
}

TEST(ReadSingleFlightTest, BatchFetchesDistinctKeysAndKeepsInputOrder) {
    ReadSingleFlight<std::string, int> reads;
    const auto fetch = [](const std::vector<std::string>& keys) {
        EXPECT_EQ(keys, (std::vector<std::string>{"b", "a", "missing"}));
        return std::vector<int>{2, 1, -1};
    };
    EXPECT_EQ(reads.RunBatch({"b", "a", "missing", "b"}, fetch),
              (std::vector<int>{2, 1, -1, 2}));
    EXPECT_EQ(reads.RunBatch({"missing", "b"},
                             [](const auto& keys) {
                                 EXPECT_EQ(keys, (std::vector<std::string>{
                                                     "missing", "b"}));
                                 return std::vector<int>{3, 4};
                             }),
              (std::vector<int>{3, 4}));
}

TEST(ReadSingleFlightTest, BatchPublishesLeadersBeforeWaitingForJoinedKeys) {
    using namespace std::chrono_literals;
    ReadSingleFlight<std::string, int> reads;
    auto earlier_leader = reads.Acquire("shared");
    std::promise<std::shared_future<int>> owned_result;
    auto captured = owned_result.get_future();
    auto batch = std::async(std::launch::async, [&] {
        return reads.RunBatch(
            {"shared", "owned", "shared"}, [&](const auto& leader_keys) {
                EXPECT_EQ(leader_keys, (std::vector<std::string>{"owned"}));
                owned_result.set_value(reads.Acquire("owned").Result());
                return std::vector<int>{2};
            });
    });
    const auto captured_status = captured.wait_for(5s);
    auto published = captured_status == std::future_status::ready
                         ? captured.get()
                         : std::shared_future<int>{};
    const auto own_status = published.valid() ? published.wait_for(5s)
                                              : std::future_status::deferred;
    earlier_leader.Publish(1);
    EXPECT_EQ(captured_status, std::future_status::ready);
    EXPECT_EQ(own_status, std::future_status::ready);
    if (published.valid()) {
        EXPECT_EQ(published.get(), 2);
    }
    EXPECT_EQ(batch.get(), (std::vector<int>{1, 2, 1}));
}

TEST(ReadSingleFlightTest, AbandonedProducerWakesReadersAndAllowsRetry) {
    ReadSingleFlight<std::string, int> reads;
    std::shared_future<int> result;
    {
        auto leader = reads.Acquire("key");
        result = reads.Acquire("key").Result();
    }
    ASSERT_EQ(result.wait_for(std::chrono::seconds(0)),
              std::future_status::ready);
    try {
        result.get();
        FAIL() << "An abandoned producer must not leave a pending result";
    } catch (const std::future_error& error) {
        EXPECT_EQ(error.code(),
                  std::make_error_code(std::future_errc::broken_promise));
    }
    EXPECT_TRUE(reads.Acquire("key").IsLeader());
}

TEST(ReadSingleFlightTest, InvalidatedProducerCannotEraseItsReplacement) {
    ReadSingleFlight<std::string, int> reads;
    auto old = reads.Acquire("key");
    auto old_follower = reads.Acquire("key");
    reads.InvalidateIf([](const auto& key) { return key == "key"; });
    auto replacement = reads.Acquire("key");
    ASSERT_TRUE(replacement.IsLeader());
    old.Publish(1);
    EXPECT_EQ(old_follower.Result().get(), 1);
    auto new_follower = reads.Acquire("key");
    ASSERT_FALSE(new_follower.IsLeader());
    replacement.Publish(2);
    EXPECT_EQ(new_follower.Result().get(), 2);
}

TEST(ReadSingleFlightTest, RetirementFreezesTheJoinedSet) {
    ReadSingleFlight<std::string, int> reads;
    auto leader = reads.Acquire("key");
    EXPECT_FALSE(leader.Retire());
    auto fresh = reads.Acquire("key");
    EXPECT_TRUE(fresh.IsLeader());
    leader.Publish(1);
    auto follower = reads.Acquire("key");
    EXPECT_FALSE(follower.IsLeader());
    EXPECT_TRUE(fresh.Retire());
    fresh.Publish(2);
    EXPECT_EQ(follower.Result().get(), 2);
}

TEST(ReadSingleFlightTest, MovingProducerTicketsPreservesOwnership) {
    ReadSingleFlight<std::string, int> reads;
    std::vector<decltype(reads.Acquire("key"))> leaders;
    for (int i = 0; i < 32; ++i) {
        leaders.push_back(reads.Acquire(std::to_string(i)));
    }
    for (int i = 0; i < 32; ++i) {
        auto follower = reads.Acquire(std::to_string(i));
        ASSERT_FALSE(follower.IsLeader());
        leaders[i].Publish(i);
        EXPECT_EQ(follower.Result().get(), i);
    }
}

TEST(ReadSingleFlightTest, CountsWaitersThatJoinBeforeRetirement) {
    ReadSingleFlight<std::string, int> reads;
    auto leader = reads.Acquire("key");
    ASSERT_TRUE(leader.IsLeader());
    EXPECT_EQ(leader.WaiterCount(), 0);
    auto first = reads.Acquire("key");
    auto second = reads.Acquire("key");
    EXPECT_FALSE(first.IsLeader());
    EXPECT_FALSE(second.IsLeader());
    EXPECT_EQ(leader.WaiterCount(), 2);
    leader.Publish(7);
    EXPECT_EQ(first.Result().get(), 7);
    EXPECT_EQ(second.Result().get(), 7);
}

}  // namespace
}  // namespace mooncake
