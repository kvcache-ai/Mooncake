// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "path_stats.h"

#include <gtest/gtest.h>

#include <atomic>
#include <memory>
#include <shared_mutex>
#include <thread>
#include <vector>

#include "config.h"

namespace mooncake {

class PathStatsRegistryTestPeer {
   public:
    // Keys that have a node in the lookup maps.
    static size_t mappedKeys(const PathStatsRegistry& registry) {
        size_t keys = 0;
        for (const auto& shard : registry.shards_) {
            std::shared_lock<std::shared_mutex> lock(shard.mutex);
            keys += shard.paths.size();
        }
        return keys;
    }
};

namespace {

// Two distinct objects stand in for transport instances.
int transport_a = 1;
int transport_b = 2;
const void* const kRdma = &transport_a;
const void* const kTcp = &transport_b;

class PathStatsRegistryTest : public ::testing::Test {
   protected:
    std::unique_ptr<PathStatsRegistry> makeRegistry(size_t max_paths = 16) {
        PathStatsRegistry::Options options;
        options.window_ms = 10000;
        options.slices = 10;
        options.max_paths = max_paths;
        options.clock_ms = [this] { return now_ms_.load(); };
        return std::make_unique<PathStatsRegistry>(std::move(options));
    }

    static uint64_t totalCount(const PathStatsSnapshot& snapshot) {
        uint64_t count = 0;
        for (const auto& bucket : snapshot.window) count += bucket.count;
        return count;
    }

    std::atomic<uint64_t> now_ms_{100000};
};

TEST(PathStatsSizeClassTest, PowerOfTwoClassesFrom4KiB) {
    EXPECT_EQ(pathStatsSizeClass(0), 0u);
    EXPECT_EQ(pathStatsSizeClass(1), 0u);
    EXPECT_EQ(pathStatsSizeClass(8191), 0u);
    EXPECT_EQ(pathStatsSizeClass(8192), 1u);
    EXPECT_EQ(pathStatsSizeClass(16383), 1u);
    EXPECT_EQ(pathStatsSizeClass(1 << 20), 8u);
    EXPECT_EQ(pathStatsSizeClass((16u << 20) - 1), 11u);
    EXPECT_EQ(pathStatsSizeClass(16u << 20), 12u);
    EXPECT_EQ(pathStatsSizeClass(uint64_t{1} << 40), 12u);
}

TEST_F(PathStatsRegistryTest, RecordsCompletedTransfersBySizeClass) {
    auto registry = makeRegistry();
    auto* path = registry->onStart(kRdma, "rdma", 7, 1 << 20);
    EXPECT_EQ(registry->get({kRdma}, 7)->inflight_bytes, uint64_t{1} << 20);
    registry->onEnd(path, 1 << 20, 300, true);
    path = registry->onStart(kRdma, "rdma", 7, 1 << 20);
    registry->onEnd(path, 1 << 20, 500, true);
    path = registry->onStart(kRdma, "rdma", 7, 4096);
    registry->onEnd(path, 4096, 0, false);

    auto snapshot = registry->get({kRdma}, 7);
    ASSERT_TRUE(snapshot.has_value());
    EXPECT_EQ(snapshot->target, 7u);
    EXPECT_EQ(snapshot->transport, "rdma");
    EXPECT_EQ(snapshot->inflight_bytes, 0u);
    const auto& mib = snapshot->window[pathStatsSizeClass(1 << 20)];
    EXPECT_EQ(mib.count, 2u);
    EXPECT_EQ(mib.bytes, uint64_t{2} << 20);
    EXPECT_EQ(mib.latency_us_sum, 800u);
    EXPECT_EQ(mib.latency_us_sq_sum, 300u * 300 + 500u * 500);
    EXPECT_EQ(mib.failures, 0u);
    EXPECT_EQ(snapshot->window[0].count, 0u);
    EXPECT_EQ(snapshot->window[0].failures, 1u);
    EXPECT_FALSE(registry->get({kRdma}, 8).has_value());
    EXPECT_FALSE(registry->get({kTcp}, 7).has_value());
}

TEST_F(PathStatsRegistryTest, WindowRollsAndExpiresOneSliceAtATime) {
    auto registry = makeRegistry();
    auto record = [&](uint64_t latency_us) {
        auto* path = registry->onStart(kTcp, "tcp", 1, 65536);
        registry->onEnd(path, 65536, latency_us, true);
    };
    record(10);  // slice t
    now_ms_ += 4000;
    record(20);  // slice t + 4
    now_ms_ += 5000;
    EXPECT_EQ(totalCount(*registry->get({kTcp}, 1)), 2u);

    // Ten slices later the first sample leaves the window, the second stays.
    now_ms_ += 1000;
    auto snapshot = registry->get({kTcp}, 1);
    EXPECT_EQ(totalCount(*snapshot), 1u);
    EXPECT_EQ(snapshot->window[pathStatsSizeClass(65536)].latency_us_sum, 20u);
    EXPECT_LE(snapshot->window_ms, 10000u);
    EXPECT_GE(snapshot->window_ms, 9000u);

    // A slot reused after a full window starts from zero.
    record(30);
    snapshot = registry->get({kTcp}, 1);
    EXPECT_EQ(totalCount(*snapshot), 2u);
    EXPECT_EQ(snapshot->window[pathStatsSizeClass(65536)].latency_us_sum, 50u);

    now_ms_ += 60000;
    snapshot = registry->get({kTcp}, 1);
    ASSERT_TRUE(snapshot.has_value());
    EXPECT_EQ(totalCount(*snapshot), 0u);
}

TEST_F(PathStatsRegistryTest, RefusedTaskOnlyReleasesInflightBytes) {
    auto registry = makeRegistry();
    auto* path = registry->onStart(kRdma, "rdma", 3, 8192);
    registry->onEnd(path, 8192, 0, true, /*record_sample=*/false);
    auto snapshot = registry->get({kRdma}, 3);
    EXPECT_EQ(snapshot->inflight_bytes, 0u);
    EXPECT_EQ(totalCount(*snapshot), 0u);
    EXPECT_EQ(snapshot->window[1].failures, 0u);
}

TEST_F(PathStatsRegistryTest, MergesTransportsOfOneTargetAndScopesByOwner) {
    auto registry = makeRegistry();
    registry->onEnd(registry->onStart(kRdma, "rdma", 5, 4096), 4096, 10, true);
    registry->onEnd(registry->onStart(kTcp, "tcp", 5, 4096), 4096, 30, true);
    auto merged = registry->get({kRdma, kTcp}, 5);
    ASSERT_TRUE(merged.has_value());
    EXPECT_EQ(merged->transport, "rdma,tcp");
    EXPECT_EQ(merged->window[0].count, 2u);
    EXPECT_EQ(merged->window[0].latency_us_sum, 40u);

    EXPECT_EQ(registry->list().size(), 2u);
    auto rdma_only = registry->list({kRdma});
    ASSERT_EQ(rdma_only.size(), 1u);
    EXPECT_EQ(rdma_only[0].transport, "rdma");
}

TEST_F(PathStatsRegistryTest, PathsBeyondTheLimitShareTheOverflowEntry) {
    auto registry = makeRegistry(/*max_paths=*/1);
    auto* first = registry->onStart(kRdma, "rdma", 1, 4096);
    auto* second = registry->onStart(kRdma, "rdma", 2, 4096);
    auto* third = registry->onStart(kTcp, "tcp", 3, 4096);
    EXPECT_NE(first, second);
    EXPECT_EQ(second, third);
    registry->onEnd(first, 4096, 1, true);
    registry->onEnd(second, 4096, 2, true);
    registry->onEnd(third, 4096, 3, true);

    // An overflowed key has no statistics of its own.
    EXPECT_FALSE(registry->get({kRdma}, 2).has_value());
    auto all = registry->list();
    ASSERT_EQ(all.size(), 2u);
    EXPECT_EQ(all[1].transport, "other");
    EXPECT_EQ(all[1].window[0].count, 2u);
    // Later tasks of an overflowed key keep hitting the overflow entry.
    EXPECT_EQ(registry->onStart(kRdma, "rdma", 2, 0), second);
}

TEST_F(PathStatsRegistryTest, OverflowedKeysAreNotMapped) {
    // However many targets show up, only paths with statistics of their own
    // take a map node.
    for (size_t max_paths : {size_t{0}, size_t{1}}) {
        auto registry = makeRegistry(max_paths);
        for (uint64_t target = 0; target < 1000; ++target) {
            auto* path = registry->onStart(kRdma, "rdma", target, 4096);
            registry->onEnd(path, 4096, 1, true);
        }
        EXPECT_EQ(PathStatsRegistryTestPeer::mappedKeys(*registry), max_paths);
        auto all = registry->list();
        ASSERT_EQ(all.size(), max_paths + 1);
        EXPECT_EQ(all.back().transport, "other");
        EXPECT_EQ(totalCount(all.back()), 1000 - max_paths);
        EXPECT_EQ(all.back().inflight_bytes, 0u);
    }
}

TEST_F(PathStatsRegistryTest, WindowShorterThanItsSliceCountKeepsItsLength) {
    PathStatsRegistry::Options options;
    options.window_ms = 10;
    options.slices = 600;
    options.clock_ms = [this] { return now_ms_.load(); };
    PathStatsRegistry registry(std::move(options));
    EXPECT_EQ(registry.windowMs(), 10u);
    EXPECT_EQ(registry.sliceCount(), 10u);

    registry.onEnd(registry.onStart(kTcp, "tcp", 1, 4096), 4096, 7, true);
    now_ms_ += 9;
    EXPECT_EQ(totalCount(*registry.get({kTcp}, 1)), 1u);
    now_ms_ += 1;
    EXPECT_EQ(totalCount(*registry.get({kTcp}, 1)), 0u);
}

TEST_F(PathStatsRegistryTest, WindowIsRoundedUpToWholeSlices) {
    for (const auto& [window_ms, slices, slice_count, effective_ms] :
         std::vector<std::array<uint64_t, 4>>{{10000, 10, 10, 10000},
                                              {1000, 600, 500, 1000},
                                              {1001, 10, 10, 1010},
                                              {1, 1, 1, 1}}) {
        PathStatsRegistry::Options options;
        options.window_ms = window_ms;
        options.slices = static_cast<uint32_t>(slices);
        PathStatsRegistry registry(std::move(options));
        EXPECT_EQ(registry.sliceCount(), slice_count) << window_ms;
        EXPECT_EQ(registry.windowMs(), effective_ms) << window_ms;
    }
}

TEST_F(PathStatsRegistryTest, RetiredTransportStartsFreshButOldTasksFinish) {
    auto registry = makeRegistry();
    auto* old_path = registry->onStart(kRdma, "rdma", 9, 4096);
    registry->retireTransport(kRdma);
    EXPECT_FALSE(registry->get({kRdma}, 9).has_value());
    EXPECT_TRUE(registry->list().empty());

    // The in-flight task still finishes on its (unlinked) entry.
    registry->onEnd(old_path, 4096, 5, true);
    auto* new_path = registry->onStart(kRdma, "rdma", 9, 4096);
    EXPECT_NE(new_path, old_path);
    auto snapshot = registry->get({kRdma}, 9);
    EXPECT_EQ(snapshot->inflight_bytes, 4096u);
    EXPECT_EQ(totalCount(*snapshot), 0u);
    registry->onEnd(new_path, 4096, 5, true);
}

TEST_F(PathStatsRegistryTest, NewRegistryStartsFromEmptyPaths) {
    // Lookups are cached per thread. A registry that is allocated where a
    // destroyed one lived must not see the old registry's paths.
    auto first = makeRegistry();
    first->onEnd(first->onStart(kRdma, "rdma", 3, 4096), 4096, 5, true);
    first.reset();
    auto second = makeRegistry();
    auto* path = second->onStart(kRdma, "rdma", 3, 4096);
    auto snapshot = second->get({kRdma}, 3);
    ASSERT_TRUE(snapshot.has_value());
    EXPECT_EQ(snapshot->inflight_bytes, 4096u);
    EXPECT_EQ(totalCount(*snapshot), 0u);
    second->onEnd(path, 4096, 5, true);
}

TEST_F(PathStatsRegistryTest, ConcurrentRecordingLosesNoSamples) {
    auto registry = makeRegistry();
    constexpr int kThreads = 8;
    constexpr int kPerThread = 20000;
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            for (int i = 0; i < kPerThread; ++i) {
                // Half the threads share one path, the others spread out.
                const uint64_t target = t % 2 ? 1 : 2 + t;
                auto* path = registry->onStart(kRdma, "rdma", target, 4096);
                registry->onEnd(path, 4096, 1, true);
                // Rotate slices while other threads record.
                if (t == 0 && i % 1000 == 0) now_ms_ += 100;
            }
        });
    }
    for (auto& thread : threads) thread.join();
    uint64_t count = 0;
    uint64_t inflight = 0;
    for (const auto& snapshot : registry->list()) {
        count += totalCount(snapshot);
        inflight += snapshot.inflight_bytes;
    }
    EXPECT_EQ(count, uint64_t{kThreads} * kPerThread);
    EXPECT_EQ(inflight, 0u);
}

TEST(PathStatsRegistryEnvTest, DisabledByDefault) {
    if (globalConfig().enable_path_stats) GTEST_SKIP() << "enabled by env";
    EXPECT_EQ(PathStatsRegistry::instanceIfEnabled(), nullptr);
}

}  // namespace
}  // namespace mooncake
