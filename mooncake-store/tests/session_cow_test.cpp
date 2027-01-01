#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "metadata/session_cow_table.h"

namespace mooncake::metadata {

struct SessionCowTableTestPeer {
    static long RootOwners(const SessionCowTable& table, const SessionId& id) {
        std::shared_lock lock(table.mutex_);
        return table.roots_.find(id)->second.use_count();
    }
};

namespace {

TEST(SessionCowTest, CloneSharesOneRootAndReclaimsEveryBlock) {
    SessionCowTable table;
    constexpr uint64_t kBlocks = 16384;
    std::vector<std::weak_ptr<const SessionCowTable::Block>> blocks;
    for (uint64_t i = 0; i < kBlocks; ++i) {
        ASSERT_TRUE(table.Put("large", i, {std::to_string(i), i + 1}));
        blocks.emplace_back(table.Get("large", i).value());
    }
    ASSERT_TRUE(table.Put("small", 0, {"0", 1}));
    ASSERT_TRUE(table.CloneSession("large", "copy"));
    // The roots have one owner per session, but the leaf handles still have
    // just one owner each. This is deterministic even on a busy CI runner.
    EXPECT_EQ(SessionCowTableTestPeer::RootOwners(table, "large"), 2);
    EXPECT_EQ(SessionCowTableTestPeer::RootOwners(table, "copy"), 2);
    for (const auto& block : blocks) {
        ASSERT_EQ(block.use_count(), 1);
        ASSERT_EQ(table.RefCount(block.lock()), 2u);
    }

    using Clock = std::chrono::steady_clock;
    for (const SessionId id : {"small", "large"}) {
        std::array<int64_t, 1001> samples;
        for (auto& ns : samples) {
            const auto start = Clock::now();
            auto cloned = table.CloneSession(id, "probe");
            ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                     Clock::now() - start)
                     .count();
            ASSERT_TRUE(cloned);
            ASSERT_TRUE(table.DropSession("probe"));
        }
        auto median = samples.begin() + samples.size() / 2;
        std::nth_element(samples.begin(), median, samples.end());
        RecordProperty(id + "_median_clone_ns", *median);
    }

    ASSERT_TRUE(table.DropSession("large"));
    for (uint64_t i = 0; i < kBlocks; ++i) {
        auto block = table.Get("copy", i);
        ASSERT_TRUE(block);
        ASSERT_EQ(*block, blocks[i].lock());
        ASSERT_EQ(table.RefCount(*block), 1u);
    }
    ASSERT_TRUE(table.DropSession("copy"));
    for (const auto& block : blocks) {
        ASSERT_TRUE(block.expired());
    }
}

TEST(SessionCowTest, BothWritersDivergeAndReadersKeepTheirPublication) {
    SessionCowTable table;
    constexpr uint64_t kHigh = std::numeric_limits<uint64_t>::max();
    ASSERT_TRUE(table.Put("a", 0, {"p", 1}));
    ASSERT_TRUE(table.Put("a", kHigh, {"q", 2}));
    auto p = table.Get("a", 0).value();
    auto q = table.Get("a", kHigh).value();
    ASSERT_TRUE(table.CloneSession("a", "b"));
    ASSERT_TRUE(table.Put("b", 0, {"p", 3}));
    ASSERT_TRUE(table.Put("a", kHigh, {"r", 4}));
    EXPECT_EQ(table.Get("a", 0).value(), p);
    EXPECT_EQ(table.Get("b", kHigh).value(), q);
    EXPECT_EQ(table.Get("b", 0).value()->object.generation, 3u);
    EXPECT_EQ(table.Get("a", kHigh).value()->object.key, "r");
    EXPECT_EQ(table.RefCount(p), 1u);
    EXPECT_EQ(table.RefCount(q), 1u);
    ASSERT_TRUE(table.Put("b", 7, {"private", 5}));
    EXPECT_EQ(table.Get("a", 7).error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_TRUE(table.DropSession("a"));
    EXPECT_EQ(table.RefCount(p), 0u);
    EXPECT_EQ(p->object.generation, 1u);
    ASSERT_TRUE(table.Put("a", 0, {"reused", 6}));
    EXPECT_EQ(table.Get("b", 0).value()->object.generation, 3u);
    ASSERT_TRUE(table.DropSession("b"));
    EXPECT_EQ(table.RefCount(q), 0u);
}

TEST(SessionCowTest, SparseIndicesAndLastOverwriteReleaseOnlyOneLeaf) {
    SessionCowTable table;
    ASSERT_TRUE(table.Put("a", 0, {"old", 1}));
    for (int bit = 0; bit < 64; ++bit) {
        const uint64_t index = uint64_t{1} << bit;
        ASSERT_TRUE(table.Put("a", index, {"branch", index}));
    }
    ASSERT_TRUE(table.CloneSession("a", "b"));
    std::weak_ptr<const SessionCowTable::Block> old = table.Get("a", 0).value();
    ASSERT_TRUE(table.Put("a", 0, {"new", 2}));
    ASSERT_FALSE(old.expired());
    ASSERT_TRUE(table.Put("b", 0, {"new", 3}));
    EXPECT_TRUE(old.expired());
    for (int bit = 0; bit < 64; ++bit) {
        const uint64_t index = uint64_t{1} << bit;
        auto block = table.Get("b", index).value();
        EXPECT_EQ(block->object.generation, index);
        EXPECT_EQ(table.RefCount(block), 2u);
    }
}

TEST(SessionCowTest, DescendantsDoNotDependOnAncestorLifetimes) {
    SessionCowTable table;
    ASSERT_TRUE(table.Put("a", 42, {"base", 1}));
    ASSERT_TRUE(table.CloneSession("a", "b"));
    ASSERT_TRUE(table.Put("b", 8, {"suffix", 2}));
    ASSERT_TRUE(table.CloneSession("b", "c"));
    auto base = table.Get("c", 42).value();
    EXPECT_EQ(table.RefCount(base), 3u);
    ASSERT_TRUE(table.DropSession("b"));
    EXPECT_EQ(table.RefCount(base), 2u);
    ASSERT_TRUE(table.Put("a", 42, {"other", 3}));
    EXPECT_EQ(table.RefCount(base), 1u);
    SessionId parent = "c";
    for (int i = 1; i <= 4096; ++i) {
        auto child = std::to_string(i);
        ASSERT_TRUE(table.CloneSession(parent, child));
        ASSERT_TRUE(table.Put(child, 0, {"tail", static_cast<uint64_t>(i)}));
        ASSERT_TRUE(table.DropSession(parent));
        parent = child;
    }
    EXPECT_EQ(table.Get(parent, 42).value(), base);
    EXPECT_EQ(table.Get(parent, 8).value()->object.key, "suffix");
    EXPECT_EQ(table.Get(parent, 0).value()->object.generation, 4096u);
    EXPECT_EQ(table.RefCount(base), 1u);
}

TEST(SessionCowTest, RejectionsLeaveBothSessionsUnchanged) {
    SessionCowTable table;
    EXPECT_EQ(table.CloneSession("missing", "b").error(),
              ErrorCode::SESSION_NOT_FOUND);
    EXPECT_EQ(table.Get("b", 0).error(), ErrorCode::SESSION_NOT_FOUND);
    EXPECT_EQ(table.DropSession("b").error(), ErrorCode::SESSION_NOT_FOUND);
    ASSERT_TRUE(table.Put("a", 0, {"a", 1}));
    ASSERT_TRUE(table.Put("b", 0, {"b", 2}));
    EXPECT_EQ(table.CloneSession("a", "b").error(),
              ErrorCode::SESSION_ALREADY_EXISTS);
    EXPECT_EQ(table.CloneSession("a", "a").error(), ErrorCode::INVALID_PARAMS);
    for (const auto& id :
         {SessionId{}, SessionId(4097, 'x'), SessionId("a\0b", 3)}) {
        EXPECT_EQ(table.CloneSession("a", id).error(),
                  ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(table.Put(id, 0, {"x", 1}).error(),
                  ErrorCode::INVALID_PARAMS);
    }
    EXPECT_EQ(table.Get("a", 0).value()->object.key, "a");
    EXPECT_EQ(table.Get("b", 0).value()->object.key, "b");
}

TEST(SessionCowTest, ConcurrentWritersReadersClonesAndDrops) {
    SessionCowTable table;
    ASSERT_TRUE(table.Put("source", 0, {"1", 1}));
    ASSERT_TRUE(table.Put("source", 1, {"shared", 1}));
    auto shared = table.Get("source", 1).value();
    constexpr int kThreads = 8;
    std::barrier start(kThreads);
    std::atomic<int> winners{0};
    std::vector<std::jthread> workers;
    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&, t] {
            const auto id = std::to_string(t);
            start.arrive_and_wait();
            auto result = table.CloneSession("source", "race");
            if (result) {
                ++winners;
            } else {
                EXPECT_EQ(result.error(), ErrorCode::SESSION_ALREADY_EXISTS);
            }
            for (uint64_t i = 1; i <= 512; ++i) {
                if (t < 2) {
                    ASSERT_TRUE(table.Put("source", 0, {std::to_string(i), i}));
                } else if (t < 4) {
                    auto block = table.Get("source", 0);
                    ASSERT_TRUE(block);
                    EXPECT_EQ((*block)->object.key,
                              std::to_string((*block)->object.generation));
                } else {
                    ASSERT_TRUE(table.CloneSession("source", id));
                    auto snapshot = table.Get(id, 0).value();
                    ASSERT_TRUE(table.Put(id, 1, {"private", i}));
                    EXPECT_EQ(table.Get(id, 0).value(), snapshot);
                    EXPECT_EQ(table.Get("source", 1).value(), shared);
                    ASSERT_TRUE(table.DropSession(id));
                }
            }
        });
    }
    workers.clear();  // Join all writers before checking the final counts.
    EXPECT_EQ(winners, 1);
    EXPECT_EQ(table.RefCount(shared), 2u);
    ASSERT_TRUE(table.DropSession("race"));
    EXPECT_EQ(table.RefCount(shared), 1u);
}

}  // namespace
}  // namespace mooncake::metadata
