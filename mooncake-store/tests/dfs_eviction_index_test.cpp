#include <gtest/gtest.h>

#include <chrono>
#include <string>

#include "metadata/dfs_eviction_index.h"

namespace mooncake {
namespace metadata {
namespace {

class DfsEvictionIndexTest : public ::testing::Test {
   protected:
    DfsEvictionIndex index_;
    DfsEvictionIndex::Clock::time_point t0{DfsEvictionIndex::Clock::time_point{} +
                                           std::chrono::seconds(100)};
};

TEST_F(DfsEvictionIndexTest, FileAndColdest) {
    index_.File("a", t0 + std::chrono::seconds(1));
    index_.File("b", t0 + std::chrono::seconds(2));
    index_.File("c", t0 + std::chrono::seconds(3));

    const auto entries = index_.Coldest(10);
    ASSERT_EQ(entries.size(), 3u);
    EXPECT_EQ(entries[0].key, "a");
    EXPECT_EQ(entries[1].key, "b");
    EXPECT_EQ(entries[2].key, "c");
}

TEST_F(DfsEvictionIndexTest, ColdestRespectsLimit) {
    for (int i = 0; i < 10; ++i) {
        index_.File("key-" + std::to_string(i),
                    t0 + std::chrono::seconds(i));
    }
    const auto entries = index_.Coldest(3);
    ASSERT_EQ(entries.size(), 3u);
    EXPECT_EQ(entries[0].key, "key-0");
    EXPECT_EQ(entries[2].key, "key-2");
}

TEST_F(DfsEvictionIndexTest, UnfileRemovesEntry) {
    index_.File("a", t0);
    index_.File("b", t0 + std::chrono::seconds(1));
    index_.Unfile("a");
    EXPECT_EQ(index_.Size(), 1u);
    const auto entries = index_.Coldest(10);
    ASSERT_EQ(entries.size(), 1u);
    EXPECT_EQ(entries[0].key, "b");
}

TEST_F(DfsEvictionIndexTest, UnfileMissingIsNoop) {
    index_.Unfile("never-filed");
    EXPECT_EQ(index_.Size(), 0u);
    EXPECT_TRUE(index_.Empty());
}

TEST_F(DfsEvictionIndexTest, TouchMovesKeyLater) {
    index_.File("cold", t0);
    index_.File("hot", t0 + std::chrono::seconds(10));
    // The cold key is read now; it becomes the hotter one.
    index_.Touch("cold", t0 + std::chrono::seconds(20));
    const auto entries = index_.Coldest(10);
    ASSERT_EQ(entries.size(), 2u);
    EXPECT_EQ(entries[0].key, "hot");
    EXPECT_EQ(entries[1].key, "cold");
}

TEST_F(DfsEvictionIndexTest, TouchMissingIsNoop) {
    index_.Touch("never-filed", t0);
    EXPECT_EQ(index_.Size(), 0u);
}

TEST_F(DfsEvictionIndexTest, RefileUpdatesRank) {
    index_.File("a", t0);
    index_.File("b", t0 + std::chrono::seconds(10));
    // Refile "a" with a later time; it is now the hotter key.
    index_.File("a", t0 + std::chrono::seconds(20));
    const auto entries = index_.Coldest(10);
    ASSERT_EQ(entries.size(), 2u);
    EXPECT_EQ(entries[0].key, "b");
    EXPECT_EQ(entries[1].key, "a");
}

TEST_F(DfsEvictionIndexTest, TouchDoesNotGoBackwards) {
    index_.File("a", t0 + std::chrono::seconds(100));
    index_.Touch("a", t0 + std::chrono::seconds(50));
    const auto entries = index_.Coldest(1);
    ASSERT_EQ(entries.size(), 1u);
    EXPECT_EQ(entries[0].accessed_at,
              t0 + std::chrono::seconds(100));
}

}  // namespace
}  // namespace metadata
}  // namespace mooncake
