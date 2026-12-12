// Tests for ValkeyObjectStorageAdapter that need no server.

#include "storage/distributed/valkey_adapter.h"

#include <gtest/gtest.h>

namespace mooncake {
namespace {

// Values from the Valkey Cluster specification and `CLUSTER KEYSLOT`.
TEST(ValkeyKeyHashSlotTest, MatchesClusterKeyslot) {
    EXPECT_EQ(ValkeyKeyHashSlot("123456789"), 12739);
    EXPECT_EQ(ValkeyKeyHashSlot("foo"), 12182);
    EXPECT_EQ(ValkeyKeyHashSlot("bar"), 5061);
    EXPECT_EQ(ValkeyKeyHashSlot(""), 0);
}

// Only the first `{...}` with a non-empty body is hashed.
TEST(ValkeyKeyHashSlotTest, HonorsHashTags) {
    EXPECT_EQ(ValkeyKeyHashSlot("{user1000}.following"),
              ValkeyKeyHashSlot("user1000"));
    EXPECT_EQ(ValkeyKeyHashSlot("{user1000}.followers"),
              ValkeyKeyHashSlot("user1000"));
    EXPECT_EQ(ValkeyKeyHashSlot("foo{bar}{zap}"), ValkeyKeyHashSlot("bar"));
    EXPECT_EQ(ValkeyKeyHashSlot("foo{{bar}}zap"), ValkeyKeyHashSlot("{bar"));
    // An empty tag, or no closing brace, hashes the whole key.
    EXPECT_NE(ValkeyKeyHashSlot("foo{}{bar}"), ValkeyKeyHashSlot("bar"));
    EXPECT_NE(ValkeyKeyHashSlot("foo{bar"), ValkeyKeyHashSlot("bar"));
}

TEST(ValkeyKeyHashSlotTest, IsBinarySafe) {
    const std::string with_nul("a\0b", 3);
    EXPECT_NE(ValkeyKeyHashSlot(with_nul), ValkeyKeyHashSlot("a"));
    EXPECT_LT(ValkeyKeyHashSlot(with_nul), 16384);
}

}  // namespace
}  // namespace mooncake
