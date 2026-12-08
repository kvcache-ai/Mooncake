// Copyright 2026 KVCache.AI
//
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

#include <gtest/gtest.h>
#include <mooncake_ep_topk_shadow.h>

namespace mooncake {
namespace {

TEST(TopkShadowTest, AcceptsBoundaryShapes) {
    size_t bytes = 1;
    ASSERT_TRUE(validateTopkShadowShape(0, 1, bytes));
    EXPECT_EQ(bytes, 0u);
    ASSERT_TRUE(validateTopkShadowShape(1, 8, bytes));
    EXPECT_EQ(bytes, 64u);
    ASSERT_TRUE(validateTopkShadowShape(1024, 32, bytes));
    EXPECT_EQ(bytes, 262144u);
}

TEST(TopkShadowTest, ReportsActualShapeAndLimits) {
    const struct {
        int tokens;
        int topk;
        uint64_t bytes;
    } cases[] = {{1025, 8, 65600}, {4097, 8, 262208}, {1024, 33, 270336}};
    for (const auto& shape : cases) {
        SCOPED_TRACE(shape.tokens);
        size_t bytes = kTopkShadowBytes;
        std::string err;
        EXPECT_FALSE(
            validateTopkShadowShape(shape.tokens, shape.topk, bytes, &err));
        EXPECT_EQ(bytes, 0u);
        EXPECT_NE(err.find("num_tokens=" + std::to_string(shape.tokens)),
                  std::string::npos);
        EXPECT_NE(err.find("num_topk=" + std::to_string(shape.topk)),
                  std::string::npos);
        EXPECT_NE(err.find("bytes=" + std::to_string(shape.bytes)),
                  std::string::npos);
        EXPECT_NE(err.find("kTopkShadowMaxTokens=1024"), std::string::npos);
        EXPECT_NE(err.find("kTopkShadowMaxTopk=32"), std::string::npos);
        EXPECT_NE(err.find("kTopkShadowBytes=262144"), std::string::npos);
    }
}

TEST(TopkShadowTest, RejectsInvalidDimensions) {
    const int shapes[][2] = {
        {-1, 8}, {8, 0}, {8, -1}, {INT32_MAX, 32}, {INT32_MAX, INT32_MAX}};
    for (const auto& shape : shapes) {
        SCOPED_TRACE(shape[0]);
        SCOPED_TRACE(shape[1]);
        size_t bytes = kTopkShadowBytes;
        EXPECT_FALSE(validateTopkShadowShape(shape[0], shape[1], bytes));
        EXPECT_EQ(bytes, 0u);
    }
}

constexpr int kCapacityExperts = 288;
constexpr size_t kCounterBytes = 2 * kCapacityExperts * sizeof(int);
constexpr size_t kPoolBytes = 8 * kTopkShadowBytes;

TEST(TopkShadowTest, PlacesAllEightSlotsAfterExpertCounters) {
    constexpr size_t workspace_bytes = kCounterBytes + kPoolBytes;
    size_t offset = 0;
    for (int slot = 0; slot < 8; ++slot) {
        ASSERT_TRUE(computeTopkShadowOffset(slot, kCapacityExperts,
                                            workspace_bytes, offset));
        EXPECT_EQ(offset, kCounterBytes + slot * kTopkShadowBytes);
    }
    EXPECT_EQ(offset + kTopkShadowBytes, workspace_bytes);
}

TEST(TopkShadowTest, RejectsInvalidSlotOrWorkspace) {
    constexpr size_t workspace_bytes = 32 * 1024 * 1024;
    size_t offset = 0;
    EXPECT_FALSE(
        computeTopkShadowOffset(-1, kCapacityExperts, workspace_bytes, offset));
    std::string err;
    EXPECT_FALSE(computeTopkShadowOffset(8, kCapacityExperts, workspace_bytes,
                                         offset, &err));
    EXPECT_NE(err.find("shadow_slot=8"), std::string::npos);
    EXPECT_FALSE(computeTopkShadowOffset(0, 0, workspace_bytes, offset));
    EXPECT_FALSE(computeTopkShadowOffset(0, -1, workspace_bytes, offset));
    EXPECT_FALSE(
        computeTopkShadowOffset(0, INT32_MAX, workspace_bytes, offset));
    EXPECT_FALSE(
        computeTopkShadowOffset(0, kCapacityExperts, kPoolBytes - 1, offset));
    EXPECT_FALSE(computeTopkShadowOffset(
        0, kCapacityExperts, kCounterBytes + kPoolBytes - 1, offset));
}

}  // namespace
}  // namespace mooncake
