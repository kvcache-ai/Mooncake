#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cstdlib>
#include <limits>
#include <optional>
#include <string>
#include <vector>

#include "config/multi_buffer_chunk_config.h"

namespace mooncake {
namespace {

constexpr const char* kEnvVar = "MC_STORE_MULTI_BUFFER_MAX_SLICES";

class MultiBufferChunkConfigTest : public ::testing::Test {
   protected:
    void SetUp() override {
        if (const char* value = std::getenv(kEnvVar)) {
            original_ = value;
        }
        google::InitGoogleLogging("MultiBufferChunkConfigTest");
        original_logtostderr_ = FLAGS_logtostderr;
        FLAGS_logtostderr = true;
        ASSERT_EQ(unsetenv(kEnvVar), 0);
    }

    void TearDown() override {
        if (original_.has_value()) {
            EXPECT_EQ(setenv(kEnvVar, original_->c_str(), 1), 0);
        } else {
            EXPECT_EQ(unsetenv(kEnvVar), 0);
        }
        FLAGS_logtostderr = original_logtostderr_;
        google::ShutdownGoogleLogging();
    }

   private:
    std::optional<std::string> original_;
    bool original_logtostderr_ = false;
};

TEST_F(MultiBufferChunkConfigTest, UnsetUsesDefaultSilently) {
    testing::internal::CaptureStderr();
    const auto config = MultiBufferChunkConfig::FromEnvironment();
    const auto stderr_output = testing::internal::GetCapturedStderr();

    EXPECT_EQ(config.max_slices, MultiBufferChunkConfig::kDefaultMaxSlices);
    EXPECT_EQ(config.max_slices, 32768u);
    EXPECT_TRUE(stderr_output.empty()) << stderr_output;
}

TEST_F(MultiBufferChunkConfigTest, ParsesZeroAndValidPositiveValues) {
    struct Case {
        std::string raw;
        size_t expected;
    };
    const std::vector<Case> cases = {
        {"0", 0},
        {"1", 1},
        {"4096", 4096},
        {"32768", 32768},
        {"65536", 65536},
        {std::to_string(std::numeric_limits<size_t>::max()),
         std::numeric_limits<size_t>::max()},
    };

    for (const auto& test_case : cases) {
        SCOPED_TRACE(test_case.raw);
        ASSERT_EQ(setenv(kEnvVar, test_case.raw.c_str(), 1), 0);
        testing::internal::CaptureStderr();
        const auto config = MultiBufferChunkConfig::FromEnvironment();
        const auto stderr_output = testing::internal::GetCapturedStderr();

        EXPECT_EQ(config.max_slices, test_case.expected);
        EXPECT_TRUE(stderr_output.empty()) << stderr_output;
    }
}

TEST_F(MultiBufferChunkConfigTest, InvalidValuesWarnAndFallBackToDefault) {
    const char* invalid_values[] = {
        "",
        " -1",
        "-1",
        "+10",
        " 10",
        "10 ",
        "\t16\n",
        "abc",
        "32k",
        "999999999999999999999999999999",
    };

    for (const char* value : invalid_values) {
        SCOPED_TRACE(value);
        ASSERT_EQ(setenv(kEnvVar, value, 1), 0);
        testing::internal::CaptureStderr();
        const auto config = MultiBufferChunkConfig::FromEnvironment();
        const auto stderr_output = testing::internal::GetCapturedStderr();

        EXPECT_EQ(config.max_slices, MultiBufferChunkConfig::kDefaultMaxSlices);
        EXPECT_NE(
            stderr_output.find(
                std::string(
                    "Invalid value for MC_STORE_MULTI_BUFFER_MAX_SLICES: '") +
                value + "'"),
            std::string::npos)
            << stderr_output;
    }
}

TEST_F(MultiBufferChunkConfigTest, ReadsCurrentEnvironmentEachCall) {
    ASSERT_EQ(setenv(kEnvVar, "0", 1), 0);
    EXPECT_EQ(MultiBufferChunkConfig::FromEnvironment().max_slices, 0u);

    ASSERT_EQ(setenv(kEnvVar, "8192", 1), 0);
    EXPECT_EQ(MultiBufferChunkConfig::FromEnvironment().max_slices, 8192u);

    ASSERT_EQ(unsetenv(kEnvVar), 0);
    EXPECT_EQ(MultiBufferChunkConfig::FromEnvironment().max_slices,
              MultiBufferChunkConfig::kDefaultMaxSlices);
}

TEST(PlanMultiBufferChunksTest, EmptyInputReturnsEmptyPlan) {
    EXPECT_TRUE(PlanMultiBufferChunks({}, 32768).empty());
    EXPECT_TRUE(PlanMultiBufferChunks({}, 0).empty());
}

TEST(PlanMultiBufferChunksTest, ZeroBudgetDisablesChunking) {
    const std::vector<size_t> slices(2048, 57);
    const auto chunks = PlanMultiBufferChunks(slices, 0);
    ASSERT_EQ(chunks.size(), 1u);
    EXPECT_EQ(chunks[0], (MultiBufferChunkRange{0, 2048}));
}

TEST(PlanMultiBufferChunksTest, SingleChunkFastPathWhenWithinBudget) {
    const std::vector<size_t> slices(500, 57);  // 28,500 <= 32,768
    const auto chunks = PlanMultiBufferChunks(slices, 32768);
    ASSERT_EQ(chunks.size(), 1u);
    EXPECT_EQ(chunks[0], (MultiBufferChunkRange{0, 500}));
}

TEST(PlanMultiBufferChunksTest, ExactBoundaryEqualityStaysInSingleChunk) {
    EXPECT_EQ(PlanMultiBufferChunks({10, 20, 30}, 60),
              (std::vector<MultiBufferChunkRange>{{0, 3}}));
    EXPECT_EQ(PlanMultiBufferChunks({60, 0}, 60),
              (std::vector<MultiBufferChunkRange>{{0, 2}}));
    EXPECT_EQ(PlanMultiBufferChunks({60, 1}, 60),
              (std::vector<MultiBufferChunkRange>{{0, 1}, {1, 2}}));
}

TEST(PlanMultiBufferChunksTest, Splits2048KeysBy57LayersAtDefaultBudget) {
    const std::vector<size_t> slices(2048, 57);
    const auto chunks = PlanMultiBufferChunks(
        slices, MultiBufferChunkConfig::kDefaultMaxSlices);

    const std::vector<MultiBufferChunkRange> expected = {
        {0, 574},
        {574, 1148},
        {1148, 1722},
        {1722, 2048},
    };
    EXPECT_EQ(chunks, expected);

    size_t total_keys = 0;
    for (const auto& chunk : chunks) {
        ASSERT_LT(chunk.begin, chunk.end);
        size_t chunk_slices = 0;
        for (size_t i = chunk.begin; i < chunk.end; ++i) {
            chunk_slices += slices[i];
        }
        EXPECT_LE(chunk_slices, MultiBufferChunkConfig::kDefaultMaxSlices);
        total_keys += (chunk.end - chunk.begin);
    }
    EXPECT_EQ(total_keys, 2048u);
}

TEST(PlanMultiBufferChunksTest, OversizedSingleKeyRemainsAtomic) {
    EXPECT_EQ(PlanMultiBufferChunks({10, 50000, 10}, 32768),
              (std::vector<MultiBufferChunkRange>{{0, 1}, {1, 2}, {2, 3}}));
    EXPECT_EQ(PlanMultiBufferChunks({50000, 40000}, 32768),
              (std::vector<MultiBufferChunkRange>{{0, 1}, {1, 2}}));
}

TEST(PlanMultiBufferChunksTest, HandlesZeroSliceKeysCleanly) {
    EXPECT_EQ(PlanMultiBufferChunks({0, 0, 100, 0}, 100),
              (std::vector<MultiBufferChunkRange>{{0, 4}}));
    EXPECT_EQ(PlanMultiBufferChunks({0, 0, 100, 0}, 50),
              (std::vector<MultiBufferChunkRange>{{0, 2}, {2, 3}, {3, 4}}));
    EXPECT_EQ(PlanMultiBufferChunks({0, 0, 0}, 10),
              (std::vector<MultiBufferChunkRange>{{0, 3}}));
}

TEST(PlanMultiBufferChunksTest, OverflowSafeNearSizeMax) {
    constexpr size_t kMax = std::numeric_limits<size_t>::max();
    EXPECT_EQ(PlanMultiBufferChunks({kMax, kMax}, kMax),
              (std::vector<MultiBufferChunkRange>{{0, 1}, {1, 2}}));
    EXPECT_EQ(PlanMultiBufferChunks({kMax, 1}, 32768),
              (std::vector<MultiBufferChunkRange>{{0, 1}, {1, 2}}));
    EXPECT_EQ(PlanMultiBufferChunks({kMax - 5, 10}, kMax),
              (std::vector<MultiBufferChunkRange>{{0, 1}, {1, 2}}));
    EXPECT_EQ(PlanMultiBufferChunks({kMax - 5, 5}, kMax),
              (std::vector<MultiBufferChunkRange>{{0, 2}}));
}

}  // namespace
}  // namespace mooncake
