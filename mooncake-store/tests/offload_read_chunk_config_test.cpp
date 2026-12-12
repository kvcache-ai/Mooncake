#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cstdlib>
#include <optional>
#include <string>
#include <utility>

#include "config/offload_read_chunk_config.h"

namespace mooncake {
namespace {

constexpr const char* kChunkBytes = "MOONCAKE_OFFLOAD_READ_CHUNK_BYTES";
constexpr const char* kConcurrency = "MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY";
constexpr const char* kPool = "MOONCAKE_OFFLOAD_READ_POOL";
constexpr const char* kOverlapDram = "MOONCAKE_OFFLOAD_READ_OVERLAP_DRAM";
constexpr const char* kRetries = "MOONCAKE_OFFLOAD_READ_CHUNK_RETRIES";

class OffloadReadChunkConfigTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("OffloadReadChunkConfigTest");
        FLAGS_logtostderr = 1;
        for (auto& [name, original] : originals_) {
            if (const char* value = std::getenv(name)) original = value;
            ASSERT_EQ(unsetenv(name), 0);
        }
    }

    void TearDown() override {
        for (const auto& [name, original] : originals_) {
            if (original) {
                EXPECT_EQ(setenv(name, original->c_str(), 1), 0);
            } else {
                EXPECT_EQ(unsetenv(name), 0);
            }
        }
        google::ShutdownGoogleLogging();
    }

   private:
    std::pair<const char*, std::optional<std::string>> originals_[5] = {
        {kChunkBytes, std::nullopt},
        {kConcurrency, std::nullopt},
        {kPool, std::nullopt},
        {kOverlapDram, std::nullopt},
        {kRetries, std::nullopt}};
};

// Chunking is off by default: each owner's keys go in one RPC, as before.
TEST_F(OffloadReadChunkConfigTest, DefaultsSilentlyForUnsetAndEmpty) {
    testing::internal::CaptureStderr();
    auto config = OffloadReadChunkConfig::FromEnvironment();
    EXPECT_EQ(config.chunk_bytes, 0u);
    EXPECT_EQ(config.chunk_concurrency, 4u);
    EXPECT_TRUE(testing::internal::GetCapturedStderr().empty());

    ASSERT_EQ(setenv(kChunkBytes, "", 1), 0);
    ASSERT_EQ(setenv(kConcurrency, "", 1), 0);
    testing::internal::CaptureStderr();
    config = OffloadReadChunkConfig::FromEnvironment();
    EXPECT_EQ(config.chunk_bytes, 0u);
    EXPECT_EQ(config.chunk_concurrency, 4u);
    EXPECT_TRUE(testing::internal::GetCapturedStderr().empty());
}

TEST_F(OffloadReadChunkConfigTest, ParsesValues) {
    ASSERT_EQ(setenv(kChunkBytes, "67108864", 1), 0);
    ASSERT_EQ(setenv(kConcurrency, " 8 ", 1), 0);
    testing::internal::CaptureStderr();
    auto config = OffloadReadChunkConfig::FromEnvironment();
    EXPECT_EQ(config.chunk_bytes, 64ULL << 20);
    EXPECT_EQ(config.chunk_concurrency, 8u);
    EXPECT_TRUE(testing::internal::GetCapturedStderr().empty());

    // 0 keeps chunking off; one chunk in flight reads chunks serially; 64 is
    // the largest concurrency taken as is.
    ASSERT_EQ(setenv(kChunkBytes, "0", 1), 0);
    ASSERT_EQ(setenv(kConcurrency, "1", 1), 0);
    config = OffloadReadChunkConfig::FromEnvironment();
    EXPECT_EQ(config.chunk_bytes, 0u);
    EXPECT_EQ(config.chunk_concurrency, 1u);
    ASSERT_EQ(setenv(kConcurrency, "64", 1), 0);
    testing::internal::CaptureStderr();
    EXPECT_EQ(OffloadReadChunkConfig::FromEnvironment().chunk_concurrency, 64u);
    EXPECT_TRUE(testing::internal::GetCapturedStderr().empty());
}

TEST_F(OffloadReadChunkConfigTest, ConcurrencyOutOfRangeWarnsAndClamps) {
    for (const auto& [value, expected] :
         {std::pair<const char*, size_t>{"0", 1},
          std::pair<const char*, size_t>{"65", 64},
          std::pair<const char*, size_t>{"100000", 64}}) {
        SCOPED_TRACE(value);
        ASSERT_EQ(setenv(kConcurrency, value, 1), 0);
        testing::internal::CaptureStderr();
        EXPECT_EQ(OffloadReadChunkConfig::FromEnvironment().chunk_concurrency,
                  expected);
        EXPECT_NE(
            testing::internal::GetCapturedStderr().find(
                std::string("MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY=") +
                value + " is outside 1..64, using " + std::to_string(expected)),
            std::string::npos);
    }
}

TEST_F(OffloadReadChunkConfigTest, InvalidValuesWarnAndFallBack) {
    for (const char* value : {"-1", "abc", "64MiB", "18446744073709551616"}) {
        SCOPED_TRACE(value);
        ASSERT_EQ(setenv(kChunkBytes, value, 1), 0);
        testing::internal::CaptureStderr();
        EXPECT_EQ(OffloadReadChunkConfig::FromEnvironment().chunk_bytes, 0u);
        EXPECT_NE(testing::internal::GetCapturedStderr().find(
                      std::string("Invalid value for "
                                  "MOONCAKE_OFFLOAD_READ_CHUNK_BYTES: ") +
                      value),
                  std::string::npos);
    }
    for (const char* value : {"-2", "x", "4 threads"}) {
        SCOPED_TRACE(value);
        ASSERT_EQ(setenv(kConcurrency, value, 1), 0);
        testing::internal::CaptureStderr();
        EXPECT_EQ(OffloadReadChunkConfig::FromEnvironment().chunk_concurrency,
                  4u);
        EXPECT_NE(testing::internal::GetCapturedStderr().find(
                      std::string("Invalid value for "
                                  "MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY: ") +
                      value),
                  std::string::npos);
    }
}

// The pool is off by default. Its settings default to overlapping the DRAM
// BatchGet and one chunk re-read per call; they apply only with the pool.
TEST_F(OffloadReadChunkConfigTest, PoolDefaultsSilentlyForUnsetAndEmpty) {
    testing::internal::CaptureStderr();
    auto config = OffloadReadChunkConfig::FromEnvironment();
    EXPECT_FALSE(config.pool);
    EXPECT_TRUE(config.overlap_dram);
    EXPECT_EQ(config.chunk_retries, 1u);
    EXPECT_TRUE(testing::internal::GetCapturedStderr().empty());

    for (const char* name : {kPool, kOverlapDram, kRetries}) {
        ASSERT_EQ(setenv(name, "", 1), 0);
    }
    testing::internal::CaptureStderr();
    config = OffloadReadChunkConfig::FromEnvironment();
    EXPECT_FALSE(config.pool);
    EXPECT_TRUE(config.overlap_dram);
    EXPECT_EQ(config.chunk_retries, 1u);
    EXPECT_TRUE(testing::internal::GetCapturedStderr().empty());
}

TEST_F(OffloadReadChunkConfigTest, ParsesPoolValues) {
    for (const auto& [value, expected] :
         {std::pair<const char*, bool>{"1", true},
          std::pair<const char*, bool>{"true", true},
          std::pair<const char*, bool>{" on ", true},
          std::pair<const char*, bool>{"yes", true},
          std::pair<const char*, bool>{"0", false},
          std::pair<const char*, bool>{"FALSE", false},
          std::pair<const char*, bool>{"off", false}}) {
        SCOPED_TRACE(value);
        ASSERT_EQ(setenv(kPool, value, 1), 0);
        ASSERT_EQ(setenv(kOverlapDram, value, 1), 0);
        testing::internal::CaptureStderr();
        const auto config = OffloadReadChunkConfig::FromEnvironment();
        EXPECT_EQ(config.pool, expected);
        EXPECT_EQ(config.overlap_dram, expected);
        EXPECT_TRUE(testing::internal::GetCapturedStderr().empty());
    }
    for (const auto& [value, expected] :
         {std::pair<const char*, size_t>{"0", 0},
          std::pair<const char*, size_t>{" 2 ", 2},
          std::pair<const char*, size_t>{"3", 3}}) {
        SCOPED_TRACE(value);
        ASSERT_EQ(setenv(kRetries, value, 1), 0);
        testing::internal::CaptureStderr();
        EXPECT_EQ(OffloadReadChunkConfig::FromEnvironment().chunk_retries,
                  expected);
        EXPECT_TRUE(testing::internal::GetCapturedStderr().empty());
    }
}

TEST_F(OffloadReadChunkConfigTest, RetriesAboveTheMaximumWarnAndClamp) {
    for (const char* value : {"4", "100"}) {
        SCOPED_TRACE(value);
        ASSERT_EQ(setenv(kRetries, value, 1), 0);
        testing::internal::CaptureStderr();
        EXPECT_EQ(OffloadReadChunkConfig::FromEnvironment().chunk_retries, 3u);
        EXPECT_NE(testing::internal::GetCapturedStderr().find(
                      std::string("MOONCAKE_OFFLOAD_READ_CHUNK_RETRIES=") +
                      value + " is outside 0..3, using 3"),
                  std::string::npos);
    }
}

TEST_F(OffloadReadChunkConfigTest, InvalidPoolValuesWarnAndFallBack) {
    for (const char* value : {"maybe", "2", "enabled!"}) {
        SCOPED_TRACE(value);
        ASSERT_EQ(setenv(kPool, value, 1), 0);
        ASSERT_EQ(setenv(kOverlapDram, value, 1), 0);
        testing::internal::CaptureStderr();
        const auto config = OffloadReadChunkConfig::FromEnvironment();
        EXPECT_FALSE(config.pool);
        EXPECT_TRUE(config.overlap_dram);
        const std::string log = testing::internal::GetCapturedStderr();
        EXPECT_NE(log.find(std::string("Invalid value for "
                                       "MOONCAKE_OFFLOAD_READ_POOL: ") +
                           value + ", using default 0"),
                  std::string::npos)
            << log;
        EXPECT_NE(log.find(std::string("Invalid value for "
                                       "MOONCAKE_OFFLOAD_READ_OVERLAP_DRAM: ") +
                           value + ", using default 1"),
                  std::string::npos)
            << log;
    }
    for (const char* value : {"-1", "x", "1.5"}) {
        SCOPED_TRACE(value);
        ASSERT_EQ(setenv(kRetries, value, 1), 0);
        testing::internal::CaptureStderr();
        EXPECT_EQ(OffloadReadChunkConfig::FromEnvironment().chunk_retries, 1u);
        EXPECT_NE(testing::internal::GetCapturedStderr().find(
                      std::string("Invalid value for "
                                  "MOONCAKE_OFFLOAD_READ_CHUNK_RETRIES: ") +
                      value + ", using default 1"),
                  std::string::npos);
    }
}

}  // namespace
}  // namespace mooncake
