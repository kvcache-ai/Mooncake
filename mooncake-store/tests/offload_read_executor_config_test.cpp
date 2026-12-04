// Copyright 2026 KVCache.AI
// Licensed under the Apache License, Version 2.0.
#include <gtest/gtest.h>

#include <string>

#include "offload_read_executor_config.h"

namespace mooncake::detail {

TEST(OffloadReadExecutorConfig, ClampsDefaultToHardwareConcurrencyIn8To32) {
    EXPECT_EQ(DefaultOffloadReadIoThreads(0), 8u);
    EXPECT_EQ(DefaultOffloadReadIoThreads(4), 8u);
    EXPECT_EQ(DefaultOffloadReadIoThreads(8), 8u);
    EXPECT_EQ(DefaultOffloadReadIoThreads(16), 16u);
    EXPECT_EQ(DefaultOffloadReadIoThreads(32), 32u);
    EXPECT_EQ(DefaultOffloadReadIoThreads(128), 32u);

    const uint32_t expected_default = DefaultOffloadReadIoThreads();
    EXPECT_GE(expected_default, kMinDefaultOffloadReadIoThreads);
    EXPECT_LE(expected_default, kMaxDefaultOffloadReadIoThreads);
    EXPECT_EQ(ParseOffloadReadIoThreads(nullptr).value(), expected_default);
    EXPECT_EQ(ParseOffloadReadIoThreads("").value(), expected_default);
    EXPECT_EQ(ParseOffloadReadIoThreads(nullptr, 16u).value(), 16u);
    EXPECT_EQ(ParseOffloadReadIoThreads("", 16u).value(), 16u);
}

TEST(OffloadReadExecutorConfig, AcceptsExplicitThreadCounts) {
    for (uint32_t count : {1u, 8u, 16u, 32u, 64u, 96u, 128u}) {
        const auto parsed =
            ParseOffloadReadIoThreads(std::to_string(count).c_str());
        ASSERT_TRUE(parsed.has_value());
        EXPECT_EQ(*parsed, count);
    }
}

TEST(OffloadReadExecutorConfig, PreservesWhitespaceAndPlusParsing) {
    EXPECT_EQ(ParseOffloadReadIoThreads(" +32 \t").value(), 32u);
    EXPECT_EQ(ParseOffloadReadIoThreads(" 64 ").value(), 64u);
}

TEST(OffloadReadExecutorConfig, RejectsInvalidValuesAndFallsBackToDefault) {
    const uint32_t expected_default = DefaultOffloadReadIoThreads();
    for (const char* value : {"0", "-1", "129", "abc", "1.5", "64threads", " ",
                              "+", "++64", "+-64", "4294967296"}) {
        const auto parsed = ParseOffloadReadIoThreads(value);
        EXPECT_FALSE(parsed.has_value()) << value;
        EXPECT_EQ(parsed.value_or(expected_default), expected_default) << value;
    }
}

}  // namespace mooncake::detail
