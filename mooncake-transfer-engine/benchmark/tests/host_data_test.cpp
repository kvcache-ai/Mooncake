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

#include "utils.h"

#include <algorithm>
#include <cstdint>
#include <random>
#include <vector>

#include <gtest/gtest.h>

namespace mooncake {
namespace tent {
namespace {

class HostDataTest : public testing::Test {
   protected:
    void SetUp() override {
        saved_transport_ = XferBenchConfig::xport_type;
        saved_check_ = XferBenchConfig::check_consistency;
    }

    void TearDown() override {
        XferBenchConfig::xport_type = saved_transport_;
        XferBenchConfig::check_consistency = saved_check_;
    }

    std::string saved_transport_;
    bool saved_check_ = false;
};

TEST_F(HostDataTest, ConstantPatternAndBufferBounds) {
    constexpr uint8_t kSeed = 37;
    for (const char* transport : {"tcp", "hp_tcp"}) {
        XferBenchConfig::xport_type = transport;
        for (bool check : {false, true}) {
            if (check && XferBenchConfig::xport_type == "hp_tcp") continue;
            XferBenchConfig::check_consistency = check;
            std::vector<uint8_t> data(19, 0xa5);
            fillData(data.data() + 1, 17, kSeed);
            EXPECT_EQ(data.front(), 0xa5);
            EXPECT_EQ(data.back(), 0xa5);
            EXPECT_TRUE(std::all_of(data.begin() + 1, data.end() - 1,
                                    [](uint8_t v) { return v == kSeed; }));
            verifyData(data.data() + 1, 17, kSeed);
        }
    }
}

TEST_F(HostDataTest, HpTcpConsistencyUsesDeterministicPattern) {
    XferBenchConfig::xport_type = "hp_tcp";
    XferBenchConfig::check_consistency = true;
    constexpr uint8_t kSeed = 37;
    std::vector<uint8_t> first(257), second(257), expected(257);
    std::mt19937 rng(kSeed);
    for (auto& byte : expected) {
        byte = static_cast<uint8_t>(rng());
    }

    fillData(first.data(), first.size(), kSeed);
    fillData(second.data(), second.size(), kSeed);
    EXPECT_EQ(first, expected);
    EXPECT_EQ(second, first);
    verifyData(first.data(), first.size(), kSeed);
}

TEST_F(HostDataTest, GeneratedSeedCanBeUsedForVerification) {
    XferBenchConfig::check_consistency = true;
    for (const char* transport : {"tcp", "hp_tcp"}) {
        XferBenchConfig::xport_type = transport;
        std::vector<uint8_t> data(257);
        const uint8_t seed = fillData(data.data(), data.size());
        verifyData(data.data(), data.size(), seed);
    }
}

using HostDataDeathTest = HostDataTest;

TEST_F(HostDataDeathTest, RejectsCorruptionInBothPatterns) {
    XferBenchConfig::check_consistency = true;
    for (const char* transport : {"tcp", "hp_tcp"}) {
        XferBenchConfig::xport_type = transport;
        std::vector<uint8_t> data(257);
        fillData(data.data(), data.size(), 37);
        data[128] ^= 1;
        EXPECT_DEATH(verifyData(data.data(), data.size(), 37),
                     "Inconsistent data detected");
    }
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
