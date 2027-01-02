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

#include "common.h"
#include "bench_config.h"
#include "utils.h"

#include <gtest/gtest.h>

#include <cstring>
#include <functional>
#include <numeric>
#include <sstream>

namespace mooncake::tent {
namespace {

constexpr uint64_t kBlock = 4096;

AddressLayout build(const std::string& spec, uint64_t batch = 64) {
    AddressLayout layout;
    std::string error;
    EXPECT_TRUE(buildAddressLayout(spec, kBlock, batch, &layout, &error))
        << spec << ": " << error;
    return layout;
}

TEST(WriteLayoutTest, SeparatesPayloadAndSpansWithoutReordering) {
    std::istringstream input("32, 0, 96\r\n0,4032,32\n128,96,7");
    std::string error;
    WriteLayout layout;
    ASSERT_TRUE(parseWriteLayout(input, &layout, &error)) << error;
    ASSERT_EQ(layout.ranges.size(), 3u);
    EXPECT_EQ(layout.source_span, 135u);
    EXPECT_EQ(layout.target_span, 4064u);
    EXPECT_EQ(layout.payload_bytes, 135u);
    const BatchLayout batch{nullptr, layout.ranges.data()};
    EXPECT_EQ(batch.at(0, 0).source_offset, 32u);
    EXPECT_EQ(batch.at(1, 0).target_offset, 4032u);
    EXPECT_EQ(batch.at(2, 0).length, 7u);
}

TEST(WriteLayoutTest, RejectsMalformedOverlappingAndOverflowingRanges) {
    for (const char* bad :
         {"", "\n", "0,0", "0,0,1,2", "0,0,0", "0,0,1.5", "-1,0,1", "0,,1",
          "0,0,1\n1,2,3garbage", "0,0,1\n\n", "0,0,1\n0,1,1", "0,3,4\n4,2,2",
          "18446744073709551615,0,1", "0,18446744073709551615,1",
          "0,0,18446744073709551616", "0,0,18446744073709551615\n0,0,1"}) {
        std::istringstream input(bad);
        std::string error;
        WriteLayout layout;
        EXPECT_FALSE(parseWriteLayout(input, &layout, &error)) << bad;
        EXPECT_FALSE(error.empty()) << bad;
        EXPECT_TRUE(layout.ranges.empty());
    }
}

TEST(WriteLayoutTest, RejectsIncompatibleFlagsBeforeOpeningFile) {
    using Flags = XferBenchConfig;
    const std::vector<std::function<void()>> cases = {
        [] { Flags::target_seg_name.clear(); },
        [] { Flags::target_seg_name = "a,b"; },
        [] { Flags::op_type = "read"; },
        [] { Flags::max_num_threads = 2; },
        [] { Flags::target_access = "random"; },
        [] { Flags::cold_path = true; },
        [] { Flags::addr_layout = "contiguous"; },
        [] { Flags::result_output_jsonl = "out"; },
        [] { Flags::split_output_jsonl = "out"; },
        [] {
            Flags::check_consistency = true;
            Flags::seg_type = "VRAM";
        }};
    for (const auto& apply : cases) {
        Flags::loadFromFlags();
        Flags::write_layout = "missing.csv";
        Flags::target_seg_name = "target";
        Flags::op_type = "write";
        apply();
        BenchConfig config;
        std::string error;
        EXPECT_FALSE(validateConfig(&config, &error));
        EXPECT_NE(error.find("--write_layout"), std::string::npos) << error;
        EXPECT_EQ(error.find("Cannot open"), std::string::npos) << error;
    }
    Flags::loadFromFlags();
}

TEST(BenchConfigTest, ContiguousDefaultAndSingleRun) {
    for (const char* spec : {"", "contiguous", "uniform:1", "random:1"}) {
        const auto layout = build(spec);
        EXPECT_FALSE(layout.isDiscrete()) << spec;
        EXPECT_EQ(layout.offsetData(), nullptr) << spec;
        EXPECT_EQ(layout.span_bytes, 64 * kBlock);
        EXPECT_EQ(layout.run_lengths, std::vector<uint64_t>{64});
    }
}

TEST(BenchConfigTest, UniformSkewedAndExplicitRuns) {
    const auto uniform = build("uniform:8");
    EXPECT_EQ(uniform.run_lengths, std::vector<uint64_t>(8, 8));
    EXPECT_EQ(uniform.offsets[7], 7 * kBlock);
    EXPECT_EQ(uniform.offsets[8], 9 * kBlock);
    EXPECT_EQ(uniform.offsets[63], 70 * kBlock);
    EXPECT_EQ(uniform.span_bytes, 71 * kBlock);

    EXPECT_EQ(build("uniform:3").run_lengths,
              (std::vector<uint64_t>{22, 21, 21}));
    EXPECT_EQ(build("skewed:8").run_lengths,
              (std::vector<uint64_t>{57, 1, 1, 1, 1, 1, 1, 1}));
    EXPECT_EQ(build("40, 12,4,2,2,2,1,1").run_lengths,
              (std::vector<uint64_t>{40, 12, 4, 2, 2, 2, 1, 1}));

    const auto discrete = build("uniform:64");
    EXPECT_EQ(discrete.span_bytes, 127 * kBlock);
    EXPECT_EQ(discrete.offsets[63], 126 * kBlock);
}

TEST(BenchConfigTest, RandomIsDeterministicPerSeed) {
    const auto first = build("random:8:42").run_lengths;
    EXPECT_EQ(first, build("random:8:42").run_lengths);
    ASSERT_EQ(first.size(), 8u);
    EXPECT_EQ(std::accumulate(first.begin(), first.end(), uint64_t{0}), 64u);
    for (uint64_t len : first) EXPECT_GE(len, 1u);
    EXPECT_NE(first, build("random:8:43").run_lengths);
    EXPECT_EQ(build("random:8").run_lengths, build("random:8:0").run_lengths);
}

TEST(BenchConfigTest, RejectsInvalidSpecs) {
    for (const char* bad :
         {"64", "uniform:0", "uniform:65", "uniform:8:1", "zigzag:8",
          "random:8:abc", "1,,2", "1,2,", ",64", "0,64", "32,31", "32,33"}) {
        AddressLayout layout;
        std::string error;
        EXPECT_FALSE(buildAddressLayout(bad, kBlock, 64, &layout, &error))
            << bad;
        EXPECT_FALSE(error.empty()) << bad;
    }
    AddressLayout layout;
    std::string error;
    EXPECT_FALSE(buildAddressLayout("uniform:8", uint64_t{1} << 60, 64, &layout,
                                    &error));
}

TEST(BenchConfigTest, ReadVerifyChecksSingleByteAndUnalignedRuns) {
    constexpr uint8_t kSeed = 0xFE;
    std::vector<uint8_t> data(35, kSeed);
    auto* run = data.data() + 1;
    verifyData(run, 0, kSeed);
    verifyData(run, 1, kSeed);
    EXPECT_DEATH_IF_SUPPORTED(verifyData(run, 1, 0),
                              "Inconsistent data detected");
    verifyData(run, 33, kSeed);
    run[16] ^= 1;
    EXPECT_DEATH_IF_SUPPORTED(verifyData(run, 33, kSeed),
                              "Inconsistent data detected");
}

TEST(BenchConfigTest, HpTcpDiscreteGapConsistency) {
    const auto saved_transport = XferBenchConfig::xport_type;
    const bool saved_check = XferBenchConfig::check_consistency;
    XferBenchConfig::xport_type = "hp_tcp";
    XferBenchConfig::check_consistency = true;

    const auto layout = build("uniform:4", 16);
    std::vector<uint8_t> buf(layout.span_bytes, 0);
    const auto base = reinterpret_cast<uint64_t>(buf.data());
    constexpr uint8_t kPattern = 0x5A;
    constexpr uint8_t kGapSeed = static_cast<uint8_t>(kPattern ^ 0xFF);

    fillOrVerifyLayoutGaps(base, kBlock, layout, kGapSeed, false);
    fillOrVerifyLayoutRuns(base, kBlock, layout, kPattern, false);
    fillOrVerifyLayoutRuns(base, kBlock, layout, kPattern, true);
    fillOrVerifyLayoutGaps(base, kBlock, layout, kGapSeed, true);

    std::vector<uint8_t> whole_span(layout.span_bytes, 0);
    fillData(whole_span.data(), whole_span.size(), kGapSeed);
    const uint64_t first_gap = layout.offsets[3] + kBlock;
    EXPECT_NE(std::memcmp(buf.data() + first_gap, whole_span.data() + first_gap,
                          kBlock),
              0);

    XferBenchConfig::xport_type = saved_transport;
    XferBenchConfig::check_consistency = saved_check;
}

TEST(BenchConfigTest, ColdPathChecksOnlyInitiatorFlags) {
    XferBenchConfig::loadFromFlags();
    XferBenchConfig::cold_path = true;
    XferBenchConfig::check_consistency = true;
    BenchConfig config;
    std::string error;
    EXPECT_TRUE(validateConfig(&config, &error)) << error;
    XferBenchConfig::target_seg_name = "target";
    EXPECT_FALSE(validateConfig(&config, &error));
    EXPECT_NE(error.find("--cold_path"), std::string::npos) << error;
    XferBenchConfig::loadFromFlags();
}

TEST(BenchConfigTest, ColdPathRejectsUnsupportedInitiatorFlags) {
    const std::vector<std::pair<std::function<void()>, std::string>> cases = {
        {[] { XferBenchConfig::op_type = "mix"; }, "--cold_path"},
        {[] { XferBenchConfig::check_consistency = true; }, "--cold_path"},
        {[] { XferBenchConfig::target_access = "random"; }, "--cold_path"},
        {[] {
             XferBenchConfig::qos_classes_json =
                 R"([{"name":"a","threads":1,"slo_us":100,"weight":1}])";
         },
         "--cold_path"},
        {[] { XferBenchConfig::deadline_us = 100; }, "--cold_path"},
        {[] { XferBenchConfig::request_interval_us = 100; }, "--cold_path"},
        {[] { XferBenchConfig::tent_intent_type = "migration"; },
         "--cold_path"},
        {[] { XferBenchConfig::deadline_tight_threads = 1; }, "--cold_path"},
        {[] { XferBenchConfig::result_output_jsonl = "out.jsonl"; },
         "--cold_path"},
        {[] { XferBenchConfig::qos_output_jsonl = "qos.jsonl"; },
         "--cold_path"},
        {[] { XferBenchConfig::duration = 0; }, "--duration"},
        {[] { XferBenchConfig::cold_connected_targets = -1; },
         "--cold_connected_targets"},
        {[] { XferBenchConfig::cold_connected_targets = 1; },
         "--cold_connected_targets"},
        {[] { XferBenchConfig::cold_start_at_ms = 1766620800000000000; },
         "--cold_start_at_ms"},
    };
    for (const auto& [apply, expected] : cases) {
        XferBenchConfig::loadFromFlags();
        XferBenchConfig::cold_path = true;
        XferBenchConfig::target_seg_name = "target";
        BenchConfig config;
        std::string error;
        EXPECT_TRUE(validateConfig(&config, &error)) << error;
        apply();
        EXPECT_FALSE(validateConfig(&config, &error)) << expected;
        EXPECT_NE(error.find(expected), std::string::npos) << error;
    }
    XferBenchConfig::loadFromFlags();
}

TEST(BenchConfigTest, SplitCommaSeparatedSkipsEmptyFields) {
    EXPECT_TRUE(splitCommaSeparated("").empty());
    EXPECT_TRUE(splitCommaSeparated(", \t,\r\n,,").empty());
}

TEST(BenchConfigTest, SplitCommaSeparatedPreservesNamesAndOrder) {
    const std::vector<std::string> expected{"NodeA", "node B", "NodeA"};
    EXPECT_EQ(splitCommaSeparated(" \tNodeA\r\n,, node B ,\nNodeA\t,"),
              expected);
}

TEST(BenchConfigTest, ColdConnectedTargetsLeavesATargetToConnect) {
    XferBenchConfig::loadFromFlags();
    XferBenchConfig::cold_path = true;
    XferBenchConfig::target_seg_name = "a,b,c";
    BenchConfig config;
    std::string error;
    XferBenchConfig::cold_connected_targets = 2;
    EXPECT_TRUE(validateConfig(&config, &error)) << error;
    XferBenchConfig::cold_connected_targets = 3;
    EXPECT_FALSE(validateConfig(&config, &error));
    EXPECT_NE(error.find("--cold_connected_targets"), std::string::npos)
        << error;
    XferBenchConfig::loadFromFlags();
}

TEST(BenchConfigTest, ColdConnectFlagsRequireColdPath) {
    const std::vector<std::function<void()>> cases = {
        [] { XferBenchConfig::cold_connected_targets = 1; },
        [] { XferBenchConfig::cold_start_at_ms = 1; },
    };
    for (const auto& apply : cases) {
        XferBenchConfig::loadFromFlags();
        XferBenchConfig::target_seg_name = "a,b";
        apply();
        BenchConfig config;
        std::string error;
        EXPECT_FALSE(validateConfig(&config, &error));
        EXPECT_NE(error.find("require --cold_path"), std::string::npos)
            << error;
        XferBenchConfig::cold_path = true;
        EXPECT_TRUE(validateConfig(&config, &error)) << error;
    }
    XferBenchConfig::loadFromFlags();
}

}  // namespace
}  // namespace mooncake::tent
