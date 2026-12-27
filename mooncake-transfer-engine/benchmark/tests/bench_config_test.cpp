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

#include <gtest/gtest.h>

#include <cstring>
#include <functional>
#include <numeric>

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

constexpr uint64_t kPiece = uint64_t{1} << 20;

AddressLayout spread(const std::string& spec, const std::string& split,
                     uint64_t buffers = 2) {
    AddressLayout layout = build(spec);
    std::string error;
    EXPECT_TRUE(
        spreadOverBuffers(buffers, split, kPiece, kBlock, &layout, &error))
        << spec << ": " << error;
    return layout;
}

TEST(BenchConfigTest, RunsSpreadOverBuffers) {
    const auto plain = build("uniform:4");
    const auto layout = spread("uniform:4", "run");
    for (uint64_t i = 0; i < 64; ++i) {
        EXPECT_EQ(layout.offsets[i], plain.offsets[i] + (i / 16) % 2 * kPiece)
            << i;
    }
    EXPECT_EQ(layout.run_lengths, plain.run_lengths);
    EXPECT_EQ(layout.span_bytes, plain.span_bytes);
    EXPECT_EQ(layout.piece_bytes, kPiece);
}

TEST(BenchConfigTest, RequestsSpreadOverBuffers) {
    const auto layout = spread("", "request");
    ASSERT_TRUE(layout.isDiscrete());
    for (uint64_t i = 0; i < 64; ++i)
        EXPECT_EQ(layout.offsets[i], i * kBlock + i % 2 * kPiece) << i;
    EXPECT_EQ(layout.run_lengths, std::vector<uint64_t>(64, 1));
    EXPECT_EQ(layout.span_bytes, 64 * kBlock);
}

TEST(BenchConfigTest, OneBufferKeepsTheLayout) {
    const auto layout = spread("uniform:4", "request", 1);
    const auto plain = build("uniform:4");
    EXPECT_EQ(layout.offsets, plain.offsets);
    EXPECT_EQ(layout.run_lengths, plain.run_lengths);
    EXPECT_EQ(layout.piece_bytes, 0u);
}

TEST(BenchConfigTest, RejectsSpreadThatDoesNotFit) {
    AddressLayout layout = build("uniform:4");
    std::string error;
    EXPECT_FALSE(spreadOverBuffers(2, "run", layout.span_bytes - 1, kBlock,
                                   &layout, &error));
    EXPECT_FALSE(error.empty());
}

TEST(BenchConfigTest, GapsStayInsideEachPiece) {
    const auto layout = spread("uniform:4", "run");
    std::vector<uint8_t> buf(2 * kPiece, 0);
    const auto base = reinterpret_cast<uint64_t>(buf.data());
    fillOrVerifyLayoutGaps(base, kBlock, layout, 0x5A, false);
    std::vector<uint8_t> expected(buf.size(), 0);
    for (uint64_t piece = 0; piece < 2; ++piece) {
        const uint64_t begin = piece * kPiece + (16 + 17 * piece) * kBlock;
        std::fill(expected.begin() + begin,
                  expected.begin() + begin + 18 * kBlock, 0x5A);
    }
    EXPECT_EQ(buf, expected);
    fillOrVerifyLayoutGaps(base, kBlock, layout, 0x5A, true);
}

class AddrBuffersConfigTest : public ::testing::Test {
   protected:
    void SetUp() override {
        XferBenchConfig::loadFromFlags();
        XferBenchConfig::max_block_size = kBlock;
        XferBenchConfig::addr_buffers = 4;
        XferBenchConfig::target_seg_name = "127.0.0.1:1";
    }
    void TearDown() override { XferBenchConfig::loadFromFlags(); }

    static std::string rejection() {
        BenchConfig config;
        std::string error;
        if (validateConfig(&config, &error)) return "";
        return error.empty() ? "rejected without a message" : error;
    }
};

TEST_F(AddrBuffersConfigTest, AcceptsPiecesOverRdma) {
    EXPECT_EQ(rejection(), "");
    XferBenchConfig::target_seg_name.clear();
    EXPECT_EQ(rejection(), "");
}

TEST_F(AddrBuffersConfigTest, RejectsShmOnBothSides) {
    XferBenchConfig::xport_type = "shm";
    EXPECT_NE(rejection().find("--xport_type=shm"), std::string::npos);
    XferBenchConfig::target_seg_name.clear();
    EXPECT_NE(rejection().find("--xport_type=shm"), std::string::npos);
    XferBenchConfig::addr_buffers = 1;
    EXPECT_EQ(rejection(), "");
}

TEST_F(AddrBuffersConfigTest, RejectsTargetWindow) {
    XferBenchConfig::target_access = "random";
    XferBenchConfig::target_window_size = 1 << 20;
    EXPECT_NE(rejection().find("--target_window_size"), std::string::npos);
    XferBenchConfig::addr_buffers = 1;
    EXPECT_EQ(rejection(), "");
}

TEST_F(AddrBuffersConfigTest, RejectsUnknownSplitForAnyBufferCount) {
    XferBenchConfig::addr_buffer_split = "foo";
    for (uint64_t buffers : {uint64_t{1}, uint64_t{4}}) {
        XferBenchConfig::addr_buffers = buffers;
        for (const char* target : {"127.0.0.1:1", ""}) {
            XferBenchConfig::target_seg_name = target;
            EXPECT_NE(rejection().find("--addr_buffer_split"),
                      std::string::npos)
                << "addr_buffers=" << buffers << " target='" << target << "'";
        }
    }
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

}  // namespace
}  // namespace mooncake::tent
