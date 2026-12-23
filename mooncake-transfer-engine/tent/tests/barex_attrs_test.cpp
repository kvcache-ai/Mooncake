// Copyright 2025 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include <array>
#include <limits>
#include <map>
#include <span>
#include <vector>

#include "tent/transport/barex/barex_attrs.h"
#include "tent/transport/barex/barex_config.h"

namespace mooncake::tent {
TEST(BarexAttrs, RoundTrip) {
    barex::Peer peer{"192.0.2.3", 65535, 7, UINT32_MAX};
    barex::Peer decoded;
    ASSERT_TRUE(decoded.decode(peer.encode()));
    EXPECT_EQ(peer.encode(), decoded.encode());
}

TEST(BarexAttrs, MalformedMetadata) {
    for (auto input :
         {"", "host:1:0:1", "0.0.0.0:1:0:1", "127.0.0.1:0:0:1",
          "127.0.0.1:65536:0:1", "127.0.0.1:1:-1:1", "127.0.0.1:1:0:0",
          "127.0.0.1:1:0:4294967296", "127.0.0.1:1:0:1:", "127.0.0.1:1:0"}) {
        EXPECT_FALSE(barex::Peer{}.decode(input)) << input;
    }
}

TEST(BarexAttrs, RangeChecks) {
    EXPECT_TRUE(barex::contains(16, 32, 16, 32));
    EXPECT_TRUE(barex::contains(16, 32, 47, 1));
    EXPECT_FALSE(barex::contains(16, 32, 47, 2));
    EXPECT_FALSE(barex::contains(16, 32, 15, 1));
    EXPECT_FALSE(barex::contains(16, 32, 17, 0));
    EXPECT_FALSE(barex::contains(16, 32, UINT64_MAX, 2));
    EXPECT_FALSE(barex::contains(UINT64_MAX - 1, 3, UINT64_MAX, 2));
}

TEST(BarexAttrs, SplitsOnBothBoundariesWithoutTruncatingLengths) {
    constexpr auto chunk = barex::kChunkBytes;
    const std::array<uint32_t, 3> local{1, 2, 3}, remote{4, 5, UINT32_MAX};
    const auto wire = barex::encodeKeys({"192.0.2.7", 42, 0}, remote);
    barex::RemoteKeys keys;
    ASSERT_TRUE(keys.decode(wire, 2 * chunk + 3));
    std::vector<std::array<uint64_t, 4>> spans;
    ASSERT_TRUE(barex::planSpans(
        local, keys, chunk - 3, chunk - 1, chunk + 4,
        [&](uint64_t offset, uint32_t length, uint32_t lkey, uint32_t rkey) {
            spans.push_back({offset, length, lkey, rkey});
        }));
    EXPECT_EQ(spans, (decltype(spans){{0, 1, 1, 4},
                                      {1, 2, 1, 5},
                                      {3, chunk - 2, 2, 5},
                                      {chunk + 1, 2, 2, UINT32_MAX},
                                      {chunk + 3, 1, 3, UINT32_MAX}}));

    constexpr uint64_t bytes = uint64_t{UINT32_MAX} + 2;
    const std::vector<uint32_t> large(barex::chunkCount(bytes), 99);
    const auto large_wire = barex::encodeKeys({"192.0.2.7", 42, 0}, large);
    ASSERT_TRUE(keys.decode(large_wire, bytes));
    uint64_t total = 0;
    ASSERT_TRUE(barex::planSpans(
        large, keys, 0, 0, bytes,
        [&](uint64_t offset, uint32_t len, uint32_t, uint32_t) {
            EXPECT_EQ(offset, total);
            EXPECT_LE(len, chunk);
            total += len;
        }));
    EXPECT_EQ(total, bytes);
}

TEST(BarexAttrs, RejectsMissingOrInvalidChunkKeys) {
    const std::array<uint32_t, 2> keys{42, 43};
    const auto one =
        barex::encodeKeys({"192.0.2.7", 42, 0}, std::span(keys).first(1));
    const auto two = barex::encodeKeys({"192.0.2.7", 42, 0}, keys);
    barex::RemoteKeys view;
    constexpr auto chunk = barex::kChunkBytes;
    EXPECT_EQ(one, "192.0.2.7:42:0:42");
    EXPECT_TRUE(view.decode(one, chunk));
    EXPECT_FALSE(view.decode(one, chunk + 1));
    EXPECT_FALSE(view.decode(two, chunk));
    EXPECT_FALSE(view.decode(two + "0", chunk + 1));
    EXPECT_FALSE(barex::Peer{}.decode(two));
    for (auto suffix : {":v1:00000000", ":v1:00xx0021"}) {
        const auto malformed = one + suffix;
        ASSERT_TRUE(view.decode(malformed, chunk + 1));
        EXPECT_FALSE(
            barex::planSpans(keys, view, 0, chunk, 1, [](auto...) { FAIL(); }));
    }
}

TEST(BarexAttrs, FailedReleaseOnlyRetriesUnfinishedChunks) {
    std::array<uint32_t, 3> keys{1, 2, 3};
    EXPECT_FALSE(barex::releaseChunks(
        keys, [](uint64_t off) { return off != barex::kChunkBytes; }));
    EXPECT_EQ(keys, (decltype(keys){0, 2, 0}));
    unsigned count = 0;
    EXPECT_TRUE(barex::releaseChunks(keys, [&](uint64_t off) {
        EXPECT_EQ(off, barex::kChunkBytes);
        ++count;
        return true;
    }));
    EXPECT_EQ(count, 1u);
    EXPECT_EQ(keys, (decltype(keys){}));
}

TEST(BarexConfig, MapsGpuOrdinalsAndPreservesSingleNicDefault) {
    Config conf;
    conf.set("transports/barex/ip", "192.0.2.1");
    conf.set("transports/barex/enable", true);
    conf.set(
        "transports/barex/endpoints",
        json::array({{{"nic", "dev_02"}, {"port", 1}, {"gpus", {3, 0}}},
                     {{"nic", "dev_00"}, {"port", 65535}, {"gpus", {2}}}}));
    barex::EndpointPlan plan;
    ASSERT_TRUE(plan.parse(conf).ok());
    EXPECT_EQ(plan.ip, "192.0.2.1");
    ASSERT_EQ(plan.endpoints.size(), 2u);
    EXPECT_EQ(plan.endpoints[0].nic, "dev_02");
    EXPECT_EQ(plan.endpoints[0].port, 1);
    EXPECT_EQ(plan.endpoints[1].nic, "dev_00");
    EXPECT_EQ(plan.endpoints[1].port, 65535);
    EXPECT_EQ(plan.gpu_to_endpoint,
              (std::map<int, size_t>{{0, 0}, {2, 1}, {3, 0}}));

    Config legacy;
    legacy.set("transports/barex/ip", "192.0.2.2");
    legacy.set("transports/barex/nic", "test_device");
    legacy.set("transports/barex/port", 5000);
    ASSERT_TRUE(plan.parse(legacy).ok());
    EXPECT_EQ(plan.ip, "192.0.2.2");
    ASSERT_EQ(plan.endpoints.size(), 1u);
    EXPECT_EQ(plan.endpoints[0].nic, "test_device");
    EXPECT_EQ(plan.endpoints[0].port, 5000);
    EXPECT_TRUE(plan.gpu_to_endpoint.empty());
}

TEST(BarexConfig, RejectsConflictsWithoutPublishingPartialResults) {
    Config conf;
    const json first = {{"nic", "dev_00"}, {"port", 4000}, {"gpus", {0, 1}}};
    conf.set("transports/barex/ip", "192.0.2.1");
    conf.set("transports/barex/endpoints", json::array({first}));
    barex::EndpointPlan plan;
    ASSERT_TRUE(plan.parse(conf).ok());
    conf.set("transports/barex/ip", "192.0.2.2");
    for (const auto& other : std::vector<json>{
             {{"nic", "dev_00"}, {"port", 4001}, {"gpus", {2}}},
             {{"nic", "dev_01"}, {"port", 4000}, {"gpus", {2}}},
             {{"nic", "dev_01"}, {"port", 4001}, {"gpus", {2, 1}}},
             {{"nic", "dev_01"}, {"port", 4001}, {"gpus", {2, 2}}}}) {
        SCOPED_TRACE(other.dump());
        conf.set("transports/barex/endpoints", json::array({first, other}));
        EXPECT_TRUE(plan.parse(conf).IsInvalidArgument());
        EXPECT_EQ(plan.ip, "192.0.2.1");
        EXPECT_EQ(plan.endpoints.size(), 1u);
        EXPECT_EQ(plan.gpu_to_endpoint,
                  (std::map<int, size_t>{{0, 0}, {1, 0}}));
    }
}

TEST(BarexConfig, RejectsMalformedEndpointsAndMixedForms) {
    const json valid = {{"nic", "dev_00"}, {"port", 4000}, {"gpus", {0}}};
    Config conf;
    barex::EndpointPlan plan;
    conf.set("transports/barex/ip", "192.0.2.1");
    for (const auto& entries : std::vector<json>{
             nullptr, valid, json::array(), json::array({42}),
             json::array({{{"nic", "dev_00"}, {"port", 4000}}})}) {
        conf.set("transports/barex/endpoints", entries);
        EXPECT_TRUE(plan.parse(conf).IsInvalidArgument()) << entries;
    }
    auto reject = [&](const std::string& key,
                      std::initializer_list<json> values) {
        for (const auto& value : values) {
            auto entry = valid;
            entry[key] = value;
            conf.set("transports/barex/endpoints", json::array({entry}));
            EXPECT_TRUE(plan.parse(conf).IsInvalidArgument()) << entry;
        }
    };
    reject("nic", {"", 1, " "});
    reject("port", {0, -1, 65536, UINT64_MAX, "4000", 1.5});
    constexpr auto overflow = uint64_t{1} + std::numeric_limits<int>::max();
    reject("gpus", {0, json::array(), {-1}, {UINT64_MAX}, {overflow}});
    reject("gpus", {{false}, {"0"}, {1.5}});
    reject("unknown", {1});
    conf.set("transports/barex/endpoints", json::array({valid}));
    for (auto key : {"nic", "port", "gpus"}) {
        Config mixed;
        mixed.set("transports/barex/ip", "192.0.2.1");
        mixed.set("transports/barex/endpoints", json::array({valid}));
        mixed.set(std::string("transports/barex/") + key, valid[key]);
        EXPECT_TRUE(plan.parse(mixed).IsInvalidArgument()) << key;
    }
    for (auto ip : {"", "0.0.0.0", "host", "::1"}) {
        conf.set("transports/barex/ip", ip);
        EXPECT_TRUE(plan.parse(conf).IsInvalidArgument()) << ip;
    }
}

}  // namespace mooncake::tent
