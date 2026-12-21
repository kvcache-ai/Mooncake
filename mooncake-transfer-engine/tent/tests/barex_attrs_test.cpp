// Copyright 2025 KVCache.AI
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

#include <array>
#include <limits>

#include "tent/common/types.h"
#include "tent/transport/barex/barex_attrs.h"
#include "tent/transport/barex/barex_config.h"
#include "tent/transport/barex/barex_task.h"

namespace mooncake::tent {
TEST(BarexAttrs, WireType) {
    EXPECT_EQ(19, static_cast<int>(BAREX));
    EXPECT_EQ(BAREX, parseTransportType(transportTypeName(BAREX)));
    EXPECT_EQ(BAREX, c_to_transport_hint(19));
}

TEST(BarexAttrs, RoundTrip) {
    barex::Peer peer{"192.0.2.3", 65535, 7, UINT32_MAX};
    barex::Peer decoded;
    ASSERT_TRUE(decoded.decode(peer.encode()));
    EXPECT_EQ(peer.encode(), decoded.encode());
}

TEST(BarexAttrs, ChannelIdentityIgnoresKeysButRequiresTheSameEndpoint) {
    const barex::Peer peer{"192.0.2.1", 42, 1, 10};
    EXPECT_TRUE(peer.sameEndpoint({"192.0.2.1", 42, 1, 11}));
    EXPECT_FALSE(peer.sameEndpoint({"192.0.2.2", 42, 1, 10}));
    EXPECT_FALSE(peer.sameEndpoint({"192.0.2.1", 43, 1, 10}));
    EXPECT_FALSE(peer.sameEndpoint({"192.0.2.1", 42, 2, 10}));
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

TEST(BarexTask, LateCompletionCannotNotifyRetiredEngine) {
    Request req{};
    req.opcode = Request::WRITE;
    req.length = 1024;
    auto gate = std::make_shared<barex::ProgressGate>();
    barex::Task task(req.opcode, 42, [](BatchID) { FAIL(); }, gate);
    gate->close();
    gate.reset();
    task.finish(false, true);
    TransferStatus status{};
    EXPECT_EQ(task.poll(req.length, status),
              barex::Task::Outcome::UncertainWrite);
}

TEST(BarexTask, PublishesOutcomeBeforeNotifying) {
    using Outcome = barex::Task::Outcome;
    const struct {
        Request::OpCode opcode;
        bool success;
        bool accepted;
        Outcome expected;
    } cases[] = {
        {Request::WRITE, false, false, Outcome::Failed},
        {Request::WRITE, false, true, Outcome::UncertainWrite},
        {Request::READ, false, true, Outcome::Failed},
        {Request::READ, true, true, Outcome::Completed},
        {Request::WRITE, true, true, Outcome::Completed},
    };
    for (const auto& test : cases) {
        SCOPED_TRACE(static_cast<int>(test.expected));
        Request req{};
        req.opcode = test.opcode;
        req.length = 4096;
        int notifications = 0;
        TransferStatus status{FAILED, 123};
        barex::Task task(
            req.opcode, 42,
            [&](BatchID id) {
                ++notifications;
                EXPECT_EQ(id, 42u);
                EXPECT_EQ(task.poll(req.length, status), test.expected);
            },
            std::make_shared<barex::ProgressGate>());
        EXPECT_EQ(task.poll(req.length, status), Outcome::Pending);
        EXPECT_EQ(status.s, PENDING);
        EXPECT_EQ(status.transferred_bytes, 0u);
        EXPECT_EQ(notifications, 0);
        task.finish(test.success, test.accepted);
        EXPECT_EQ(notifications, 1);
        TransferStatus sibling{};
        EXPECT_EQ(task.poll(17, sibling), test.expected);
        EXPECT_EQ(sibling.transferred_bytes, test.success ? 17u : 0u);
        EXPECT_EQ(status.s, test.success ? COMPLETED : FAILED);
        EXPECT_EQ(status.transferred_bytes, test.success ? req.length : 0u);
    }
}
}  // namespace mooncake::tent
