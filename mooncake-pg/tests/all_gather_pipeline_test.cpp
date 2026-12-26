#include "collective_chunk_pipeline.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <deque>
#include <optional>
#include <vector>

#include <gtest/gtest.h>

namespace mooncake {
namespace {

constexpr size_t kRanks = 3;
constexpr size_t kBytesPerRank = 13;
constexpr size_t kChunkBytes = 4;
using RankMajorData = std::array<uint8_t, kRanks * kBytesPerRank>;

// Execute commands from each stream in FIFO order. A transfer waits for its
// pack and for a remote read, while copy-out waits for transfer completion.
struct PipelineStreams {
    struct Half {
        std::optional<size_t> packed_offset;
        bool received = false;
        bool peer_has_read = true;
        std::array<uint8_t, kRanks * kChunkBytes> send{};
        std::array<uint8_t, kRanks * kChunkBytes> recv{};
    };

    enum class Stage { Pack, CopyOut };
    struct CopyCommand {
        CollectiveChunk chunk;
        Stage stage;
    };

    bool stepCopy() {
        if (copies.empty()) return false;
        const auto [chunk, stage] = copies.front();
        auto& half = halves.at(chunk.half);
        if (stage == Stage::Pack) {
            EXPECT_FALSE(half.packed_offset.has_value());
            half.packed_offset = chunk.offset;
            for (size_t rank = 0; rank < kRanks; ++rank) {
                std::copy_n(input.begin() + rank * kBytesPerRank + chunk.offset,
                            chunk.size, half.send.begin() + rank * chunk.size);
            }
        } else {
            if (!half.received) return false;
            EXPECT_EQ(half.packed_offset, chunk.offset);
            for (size_t rank = 0; rank < kRanks; ++rank) {
                std::copy_n(
                    half.recv.begin() + rank * chunk.size, chunk.size,
                    output.begin() + rank * kBytesPerRank + chunk.offset);
            }
            half.received = false;
            half.packed_offset.reset();
        }
        copies.pop_front();
        return true;
    }

    bool stepTransfer() {
        if (transfers.empty()) return false;
        const auto chunk = transfers.front();
        auto& half = halves.at(chunk.half);
        if (half.packed_offset != chunk.offset || !half.peer_has_read) {
            return false;
        }
        EXPECT_FALSE(half.received);
        std::copy_n(half.send.begin(), kRanks * chunk.size, half.recv.begin());
        half.received = true;
        half.peer_has_read = false;
        transfers.pop_front();
        return true;
    }

    RankMajorData input{};
    RankMajorData output{};
    std::array<Half, 2> halves;
    std::deque<CopyCommand> copies;
    std::deque<CollectiveChunk> transfers;
};

TEST(AllGatherPipelineTest, OverlapsOppositeHalvesAndWaitsForSlowPeer) {
    PipelineStreams streams;
    for (size_t i = 0; i < streams.input.size(); ++i) {
        streams.input[i] = static_cast<uint8_t>(i + 1);
    }
    unsigned cursor = 1;
    enqueueCollectiveChunks(
        kBytesPerRank, kChunkBytes, cursor, true,
        [&](CollectiveChunk chunk) {
            streams.copies.push_back({chunk, PipelineStreams::Stage::Pack});
        },
        [&](CollectiveChunk chunk) { streams.transfers.push_back(chunk); },
        [&](CollectiveChunk chunk) {
            streams.copies.push_back({chunk, PipelineStreams::Stage::CopyOut});
        });

    EXPECT_EQ(cursor, 5u);
    // Stop transfer 0. The copy stream can pack chunk 1, then waits for 0.
    EXPECT_FALSE(streams.stepTransfer());
    ASSERT_TRUE(streams.stepCopy());
    ASSERT_TRUE(streams.stepCopy());
    EXPECT_EQ(streams.halves[1].packed_offset, 0u);
    EXPECT_EQ(streams.halves[0].packed_offset, 4u);
    EXPECT_FALSE(streams.stepCopy());

    ASSERT_TRUE(streams.stepTransfer());
    ASSERT_TRUE(streams.stepTransfer());
    EXPECT_EQ(streams.output[0], 0u);
    // Local copy-out releases half 1 for packing chunk 2. Only the remote
    // read acknowledgement can release that half for a new transfer.
    ASSERT_TRUE(streams.stepCopy());
    ASSERT_TRUE(streams.stepCopy());
    EXPECT_EQ(streams.halves[1].packed_offset, 8u);
    EXPECT_FALSE(streams.stepTransfer());
    ASSERT_TRUE(streams.stepCopy());
    ASSERT_TRUE(streams.stepCopy());
    EXPECT_EQ(streams.halves[0].packed_offset, 12u);
    EXPECT_FALSE(streams.stepCopy());

    streams.halves[1].peer_has_read = true;
    ASSERT_TRUE(streams.stepTransfer());
    EXPECT_FALSE(streams.stepTransfer());
    streams.halves[0].peer_has_read = true;
    ASSERT_TRUE(streams.stepTransfer());
    ASSERT_TRUE(streams.stepCopy());
    ASSERT_TRUE(streams.stepCopy());
    EXPECT_TRUE(streams.copies.empty());
    EXPECT_TRUE(streams.transfers.empty());
    EXPECT_EQ(streams.output, streams.input);
}

TEST(AllGatherPipelineTest, SerialFallbackContinuesReservationsAcrossWrap) {
    unsigned cursor = ~0u;
    std::vector<int> order;
    const auto run = [&](size_t bytes, bool overlap) {
        enqueueCollectiveChunks(
            bytes, 4, cursor, overlap,
            [&](CollectiveChunk c) { order.push_back(10 + c.half); },
            [&](CollectiveChunk c) { order.push_back(20 + c.half); },
            [&](CollectiveChunk c) { order.push_back(30 + c.half); });
    };
    run(0, true);
    run(5, true);
    run(5, false);
    EXPECT_EQ(cursor, 3u);
    EXPECT_EQ(order, (std::vector<int>{11, 21, 10, 31, 20, 30, 11, 21, 31, 10,
                                       20, 30}));
}

}  // namespace
}  // namespace mooncake
