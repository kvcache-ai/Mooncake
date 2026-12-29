#include <algorithm>
#include <array>
#include <bitset>
#include <cstdint>
#include <gtest/gtest.h>
#include <vector>

#include "device_comm/device_collective/algorithms/recursive_doubling/recursive_doubling_schedule.h"

namespace {

bool verify(const std::vector<uint32_t>& active) {
    const auto count = static_cast<uint32_t>(active.size());
    using Slots = std::bitset<mooncake::kMaxNumRanks>;
    std::vector<Slots> received(count);
    Slots expected;
    for (uint32_t rank = 0; rank < count; ++rank) {
        received[rank].set(active[rank]);
        expected.set(active[rank]);
    }
    for (uint32_t span = 1; span < count; span <<= 1) {
        const auto previous = received;
        for (uint32_t self = 0; self < count; ++self) {
            const auto round = mooncake::recursiveDoublingRound(self, count, span);
            const auto sender = mooncake::recursiveDoublingRound(
                round.receive_peer, count, span);
            if (sender.send_peer != self || sender.blocks != round.blocks) {
                return false;
            }
            for (uint32_t block = 0; block < round.blocks; ++block) {
                const auto slot = active[(round.receive_peer + block) % count];
                if (!previous[round.receive_peer].test(slot) ||
                    received[self].test(slot)) {
                    return false;
                }
                received[self].set(slot);
            }
        }
    }
    return std::all_of(received.begin(), received.end(),
                       [&](const Slots& slots) { return slots == expected; });
}

TEST(RecursiveDoublingScheduleTest, SparseViewsKeepLogicalSlotsThroughShrink) {
    const std::array<std::vector<uint32_t>, 4> views{{
        {0, 1, 2, 3, 4}, {0, 2, 4, 7, 9}, {2, 4, 9}, {4},
    }};
    for (const auto& active : views) {
        EXPECT_TRUE(verify(active)) << "active count " << active.size();
    }
}

TEST(RecursiveDoublingScheduleTest, CoversEverySupportedActiveCount) {
    std::vector<uint32_t> active;
    for (uint32_t count = 1; count <= mooncake::kMaxNumRanks; ++count) {
        active.push_back(mooncake::kMaxNumRanks - count);
        EXPECT_TRUE(verify(active)) << "active count " << count;
    }
}

}  // namespace
