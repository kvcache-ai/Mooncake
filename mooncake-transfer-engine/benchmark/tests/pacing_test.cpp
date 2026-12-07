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

#include "pacing.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

namespace mooncake {
namespace tent {
namespace {

TEST(RequestPacerTest, ZeroIntervalReturnsImmediately) {
    uint64_t now = 1000000ull;
    RequestPacer pacer(PacingMode::CLOSED, 0, [&]() { return now; });
    EXPECT_EQ(pacer.waitForNextSlot(), now);
    now += 500;
    EXPECT_EQ(pacer.waitForNextSlot(), now);
}

TEST(RequestPacerTest, OpenLoopSchedulesAbsoluteDeadlinesWithSleepAndSpin) {
    uint64_t now = 1000000000ull;  // 1s
    std::vector<uint64_t> sleeps;
    constexpr uint64_t kIntervalNs = 1000000ull;  // 1 ms

    RequestPacer pacer(
        PacingMode::OPEN, kIntervalNs,
        [&]() {
            // Advance slightly on spin polls once within the spin threshold.
            now += 10000ull;
            return now;
        },
        [&](uint64_t sleep_ns) {
            sleeps.push_back(sleep_ns);
            now += sleep_ns;
        });

    pacer.reset(now);
    const uint64_t s0 = pacer.waitForNextSlot();
    EXPECT_EQ(s0, 1000000000ull);
    EXPECT_TRUE(sleeps.empty());

    // Fast transfer: finishes 100 us after s0, well before s1 = s0 + 1ms.
    now = s0 + 100000ull;
    const uint64_t s1 = pacer.waitForNextSlot();
    EXPECT_EQ(s1, s0 + kIntervalNs);
    ASSERT_EQ(sleeps.size(), 1u);
    // Remaining ~890 us > 200 us threshold => sleeps down to spin threshold.
    EXPECT_GT(sleeps[0], 600000ull);
    EXPECT_LE(sleeps[0], 800000ull);
    EXPECT_GE(now, s1);
}

TEST(RequestPacerTest, OpenLoopCapturesCoordinatedOmissionDelay) {
    uint64_t now = 5000000000ull;
    std::vector<uint64_t> sleeps;
    constexpr uint64_t kIntervalNs = 1000000ull;  // 1 ms

    RequestPacer pacer(
        PacingMode::OPEN, kIntervalNs, [&]() { return now; },
        [&](uint64_t sleep_ns) {
            sleeps.push_back(sleep_ns);
            now += sleep_ns;
        });

    pacer.reset(now);
    const uint64_t s0 = pacer.waitForNextSlot();
    EXPECT_EQ(s0, 5000000000ull);

    // Stall for 3.5 ms: next request (s1 = s0 + 1 ms) is already overdue.
    now = s0 + 3500000ull;
    const uint64_t s1 = pacer.waitForNextSlot();
    EXPECT_EQ(s1, s0 + kIntervalNs);
    EXPECT_TRUE(sleeps.empty());

    // Transfer executes in 200 us, finishing at s0 + 3.7 ms.
    const uint64_t done = now + 200000ull;
    const double e2e_us = openLoopLatencyUs(s1, done, 200.0);
    // Intended issue was s0 + 1.0 ms, completion at s0 + 3.7 ms => 2700 us.
    EXPECT_DOUBLE_EQ(e2e_us, 2700.0);
}

TEST(RequestPacerTest, OpenLoopLatencyUsGuardsAgainstClockSkew) {
    EXPECT_DOUBLE_EQ(openLoopLatencyUs(2000, 1000, 15.5), 15.5);
    EXPECT_DOUBLE_EQ(openLoopLatencyUs(1000, 5000, 10.0), 10.0);
    EXPECT_DOUBLE_EQ(openLoopLatencyUs(1000, 25000, 10.0), 24.0);
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
