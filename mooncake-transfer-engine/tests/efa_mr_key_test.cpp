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

// efaRegisterWithNonZeroKey(): a registration whose key is 0 is replaced by
// one made while it is still alive. The NIC is a stand-in, so no EFA hardware
// is needed.

#include <gtest/gtest.h>

#include <cstdint>
#include <map>
#include <vector>

#include "transport/efa_transport/efa_mr_key.h"

namespace mooncake {
namespace {

constexpr int kNoKeyError = -202;
constexpr int kRegError = -7;

struct Meta {
    int id = -1;
    uint64_t key = 0;
};

// A NIC that gives each registration the lowest key no live registration
// holds, from `first_key`, or key 0 every time with `always_zero`.
struct Nic {
    explicit Nic(uint64_t first_key) : first_key(first_key) {}

    bool holds(uint64_t key) const {
        for (const auto& entry : live) {
            if (entry.second == key) return true;
        }
        return false;
    }

    int reg(Meta& meta) {
        if (fail_after >= 0 && made >= fail_after) return kRegError;
        uint64_t key = first_key;
        while (holds(key)) ++key;
        if (always_zero) key = 0;
        meta.id = made++;
        meta.key = key;
        live[meta.id] = key;
        order.push_back(+1);
        return 0;
    }

    void close(Meta& meta) {
        live.erase(meta.id);
        closed.push_back(meta.id);
        order.push_back(-1);
    }

    int run(Meta& out) {
        return efaRegisterWithNonZeroKey(
            [this](Meta& meta) { return reg(meta); },
            [this](Meta& meta) { close(meta); }, out, kNoKeyError);
    }

    uint64_t first_key;
    int fail_after = -1;
    bool always_zero = false;
    int made = 0;
    std::map<int, uint64_t> live;  // id -> key of each live registration
    std::vector<int> closed;
    std::vector<int> order;  // +1 for a registration, -1 for a close
};

TEST(EfaMrKeyTest, NonZeroKeyIsKeptAsIs) {
    Nic nic(7);
    Meta out;
    ASSERT_EQ(nic.run(out), 0);
    EXPECT_EQ(out.key, 7u);
    EXPECT_EQ(nic.made, 1);
    EXPECT_TRUE(nic.closed.empty());
}

TEST(EfaMrKeyTest, ZeroKeyIsReplacedWhileItIsStillRegistered) {
    Nic nic(0);
    Meta out;
    ASSERT_EQ(nic.run(out), 0);
    // Registered again before the first close, so the key is not 0 again.
    EXPECT_EQ(nic.order, (std::vector<int>{+1, +1, -1}));
    EXPECT_EQ(out.id, 1);
    EXPECT_EQ(out.key, 1u);
    EXPECT_EQ(nic.closed, (std::vector<int>{0}));
    EXPECT_EQ(nic.live, (std::map<int, uint64_t>{{1, 1}}));
}

TEST(EfaMrKeyTest, FailedFirstRegistrationIsReturned) {
    Nic nic(0);
    nic.fail_after = 0;
    Meta out;
    EXPECT_EQ(nic.run(out), kRegError);
    EXPECT_EQ(out.id, -1);
    EXPECT_TRUE(nic.live.empty());
}

TEST(EfaMrKeyTest, FailedSecondRegistrationLeavesNothingRegistered) {
    Nic nic(0);
    nic.fail_after = 1;
    Meta out;
    EXPECT_EQ(nic.run(out), kRegError);
    EXPECT_EQ(out.id, -1);
    EXPECT_EQ(nic.closed, (std::vector<int>{0}));
    EXPECT_TRUE(nic.live.empty());
}

TEST(EfaMrKeyTest, SecondZeroKeyFailsAndLeavesNothingRegistered) {
    Nic nic(0);
    nic.always_zero = true;
    Meta out;
    EXPECT_EQ(nic.run(out), kNoKeyError);
    EXPECT_EQ(out.id, -1);
    EXPECT_EQ(nic.closed, (std::vector<int>{0, 1}));
    EXPECT_TRUE(nic.live.empty());
}

}  // namespace
}  // namespace mooncake
