// Copyright 2024 KVCache.AI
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

#include "tent/transport/rdma/peer_address_cache.h"

#include <gtest/gtest.h>

#include <memory>

namespace mooncake {
namespace tent {
namespace {

PeerAddress makeAddress(const std::string& tag) {
    PeerAddress address;
    address.peer_name = "server-" + tag + "@mlx5_" + tag;
    address.target_seg_name = "segment-" + tag;
    address.target_dev_name = "mlx5_" + tag;
    address.rpc_server_addr = "10.0.0." + tag + ":12345";
    return address;
}

TEST(PeerAddressCacheTest, MissThenHitOnSameSnapshot) {
    PeerAddressCache cache;
    auto snapshot = std::make_shared<SegmentDesc>();
    EXPECT_EQ(cache.find(7, 1, snapshot), nullptr);

    cache.store(7, 1, snapshot, makeAddress("1"));
    const PeerAddress* hit = cache.find(7, 1, snapshot);
    ASSERT_NE(hit, nullptr);
    EXPECT_EQ(hit->peer_name, "server-1@mlx5_1");
    EXPECT_EQ(hit->target_seg_name, "segment-1");
    EXPECT_EQ(hit->target_dev_name, "mlx5_1");
    EXPECT_EQ(hit->rpc_server_addr, "10.0.0.1:12345");

    SegmentDescRef copy = snapshot;  // another reference to the same snapshot
    EXPECT_EQ(cache.find(7, 1, copy), hit);
}

TEST(PeerAddressCacheTest, RefreshedSnapshotMisses) {
    PeerAddressCache cache;
    auto old_snapshot = std::make_shared<SegmentDesc>();
    cache.store(7, 1, old_snapshot, makeAddress("1"));
    auto new_snapshot = std::make_shared<SegmentDesc>();
    EXPECT_EQ(cache.find(7, 1, new_snapshot), nullptr);
}

TEST(PeerAddressCacheTest, SameAddressDifferentOwnerMisses) {
    // A refreshed snapshot may be allocated where the old one lived. The
    // aliasing constructor gives the same get() with a different owner,
    // which is what such a reallocation looks like to the cache.
    PeerAddressCache cache;
    auto snapshot = std::make_shared<SegmentDesc>();
    cache.store(7, 1, snapshot, makeAddress("1"));
    auto other_owner = std::make_shared<SegmentDesc>();
    SegmentDescRef same_address(other_owner, snapshot.get());
    ASSERT_EQ(same_address.get(), snapshot.get());
    EXPECT_EQ(cache.find(7, 1, same_address), nullptr);
}

TEST(PeerAddressCacheTest, DoesNotExtendSnapshotLifetime) {
    PeerAddressCache cache;
    auto snapshot = std::make_shared<SegmentDesc>();
    std::weak_ptr<SegmentDesc> observer = snapshot;
    cache.store(7, 1, snapshot, makeAddress("1"));
    snapshot.reset();
    EXPECT_TRUE(observer.expired());
}

TEST(PeerAddressCacheTest, KeyedBySegmentAndDevice) {
    PeerAddressCache cache;
    auto snapshot = std::make_shared<SegmentDesc>();
    cache.store(7, 1, snapshot, makeAddress("1"));
    EXPECT_EQ(cache.find(7, 2, snapshot), nullptr);
    EXPECT_EQ(cache.find(8, 1, snapshot), nullptr);
    EXPECT_EQ(cache.find(7, 1, nullptr), nullptr);
}

TEST(PeerAddressCacheTest, SlotCollisionReplacesEntry) {
    PeerAddressCache cache;
    auto snapshot = std::make_shared<SegmentDesc>();
    cache.store(0, 0, snapshot, makeAddress("1"));
    // Same slot: segment id differs by a multiple of the slot count.
    const SegmentID colliding = PeerAddressCache::kSlots;
    cache.store(colliding, 0, snapshot, makeAddress("2"));
    EXPECT_EQ(cache.find(0, 0, snapshot), nullptr);
    const PeerAddress* hit = cache.find(colliding, 0, snapshot);
    ASSERT_NE(hit, nullptr);
    EXPECT_EQ(hit->target_dev_name, "mlx5_2");
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
