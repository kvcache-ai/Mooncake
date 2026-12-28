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

#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <utility>

#include "tent/transport/rdma/context.h"
#include "tent/transport/rdma/endpoint.h"
#include "tent/transport/rdma/endpoint_store.h"
#include "tent/transport/rdma/rdma_transport.h"

namespace mooncake {
namespace tent {

class EndpointStoreTestAccess {
   public:
    static void insertWaiting(FIFOEndpointStore& store,
                              std::shared_ptr<RdmaEndPoint> endpoint) {
        endpoint->beginDestroy();
        RWSpinlock::WriteGuard guard(store.endpoint_map_lock_);
        store.waiting_list_.insert(std::move(endpoint));
    }

    static void insertWaiting(SIEVEEndpointStore& store,
                              std::shared_ptr<RdmaEndPoint> endpoint) {
        endpoint->beginDestroy();
        RWSpinlock::WriteGuard guard(store.endpoint_map_lock_);
        if (store.waiting_list_.insert(std::move(endpoint)).second) {
            store.waiting_list_len_.fetch_add(1, std::memory_order_relaxed);
        }
    }

    static size_t waitingListSize(FIFOEndpointStore& store) {
        RWSpinlock::ReadGuard guard(store.endpoint_map_lock_);
        return store.waiting_list_.size();
    }

    static size_t waitingListSize(SIEVEEndpointStore& store) {
        RWSpinlock::ReadGuard guard(store.endpoint_map_lock_);
        return store.waiting_list_.size();
    }

    static void insertActive(FIFOEndpointStore& store, const std::string& key,
                             std::shared_ptr<RdmaEndPoint> endpoint) {
        std::vector<std::shared_ptr<RdmaEndPoint>> victims;
        {
            RWSpinlock::WriteGuard guard(store.endpoint_map_lock_);
            while (store.endpoint_map_.size() >= store.max_size_) {
                auto victim = store.detachVictim();
                if (!victim) break;
                victims.push_back(std::move(victim));
            }
            store.endpoint_map_[key] = std::move(endpoint);
            store.fifo_list_.push_back(key);
            auto it = store.fifo_list_.end();
            store.fifo_map_[key] = --it;
        }
        for (auto& victim : victims) victim->beginDestroy();
    }

    static void insertActive(SIEVEEndpointStore& store, const std::string& key,
                             std::shared_ptr<RdmaEndPoint> endpoint) {
        std::vector<std::shared_ptr<RdmaEndPoint>> victims;
        {
            RWSpinlock::WriteGuard guard(store.endpoint_map_lock_);
            while (store.endpoint_map_.size() >= store.max_size_) {
                auto victim = store.detachVictim();
                if (!victim) break;
                victims.push_back(std::move(victim));
            }
            store.endpoint_map_[key] =
                std::make_pair(std::move(endpoint), false);
            store.fifo_list_.push_front(key);
            store.fifo_map_[key] = store.fifo_list_.begin();
        }
        for (auto& victim : victims) victim->beginDestroy();
    }

    static size_t maxSize(const FIFOEndpointStore& store) {
        return store.max_size_;
    }

    static size_t maxSize(const SIEVEEndpointStore& store) {
        return store.max_size_;
    }

    static bool hasHand(SIEVEEndpointStore& store) {
        RWSpinlock::ReadGuard guard(store.endpoint_map_lock_);
        return store.hand_.has_value();
    }
};

namespace {

enum class StoreType { FIFO, SIEVE };

class EndpointStoreTest : public testing::TestWithParam<StoreType> {
   protected:
    EndpointStoreTest() : context_(transport_) {}

    std::unique_ptr<EndpointStore> makeStore(size_t max_size = 4) {
        if (GetParam() == StoreType::FIFO) {
            return std::make_unique<FIFOEndpointStore>(context_, max_size);
        }
        return std::make_unique<SIEVEEndpointStore>(context_, max_size);
    }

    void insertActive(EndpointStore& store, const std::string& key,
                      std::shared_ptr<RdmaEndPoint> endpoint) {
        if (GetParam() == StoreType::FIFO) {
            EndpointStoreTestAccess::insertActive(
                static_cast<FIFOEndpointStore&>(store), key,
                std::move(endpoint));
        } else {
            EndpointStoreTestAccess::insertActive(
                static_cast<SIEVEEndpointStore&>(store), key,
                std::move(endpoint));
        }
    }

    size_t maxSize(const EndpointStore& store) {
        if (GetParam() == StoreType::FIFO) {
            return EndpointStoreTestAccess::maxSize(
                static_cast<const FIFOEndpointStore&>(store));
        }
        return EndpointStoreTestAccess::maxSize(
            static_cast<const SIEVEEndpointStore&>(store));
    }

    void insertWaiting(EndpointStore& store,
                       std::shared_ptr<RdmaEndPoint> endpoint) {
        if (GetParam() == StoreType::FIFO) {
            EndpointStoreTestAccess::insertWaiting(
                static_cast<FIFOEndpointStore&>(store), std::move(endpoint));
        } else {
            EndpointStoreTestAccess::insertWaiting(
                static_cast<SIEVEEndpointStore&>(store), std::move(endpoint));
        }
    }

    size_t waitingListSize(EndpointStore& store) {
        if (GetParam() == StoreType::FIFO) {
            return EndpointStoreTestAccess::waitingListSize(
                static_cast<FIFOEndpointStore&>(store));
        }
        return EndpointStoreTestAccess::waitingListSize(
            static_cast<SIEVEEndpointStore&>(store));
    }

    RdmaTransport transport_;
    RdmaContext context_;
};

TEST_P(EndpointStoreTest, ReclaimDrainsQuiescentEntries) {
    auto store = makeStore();

    constexpr size_t kEndpointCount = 10;
    for (size_t i = 0; i < kEndpointCount; ++i) {
        insertWaiting(*store, std::make_shared<RdmaEndPoint>());
    }
    ASSERT_EQ(waitingListSize(*store), kEndpointCount);

    store->reclaim();
    EXPECT_EQ(waitingListSize(*store), 0);
}

TEST_P(EndpointStoreTest, ReclaimIsIdempotentWhenEmpty) {
    auto store = makeStore();

    store->reclaim();
    EXPECT_EQ(waitingListSize(*store), 0);

    insertWaiting(*store, std::make_shared<RdmaEndPoint>());
    store->reclaim();
    ASSERT_EQ(waitingListSize(*store), 0);

    store->reclaim();
    EXPECT_EQ(waitingListSize(*store), 0);
}

TEST_P(EndpointStoreTest, ReclaimDrainsBacklogWithoutActiveMapEntries) {
    auto store = makeStore();

    constexpr size_t kEndpointCount = 1000;
    for (size_t i = 0; i < kEndpointCount; ++i) {
        insertWaiting(*store, std::make_shared<RdmaEndPoint>());
    }
    ASSERT_EQ(store->size(), 0);
    ASSERT_EQ(waitingListSize(*store), kEndpointCount);

    store->reclaim();
    EXPECT_EQ(waitingListSize(*store), 0);
}

TEST_P(EndpointStoreTest, ClearDeconstructsExternallyOwnedWaitingEndpoint) {
    auto store = makeStore();
    auto endpoint = std::make_shared<RdmaEndPoint>();
    std::weak_ptr<RdmaEndPoint> weak = endpoint;
    insertWaiting(*store, endpoint);

    ASSERT_EQ(store->clear(), 0);

    EXPECT_EQ(waitingListSize(*store), 0);
    EXPECT_EQ(endpoint->status(), RdmaEndPoint::EP_DESTROYED);
    endpoint.reset();
    EXPECT_TRUE(weak.expired());
}

TEST_P(EndpointStoreTest, SingleCapacityRepeatedEvictionIsSafe) {
    auto store = makeStore(1);
    ASSERT_EQ(maxSize(*store), 1u);

    constexpr size_t kInsertCount = 5;
    std::string prev_key;
    std::shared_ptr<RdmaEndPoint> prev_ep;
    for (size_t i = 0; i < kInsertCount; ++i) {
        const std::string key = "ep-" + std::to_string(i);
        auto ep = std::make_shared<RdmaEndPoint>();
        insertActive(*store, key, ep);

        EXPECT_EQ(store->size(), 1u);
        // Touch the active entry so SIEVE sets visited=true and exercises the
        // wraparound scan before evicting the sole entry on the next insert.
        EXPECT_EQ(store->get(key), ep);
        if (!prev_key.empty()) {
            EXPECT_EQ(store->get(prev_key), nullptr);
            EXPECT_EQ(prev_ep->status(), RdmaEndPoint::EP_DESTROYING);
        }
        prev_key = key;
        prev_ep = ep;
    }

    EXPECT_EQ(waitingListSize(*store), kInsertCount - 1);

    store->evictOne();
    EXPECT_EQ(store->size(), 0u);
    EXPECT_EQ(waitingListSize(*store), kInsertCount);
    if (GetParam() == StoreType::SIEVE) {
        EXPECT_FALSE(EndpointStoreTestAccess::hasHand(
            static_cast<SIEVEEndpointStore&>(*store)));
    }

    auto final_ep = std::make_shared<RdmaEndPoint>();
    insertActive(*store, "ep-final", final_ep);
    EXPECT_EQ(store->size(), 1u);
    EXPECT_EQ(store->get("ep-final"), final_ep);

    store->reclaim();
    EXPECT_EQ(waitingListSize(*store), 0u);
    EXPECT_EQ(store->clear(), 0);
}

TEST_P(EndpointStoreTest, ZeroMaxSizeClampsToOneAndDoesNotSpin) {
    auto store = makeStore(0);
    EXPECT_EQ(maxSize(*store), 1u);

    store->evictOne();
    EXPECT_EQ(store->size(), 0u);

    constexpr size_t kInsertCount = 3;
    for (size_t i = 0; i < kInsertCount; ++i) {
        const std::string key = "zero-" + std::to_string(i);
        auto ep = std::make_shared<RdmaEndPoint>();
        insertActive(*store, key, ep);
        EXPECT_EQ(store->size(), 1u);
        EXPECT_EQ(store->get(key), ep);
    }

    EXPECT_EQ(waitingListSize(*store), kInsertCount - 1);
    store->reclaim();
    EXPECT_EQ(waitingListSize(*store), 0u);
    EXPECT_EQ(store->clear(), 0);
}

TEST_P(EndpointStoreTest, EvictingHeadEntryLeavesHandValidForNextEviction) {
    if (GetParam() != StoreType::SIEVE) {
        GTEST_SKIP();
    }

    auto store = makeStore(2);
    auto& sieve = static_cast<SIEVEEndpointStore&>(*store);

    auto ep0 = std::make_shared<RdmaEndPoint>();
    auto ep1 = std::make_shared<RdmaEndPoint>();
    auto ep2 = std::make_shared<RdmaEndPoint>();
    auto ep3 = std::make_shared<RdmaEndPoint>();

    insertActive(*store, "k0", ep0);
    EXPECT_EQ(store->get("k0"), ep0);  // Mark tail visited.
    insertActive(*store, "k1", ep1);   // Head is unvisited: list is [k1, k0].

    // Evicting k1 (fifo_list_.begin()) resets hand_ to std::nullopt.
    insertActive(*store, "k2", ep2);
    EXPECT_EQ(store->size(), 2u);
    EXPECT_EQ(store->get("k1"), nullptr);
    EXPECT_EQ(store->get("k2"), ep2);
    EXPECT_NE(store->get("k0"), nullptr);
    EXPECT_FALSE(EndpointStoreTestAccess::hasHand(sieve));

    // Subsequent eviction restarts from tail cleanly without dangling hand_.
    insertActive(*store, "k3", ep3);
    EXPECT_EQ(store->size(), 2u);
    EXPECT_EQ(store->get("k3"), ep3);

    store->reclaim();
    EXPECT_EQ(waitingListSize(*store), 0u);
    EXPECT_EQ(store->clear(), 0);
}

INSTANTIATE_TEST_SUITE_P(AllStoreTypes, EndpointStoreTest,
                         testing::Values(StoreType::FIFO, StoreType::SIEVE));

}  // namespace
}  // namespace tent
}  // namespace mooncake
