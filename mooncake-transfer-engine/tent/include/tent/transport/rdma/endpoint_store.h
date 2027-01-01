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

#ifndef TENT_ENDPOINT_STORE_H
#define TENT_ENDPOINT_STORE_H

#include <infiniband/verbs.h>

#include <array>
#include <atomic>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "context.h"
#include "endpoint.h"

using namespace mooncake;

namespace mooncake {
namespace tent {
class EndpointStoreTestAccess;

// Building an endpoint creates its queue pairs and registers a buffer, which
// takes milliseconds. A store does that outside its map lock, so that lookups
// of other peers do not wait, and holds one of these locks instead: two
// threads that need the same peer build one endpoint, not two.
class EndpointBuildLocks {
   public:
    std::unique_lock<std::mutex> lock(const std::string &key) {
        return std::unique_lock<std::mutex>(
            locks_[std::hash<std::string>{}(key) % locks_.size()]);
    }

    // Waits for every build in progress and keeps new ones from starting.
    std::vector<std::unique_lock<std::mutex>> lockAll() {
        std::vector<std::unique_lock<std::mutex>> all;
        all.reserve(locks_.size());
        for (auto &lock : locks_) all.emplace_back(lock);
        return all;
    }

   private:
    // Peers that share a lock only wait for each other's builds.
    std::array<std::mutex, 16> locks_;
};

// The map lock guards the containers only. No endpoint is built, retired or
// deconstructed under it: that calls verbs and takes the endpoint's own lock.
class EndpointStore {
   public:
    virtual std::shared_ptr<RdmaEndPoint> get(const std::string &key) = 0;

    virtual std::shared_ptr<RdmaEndPoint> getOrInsert(
        const std::string &key) = 0;

    virtual int remove(RdmaEndPoint *ep) = 0;

    // Terminal context-shutdown operation. Unlike remove()/reclaim(), clear()
    // synchronously releases every endpoint's verbs resources because workers
    // have stopped and can no longer drain CQ flush completions. Callers must
    // not use the store again after clear() returns.
    virtual int clear() = 0;

    virtual size_t size() = 0;

    // Moves one endpoint to the waiting list and begins destroying it.
    virtual void evictOne() = 0;

    // Retire every endpoint unused for longer than idle_timeout_ns, moving it
    // to the waiting list so reclaim() can release its QPs and its pinned
    // notification buffers. Independent of max_size_: capacity eviction only
    // runs when a new endpoint is inserted, which a process whose peers
    // simply leave never does again for those peers. A zero timeout disables
    // idle eviction. Returns the number of endpoints retired.
    virtual size_t evictIdle(uint64_t idle_timeout_ns) = 0;

    // Evict all endpoints: move every entry to the waiting list and begin
    // destroying it, including those that are being built when it is called.
    // Called on port recovery so that QPs that entered IBV_QPS_ERR while the
    // link was down are torn down and rebuilt on the next getOrInsert().
    virtual void evictAll() = 0;

    virtual void reclaim() = 0;
};

// FIFO
class FIFOEndpointStore : public EndpointStore {
   public:
    FIFOEndpointStore(RdmaContext &context, size_t max_size)
        : context_(context), max_size_(max_size) {}

    std::shared_ptr<RdmaEndPoint> get(const std::string &key) override;

    std::shared_ptr<RdmaEndPoint> getOrInsert(const std::string &key) override;

    int remove(RdmaEndPoint *ep) override;

    int clear() override;

    size_t size() override;

    void evictAll() override;
    void evictOne() override;
    size_t evictIdle(uint64_t idle_timeout_ns) override;
    void reclaim() override;

   private:
    friend class EndpointStoreTestAccess;

    // Takes the next victim out of the map and puts it on the waiting list.
    // The caller holds endpoint_map_lock_, and calls beginDestroy() on the
    // result after releasing it. Null if there is nothing to evict.
    std::shared_ptr<RdmaEndPoint> detachVictim();

    RdmaContext &context_;
    // Taken before endpoint_map_lock_, never while holding it.
    EndpointBuildLocks build_locks_;
    RWSpinlock endpoint_map_lock_;
    std::unordered_map<std::string, std::shared_ptr<RdmaEndPoint>>
        endpoint_map_;
    std::unordered_map<std::string, std::list<std::string>::iterator> fifo_map_;
    std::list<std::string> fifo_list_;

    std::unordered_set<std::shared_ptr<RdmaEndPoint>> waiting_list_;

    size_t max_size_;
};

// NSDI 24, similar to clock with quick demotion
class SIEVEEndpointStore : public EndpointStore {
   public:
    SIEVEEndpointStore(RdmaContext &context, size_t max_size)
        : context_(context), waiting_list_len_(0), max_size_(max_size) {}

    std::shared_ptr<RdmaEndPoint> get(const std::string &key) override;

    std::shared_ptr<RdmaEndPoint> getOrInsert(const std::string &key) override;

    int clear() override;

    size_t size() override;

    int remove(RdmaEndPoint *ep) override;
    void evictAll() override;
    void evictOne() override;
    size_t evictIdle(uint64_t idle_timeout_ns) override;
    void reclaim() override;

   private:
    friend class EndpointStoreTestAccess;

    // Takes the next victim out of the map and puts it on the waiting list.
    // The caller holds endpoint_map_lock_, and calls beginDestroy() on the
    // result after releasing it. Null if there is nothing to evict.
    std::shared_ptr<RdmaEndPoint> detachVictim();

    RdmaContext &context_;
    // Taken before endpoint_map_lock_, never while holding it.
    EndpointBuildLocks build_locks_;
    RWSpinlock endpoint_map_lock_;
    // The bool represents visited
    std::unordered_map<
        std::string, std::pair<std::shared_ptr<RdmaEndPoint>, std::atomic_bool>>
        endpoint_map_;
    std::unordered_map<std::string, std::list<std::string>::iterator> fifo_map_;
    std::list<std::string> fifo_list_;

    std::optional<std::list<std::string>::iterator> hand_;

    std::unordered_set<std::shared_ptr<RdmaEndPoint>> waiting_list_;
    std::atomic<int> waiting_list_len_;

    size_t max_size_;
};
}  // namespace tent
}  // namespace mooncake

#endif
