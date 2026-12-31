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

#ifndef ENDPOINT_STORE_H_
#define ENDPOINT_STORE_H_

#include <infiniband/verbs.h>

#include <atomic>
#include <memory>
#include <optional>

#include "rdma_context.h"
#include "rdma_endpoint.h"

using namespace mooncake;

namespace mooncake {
// TODO: this can be implemented in std::concept from c++20
/* TODO: A better abstraction may be used to reduce redundant codes,
for example, make "cache eviction policy" a abstract class. Currently,
cache data structure and eviction policy are put in the same class, for
different eviction policy may need different data structure
(e.g. lock-free queue for FIFO) for better performance
*/
class EndpointStore {
   public:
    virtual std::shared_ptr<RdmaEndPoint> getEndpoint(
        const std::string &peer_nic_path) = 0;
    virtual std::shared_ptr<RdmaEndPoint> getEndpointByPtr(
        const RdmaEndPoint *endpoint_ptr) = 0;
    virtual std::shared_ptr<RdmaEndPoint> insertEndpoint(
        const std::string &peer_nic_path, RdmaContext *context, ibv_cq *cq) = 0;
    virtual int deleteEndpoint(const std::string &peer_nic_path) = 0;
    // Deletes the endpoint matching endpoint_ptr (by pointer identity, under
    // the store lock -- the pointer is never dereferenced, so a stale/freed
    // pointer is safe and simply does not match). If found and
    // deleted_peer_nic_path is non-null, it is set to that endpoint's peer NIC
    // path (read from the live map key) so callers can act on the path without
    // touching the raw pointer.
    virtual int deleteEndpointByPtr(
        const RdmaEndPoint *endpoint_ptr,
        std::string *deleted_peer_nic_path = nullptr) = 0;
    // evictEndpoint(), reclaimEndpoint(), and getSize() take
    // endpoint_map_lock_; caller must not hold it (RWSpinlock is non-reentrant,
    // so recursive acquisition deadlocks).
    virtual void evictEndpoint() = 0;
    virtual void reclaimEndpoint() = 0;
    virtual size_t getSize() = 0;

    virtual int destroyQPs() = 0;
    virtual int disconnectQPs() = 0;

    // Get the total number of QPs across all endpoints
    virtual size_t getTotalQPNumber() = 0;

    // Number of endpoints awaiting reclaim (evicted or explicitly deleted but
    // not yet destructed). Exposed for tests and for operator observability.
    virtual size_t waitingListSize() const = 0;

    // Test-only: push a pre-constructed endpoint into waiting_list_ so reclaim
    // logic can be exercised without standing up an RDMA device.
    virtual void testOnlyInsertWaiting(std::shared_ptr<RdmaEndPoint> ep) = 0;
};

// FIFO
class FIFOEndpointStore : public EndpointStore {
   public:
    FIFOEndpointStore(size_t max_size)
        : waiting_list_len_(0), max_size_(max_size) {}
    std::shared_ptr<RdmaEndPoint> getEndpoint(
        const std::string &peer_nic_path) override;
    std::shared_ptr<RdmaEndPoint> getEndpointByPtr(
        const RdmaEndPoint *endpoint_ptr) override;
    std::shared_ptr<RdmaEndPoint> insertEndpoint(
        const std::string &peer_nic_path, RdmaContext *context,
        ibv_cq *cq) override;
    int deleteEndpoint(const std::string &peer_nic_path) override;
    int deleteEndpointByPtr(
        const RdmaEndPoint *endpoint_ptr,
        std::string *deleted_peer_nic_path = nullptr) override;
    void evictEndpoint() override;
    void reclaimEndpoint() override;
    size_t getSize() override;

    int destroyQPs() override;
    int disconnectQPs() override;

    size_t getTotalQPNumber() override;
    size_t waitingListSize() const override {
        return waiting_list_len_.load(std::memory_order_relaxed);
    }

    void testOnlyInsertWaiting(std::shared_ptr<RdmaEndPoint> ep) override;
    // Test-only: push a pre-constructed endpoint into the active map so
    // pointer-identity lookup/delete paths can be exercised without standing up
    // an RDMA device.
    void testOnlyInsertEndpoint(const std::string &peer_nic_path,
                                std::shared_ptr<RdmaEndPoint> ep);

   private:
    // Caller must hold write lock on endpoint_map_lock_. Removes one victim
    // from active containers, moves it to waiting_list_, and returns it so the
    // caller can invoke beginDestroy() outside the lock.
    std::shared_ptr<RdmaEndPoint> evictEndpointLocked(
        std::string *evicted_path = nullptr);

    RWSpinlock endpoint_map_lock_;
    std::unordered_map<std::string, std::shared_ptr<RdmaEndPoint>>
        endpoint_map_;
    // Reverse index from raw pointer identity to peer_nic_path for active
    // entries in endpoint_map_. Protected by endpoint_map_lock_. Never
    // dereference the key pointer.
    std::unordered_map<const RdmaEndPoint *, std::string> ptr_to_path_;
    std::unordered_map<std::string, std::list<std::string>::iterator> fifo_map_;
    std::list<std::string> fifo_list_;

    std::unordered_set<std::shared_ptr<RdmaEndPoint>> waiting_list_;
    std::atomic<size_t> waiting_list_len_;

    size_t max_size_;
};

// NSDI 24, similar to clock with quick demotion
class SIEVEEndpointStore : public EndpointStore {
   public:
    SIEVEEndpointStore(size_t max_size)
        : waiting_list_len_(0), max_size_(max_size) {}
    std::shared_ptr<RdmaEndPoint> getEndpoint(
        const std::string &peer_nic_path) override;
    std::shared_ptr<RdmaEndPoint> getEndpointByPtr(
        const RdmaEndPoint *endpoint_ptr) override;
    std::shared_ptr<RdmaEndPoint> insertEndpoint(
        const std::string &peer_nic_path, RdmaContext *context,
        ibv_cq *cq) override;
    int deleteEndpoint(const std::string &peer_nic_path) override;
    int deleteEndpointByPtr(
        const RdmaEndPoint *endpoint_ptr,
        std::string *deleted_peer_nic_path = nullptr) override;
    void evictEndpoint() override;
    void reclaimEndpoint() override;
    size_t getSize() override;

    int destroyQPs() override;
    int disconnectQPs() override;

    size_t getTotalQPNumber() override;
    size_t waitingListSize() const override {
        return waiting_list_len_.load(std::memory_order_relaxed);
    }

    void testOnlyInsertWaiting(std::shared_ptr<RdmaEndPoint> ep) override;
    // Test-only: push a pre-constructed endpoint into the active map so
    // pointer-identity lookup/delete paths can be exercised without standing up
    // an RDMA device.
    void testOnlyInsertEndpoint(const std::string &peer_nic_path,
                                std::shared_ptr<RdmaEndPoint> ep);

   private:
    // Caller must hold write lock on endpoint_map_lock_. Removes one victim
    // from active containers, moves it to waiting_list_, and returns it so the
    // caller can invoke beginDestroy() outside the lock.
    std::shared_ptr<RdmaEndPoint> evictEndpointLocked(
        std::string *evicted_path = nullptr);

    RWSpinlock endpoint_map_lock_;
    // The bool represents visited
    std::unordered_map<
        std::string, std::pair<std::shared_ptr<RdmaEndPoint>, std::atomic_bool>>
        endpoint_map_;
    // Reverse index from raw pointer identity to peer_nic_path for active
    // entries in endpoint_map_. Protected by endpoint_map_lock_. Never
    // dereference the key pointer.
    std::unordered_map<const RdmaEndPoint *, std::string> ptr_to_path_;
    std::unordered_map<std::string, std::list<std::string>::iterator> fifo_map_;
    std::list<std::string> fifo_list_;

    std::optional<std::list<std::string>::iterator> hand_;

    std::unordered_set<std::shared_ptr<RdmaEndPoint>> waiting_list_;
    std::atomic<size_t> waiting_list_len_;

    size_t max_size_;
};
}  // namespace mooncake

#endif
