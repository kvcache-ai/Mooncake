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

#include "tent/transport/rdma/endpoint_store.h"

#include <glog/logging.h>

#include <atomic>
#include <cassert>
#include <cstddef>
#include <memory>
#include <utility>
#include <vector>

#include "tent/common/status.h"
#include "tent/transport/rdma/context.h"
#include "tent/transport/rdma/endpoint.h"

namespace mooncake {
namespace tent {
namespace {
bool isRetired(const RdmaEndPoint& endpoint) {
    const auto status = endpoint.status();
    return status == RdmaEndPoint::EP_DESTROYING ||
           status == RdmaEndPoint::EP_DESTROYED;
}

std::shared_ptr<RdmaEndPoint> findEndpoint(
    const std::unordered_set<std::shared_ptr<RdmaEndPoint>>& endpoints,
    const RdmaEndPoint* wanted) {
    for (const auto& endpoint : endpoints)
        if (endpoint.get() == wanted) return endpoint;
    return nullptr;
}
}  // namespace

std::shared_ptr<RdmaEndPoint> FIFOEndpointStore::get(const std::string& key) {
    RWSpinlock::ReadGuard guard(endpoint_map_lock_);
    auto iter = endpoint_map_.find(key);
    if (iter != endpoint_map_.end()) {
        iter->second->noteUsed();
        return iter->second;
    }
    return nullptr;
}

std::shared_ptr<RdmaEndPoint> FIFOEndpointStore::getOrInsert(
    const std::string& key) {
    if (auto endpoint = get(key); endpoint && !isRetired(*endpoint))
        return endpoint;

    auto build_lock = build_locks_.lock(key);
    // Another thread may have built it while this one waited. Endpoints have
    // unidirectional lifecycle - if the existing one is in terminal state
    // (destroying/destroyed), remove it and create new.
    if (auto existing = get(key)) {
        if (!isRetired(*existing)) return existing;
        remove(existing.get());
    }
    auto endpoint = std::make_shared<RdmaEndPoint>();
    int ret = endpoint->construct(&context_, &context_.params().endpoint, key);
    if (ret) {
        LOG(ERROR) << "Failed to construct endpoint for key " << key;
        return nullptr;
    }
    std::vector<std::shared_ptr<RdmaEndPoint>> victims;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        while (endpoint_map_.size() >= max_size_) {
            auto victim = detachVictim();
            if (!victim) break;
            victims.push_back(std::move(victim));
        }
        endpoint_map_[key] = endpoint;
        fifo_list_.push_back(key);
        auto it = fifo_list_.end();
        fifo_map_[key] = --it;
    }
    for (auto& victim : victims) victim->beginDestroy();
    return endpoint;
}

int FIFOEndpointStore::remove(RdmaEndPoint* ep) {
    std::shared_ptr<RdmaEndPoint> removed;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        // Search for and remove the endpoint by pointer comparison
        for (auto iter = endpoint_map_.begin(); iter != endpoint_map_.end();
             ++iter) {
            if (iter->second.get() == ep) {
                removed = iter->second;
                waiting_list_.insert(removed);
                auto fifo_iter = fifo_map_[iter->first];
                fifo_list_.erase(fifo_iter);
                fifo_map_.erase(iter->first);
                endpoint_map_.erase(iter);
                break;
            }
        }
        if (!removed) removed = findEndpoint(waiting_list_, ep);
    }
    if (!removed) return -1;  // Endpoint not found
    // Callers rely on it being retired. If it was in the waiting list already,
    // whoever put it there may not have got to this point yet.
    if (!isRetired(*removed)) removed->beginDestroy();
    return 0;
}

std::shared_ptr<RdmaEndPoint> FIFOEndpointStore::detachVictim() {
    if (fifo_list_.empty()) return nullptr;
    std::string victim = fifo_list_.front();
    fifo_list_.pop_front();
    fifo_map_.erase(victim);
    auto victim_endpoint = endpoint_map_[victim];
    waiting_list_.insert(victim_endpoint);
    endpoint_map_.erase(victim);
    LOG(INFO) << victim << " evicted from FIFOEndpointStore";
    return victim_endpoint;
}

void FIFOEndpointStore::evictOne() {
    std::shared_ptr<RdmaEndPoint> victim;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        victim = detachVictim();
    }
    if (victim) victim->beginDestroy();
}

size_t FIFOEndpointStore::evictIdle(uint64_t idle_timeout_ns) {
    if (idle_timeout_ns == 0) return 0;
    const uint64_t now = RdmaEndPoint::steadyNowNs();
    std::vector<std::shared_ptr<RdmaEndPoint>> to_evict;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        for (auto iter = endpoint_map_.begin(); iter != endpoint_map_.end();) {
            const uint64_t last_used = iter->second->lastUsedTs();
            if (now < last_used || now - last_used < idle_timeout_ns ||
                iter->second->getInflightSlices() > 0) {
                ++iter;
                continue;
            }
            LOG(INFO) << "Endpoint " << iter->first
                      << " retired after being idle for "
                      << (now - last_used) / 1000000000 << "s";
            to_evict.push_back(iter->second);
            // Published under the same lock as the removal, so reclaim() can
            // never observe an endpoint that belongs to neither list.
            waiting_list_.insert(iter->second);
            auto fifo_iter = fifo_map_[iter->first];
            fifo_list_.erase(fifo_iter);
            fifo_map_.erase(iter->first);
            iter = endpoint_map_.erase(iter);
        }
    }
    // beginDestroy() may call back into reclaim() (which takes
    // endpoint_map_lock_), so it must run after the lock is released.
    for (auto& ep : to_evict) ep->beginDestroy();
    return to_evict.size();
}

void FIFOEndpointStore::evictAll() {
    std::vector<std::shared_ptr<RdmaEndPoint>> to_evict;
    {
        // An endpoint that is being built is not in the map yet, but already
        // holds the local address of before this call.
        auto build_locks = build_locks_.lockAll();
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        to_evict.reserve(endpoint_map_.size());
        for (auto& entry : endpoint_map_) {
            to_evict.push_back(entry.second);
            // Publish into waiting_list_ under the same lock: reclaim()
            // iterates waiting_list_ under endpoint_map_lock_, so inserting
            // here avoids an unsynchronized read/write on the unordered_set.
            waiting_list_.insert(entry.second);
        }
        endpoint_map_.clear();
        fifo_list_.clear();
        fifo_map_.clear();
    }
    // beginDestroy() may call back into reclaim() (which takes
    // endpoint_map_lock_), so it must run after the lock is released.
    for (auto& ep : to_evict) {
        ep->beginDestroy();
    }
    LOG(INFO) << "FIFOEndpointStore: evicted all " << to_evict.size()
              << " endpoints on port recovery";
}

void FIFOEndpointStore::reclaim() {
    std::vector<std::shared_ptr<RdmaEndPoint>> candidates;
    {
        // Only protect the waiting_list_ iteration. finishDestroy() may wait
        // for CQ drain and take the endpoint lock, so it must run after this
        // store lock has been released.
        RWSpinlock::ReadGuard guard(endpoint_map_lock_);
        candidates.reserve(waiting_list_.size());
        // Endpoints join the list just before beginDestroy() runs on them.
        for (auto& endpoint : waiting_list_)
            if (isRetired(*endpoint)) candidates.push_back(endpoint);
    }

    std::vector<std::shared_ptr<RdmaEndPoint>> to_delete;
    for (auto& endpoint : candidates) {
        if (endpoint->finishDestroy()) to_delete.push_back(endpoint);
    }
    if (to_delete.empty()) return;

    RWSpinlock::WriteGuard guard(endpoint_map_lock_);
    for (auto& endpoint : to_delete) waiting_list_.erase(endpoint);
}

size_t FIFOEndpointStore::size() { return endpoint_map_.size(); }

int FIFOEndpointStore::clear() {
    // clear() is used by RdmaContext::disable() immediately before CQs, PD and
    // the verbs context are destroyed. Merely erasing endpoint_map_ is unsafe:
    // an endpoint retained by an external shared_ptr could otherwise run its
    // destructor later and access an already-destroyed RdmaContext.
    std::vector<std::shared_ptr<RdmaEndPoint>> endpoints;
    {
        auto build_locks = build_locks_.lockAll();
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        // Detach both published and already-retiring endpoints atomically.
        // After this point no lookup can acquire one of these endpoints.
        endpoints.reserve(endpoint_map_.size() + waiting_list_.size());
        for (auto& entry : endpoint_map_) endpoints.push_back(entry.second);
        for (auto& endpoint : waiting_list_) endpoints.push_back(endpoint);
        endpoint_map_.clear();
        waiting_list_.clear();
        fifo_list_.clear();
        fifo_map_.clear();
    }
    // Do not call endpoint methods while holding endpoint_map_lock_: endpoint
    // destruction also unregisters its notification QP and takes endpoint
    // locks. Keeping verbs teardown outside the Store lock both shortens the
    // critical section and avoids introducing a Store/Endpoint lock cycle.
    //
    // Context shutdown has already stopped workers, so the normal two-phase
    // waiting-list path cannot drain CQ flush completions. Force synchronous
    // deconstruction here, before RdmaContext destroys its CQs and PD.
    // deconstruct() is idempotent, so external shared_ptr owners may release
    // the already-deconstructed endpoint later without touching verbs again.
    std::vector<std::shared_ptr<RdmaEndPoint>> failed;
    for (auto& endpoint : endpoints) {
        if (endpoint->deconstruct()) failed.push_back(endpoint);
    }
    if (failed.empty()) return 0;

    RWSpinlock::WriteGuard guard(endpoint_map_lock_);
    waiting_list_.insert(failed.begin(), failed.end());
    return -1;
}

std::shared_ptr<RdmaEndPoint> SIEVEEndpointStore::get(const std::string& key) {
    RWSpinlock::ReadGuard guard(endpoint_map_lock_);
    auto iter = endpoint_map_.find(key);
    if (iter != endpoint_map_.end()) {
        iter->second.second.store(true, std::memory_order_relaxed);
        iter->second.first->noteUsed();
        return iter->second.first;
    }
    return nullptr;
}

std::shared_ptr<RdmaEndPoint> SIEVEEndpointStore::getOrInsert(
    const std::string& key) {
    if (auto endpoint = get(key); endpoint && !isRetired(*endpoint))
        return endpoint;

    auto build_lock = build_locks_.lock(key);
    // Another thread may have built it while this one waited. Endpoints have
    // unidirectional lifecycle - if the existing one is in terminal state
    // (destroying/destroyed), remove it and create new.
    if (auto existing = get(key)) {
        if (!isRetired(*existing)) return existing;
        remove(existing.get());
    }
    auto endpoint = std::make_shared<RdmaEndPoint>();
    int ret = endpoint->construct(&context_, &context_.params().endpoint, key);
    if (ret) {
        LOG(ERROR) << "Failed to construct endpoint for key " << key;
        return nullptr;
    }
    std::vector<std::shared_ptr<RdmaEndPoint>> victims;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        while (endpoint_map_.size() >= max_size_) {
            auto victim = detachVictim();
            if (!victim) break;
            victims.push_back(std::move(victim));
        }
        endpoint_map_[key] = std::make_pair(endpoint, false);
        fifo_list_.push_front(key);
        fifo_map_[key] = fifo_list_.begin();
    }
    for (auto& victim : victims) victim->beginDestroy();
    return endpoint;
}

int SIEVEEndpointStore::remove(RdmaEndPoint* ep) {
    std::shared_ptr<RdmaEndPoint> removed;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        // Search for and remove the endpoint by pointer comparison
        for (auto iter = endpoint_map_.begin(); iter != endpoint_map_.end();
             ++iter) {
            if (iter->second.first.get() == ep) {
                removed = iter->second.first;
                waiting_list_len_++;
                waiting_list_.insert(removed);
                auto fifo_iter = fifo_map_[iter->first];
                if (hand_.has_value() && hand_.value() == fifo_iter) {
                    fifo_iter == fifo_list_.begin()
                        ? hand_ = std::nullopt
                        : hand_ = std::prev(fifo_iter);
                }
                fifo_list_.erase(fifo_iter);
                fifo_map_.erase(iter->first);
                endpoint_map_.erase(iter);
                break;
            }
        }
        if (!removed) removed = findEndpoint(waiting_list_, ep);
    }
    if (!removed) return -1;  // Endpoint not found
    // Callers rely on it being retired. If it was in the waiting list already,
    // whoever put it there may not have got to this point yet.
    if (!isRetired(*removed)) removed->beginDestroy();
    return 0;
}

std::shared_ptr<RdmaEndPoint> SIEVEEndpointStore::detachVictim() {
    if (fifo_list_.empty()) return nullptr;
    auto o = hand_.has_value() ? hand_.value() : --fifo_list_.end();
    std::string victim;
    while (true) {
        victim = *o;
        if (endpoint_map_[victim].second.load(std::memory_order_relaxed)) {
            endpoint_map_[victim].second.store(false,
                                               std::memory_order_relaxed);
            o = (o == fifo_list_.begin() ? --fifo_list_.end() : std::prev(o));
        } else {
            break;
        }
    }
    hand_ = (o == fifo_list_.begin() ? --fifo_list_.end() : std::prev(o));
    fifo_list_.erase(o);
    fifo_map_.erase(victim);
    auto victim_instance = endpoint_map_[victim].first;
    waiting_list_len_++;
    waiting_list_.insert(victim_instance);
    endpoint_map_.erase(victim);
    LOG(INFO) << "Endpoint " << victim << " has been evicted";
    return victim_instance;
}

void SIEVEEndpointStore::evictOne() {
    std::shared_ptr<RdmaEndPoint> victim;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        victim = detachVictim();
    }
    if (victim) victim->beginDestroy();
}

size_t SIEVEEndpointStore::evictIdle(uint64_t idle_timeout_ns) {
    if (idle_timeout_ns == 0) return 0;
    const uint64_t now = RdmaEndPoint::steadyNowNs();
    std::vector<std::shared_ptr<RdmaEndPoint>> to_evict;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        for (auto iter = endpoint_map_.begin(); iter != endpoint_map_.end();) {
            const uint64_t last_used = iter->second.first->lastUsedTs();
            if (now < last_used || now - last_used < idle_timeout_ns ||
                iter->second.first->getInflightSlices() > 0) {
                ++iter;
                continue;
            }
            LOG(INFO) << "Endpoint " << iter->first
                      << " retired after being idle for "
                      << (now - last_used) / 1000000000 << "s";
            to_evict.push_back(iter->second.first);
            waiting_list_len_++;
            waiting_list_.insert(iter->second.first);
            // Keep the SIEVE hand on a surviving entry, exactly as remove()
            // does: it indexes into fifo_list_ and must not dangle.
            auto fifo_iter = fifo_map_[iter->first];
            if (hand_.has_value() && hand_.value() == fifo_iter) {
                fifo_iter == fifo_list_.begin() ? hand_ = std::nullopt
                                                : hand_ = std::prev(fifo_iter);
            }
            fifo_list_.erase(fifo_iter);
            fifo_map_.erase(iter->first);
            iter = endpoint_map_.erase(iter);
        }
    }
    for (auto& ep : to_evict) ep->beginDestroy();
    return to_evict.size();
}

void SIEVEEndpointStore::evictAll() {
    std::vector<std::shared_ptr<RdmaEndPoint>> to_evict;
    {
        // An endpoint that is being built is not in the map yet, but already
        // holds the local address of before this call.
        auto build_locks = build_locks_.lockAll();
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        to_evict.reserve(endpoint_map_.size());
        for (auto& entry : endpoint_map_) {
            to_evict.push_back(entry.second.first);
            // Publish into waiting_list_ under the same lock: reclaim()
            // iterates waiting_list_ under endpoint_map_lock_, so inserting
            // here avoids an unsynchronized read/write on the unordered_set.
            waiting_list_.insert(entry.second.first);
            waiting_list_len_.fetch_add(1, std::memory_order_relaxed);
        }
        endpoint_map_.clear();
        fifo_list_.clear();
        fifo_map_.clear();
        hand_ = std::nullopt;
    }
    for (auto& ep : to_evict) {
        ep->beginDestroy();
    }
    LOG(INFO) << "SIEVEEndpointStore: evicted all " << to_evict.size()
              << " endpoints on port recovery";
}

void SIEVEEndpointStore::reclaim() {
    if (waiting_list_len_.load(std::memory_order_relaxed) == 0) return;

    std::vector<std::shared_ptr<RdmaEndPoint>> candidates;
    {
        // Only protect the waiting_list_ iteration. finishDestroy() may wait
        // for CQ drain and take the endpoint lock, so it must run after this
        // store lock has been released.
        RWSpinlock::ReadGuard guard(endpoint_map_lock_);
        candidates.reserve(waiting_list_.size());
        // Endpoints join the list just before beginDestroy() runs on them.
        for (auto& endpoint : waiting_list_)
            if (isRetired(*endpoint)) candidates.push_back(endpoint);
    }

    std::vector<std::shared_ptr<RdmaEndPoint>> to_delete;
    for (auto& endpoint : candidates) {
        if (endpoint->finishDestroy()) to_delete.push_back(endpoint);
    }
    if (to_delete.empty()) return;

    size_t erased = 0;
    RWSpinlock::WriteGuard guard(endpoint_map_lock_);
    for (auto& endpoint : to_delete) erased += waiting_list_.erase(endpoint);
    waiting_list_len_.fetch_sub(erased, std::memory_order_relaxed);
}

size_t SIEVEEndpointStore::size() { return endpoint_map_.size(); }

int SIEVEEndpointStore::clear() {
    // Terminal shutdown semantics are intentionally different from normal
    // SIEVE eviction: remove()/evictOne() retire endpoints asynchronously,
    // while clear() must release all verbs objects before their parent
    // RdmaContext tears down CQs, PD and the device context.
    std::vector<std::shared_ptr<RdmaEndPoint>> endpoints;
    {
        auto build_locks = build_locks_.lockAll();
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        // Take a strong-reference snapshot and make the Store empty in one
        // critical section. This prevents concurrent lookup from observing a
        // partially-cleared cache or returning an endpoint being destroyed.
        endpoints.reserve(endpoint_map_.size() + waiting_list_.size());
        for (auto& entry : endpoint_map_)
            endpoints.push_back(entry.second.first);
        for (auto& endpoint : waiting_list_) endpoints.push_back(endpoint);
        endpoint_map_.clear();
        waiting_list_.clear();
        waiting_list_len_.store(0, std::memory_order_relaxed);
        fifo_list_.clear();
        fifo_map_.clear();
        hand_ = std::nullopt;
    }
    // Run verbs operations outside endpoint_map_lock_. Workers are already
    // stopped, so waiting for asynchronous CQ-driven reclaim is impossible;
    // synchronously deconstruct each endpoint instead. The operation is
    // idempotent, allowing outstanding external shared_ptr references to die
    // safely after the Store and Context have gone away.
    std::vector<std::shared_ptr<RdmaEndPoint>> failed;
    for (auto& endpoint : endpoints) {
        if (endpoint->deconstruct()) failed.push_back(endpoint);
    }
    if (failed.empty()) return 0;

    RWSpinlock::WriteGuard guard(endpoint_map_lock_);
    waiting_list_.insert(failed.begin(), failed.end());
    waiting_list_len_.store(waiting_list_.size(), std::memory_order_relaxed);
    return -1;
}
}  // namespace tent
}  // namespace mooncake
