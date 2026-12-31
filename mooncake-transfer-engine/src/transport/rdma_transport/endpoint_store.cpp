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

#include "transport/rdma_transport/endpoint_store.h"

#include <glog/logging.h>

#include <atomic>
#include <cassert>
#include <cstddef>
#include <memory>
#include <utility>

#include "config.h"
#include "transport/rdma_transport/rdma_context.h"
#include "transport/rdma_transport/rdma_endpoint.h"

namespace mooncake {
std::shared_ptr<RdmaEndPoint> FIFOEndpointStore::getEndpoint(
    const std::string &peer_nic_path) {
    RWSpinlock::ReadGuard guard(endpoint_map_lock_);
    auto iter = endpoint_map_.find(peer_nic_path);
    if (iter != endpoint_map_.end()) return iter->second;
    return nullptr;
}

std::shared_ptr<RdmaEndPoint> FIFOEndpointStore::getEndpointByPtr(
    const RdmaEndPoint *endpoint_ptr) {
    RWSpinlock::ReadGuard guard(endpoint_map_lock_);
    auto ptr_iter = ptr_to_path_.find(endpoint_ptr);
    if (ptr_iter != ptr_to_path_.end()) {
        auto map_iter = endpoint_map_.find(ptr_iter->second);
        if (map_iter != endpoint_map_.end()) return map_iter->second;
    }
    for (auto &endpoint : waiting_list_) {
        if (endpoint.get() == endpoint_ptr) return endpoint;
    }
    return nullptr;
}

std::shared_ptr<RdmaEndPoint> FIFOEndpointStore::insertEndpoint(
    const std::string &peer_nic_path, RdmaContext *context, ibv_cq *cq) {
    {
        std::shared_ptr<RdmaEndPoint> existing;
        {
            RWSpinlock::ReadGuard guard(endpoint_map_lock_);
            auto iter = endpoint_map_.find(peer_nic_path);
            if (iter != endpoint_map_.end()) {
                existing = iter->second;
            }
        }
        if (existing) {
            LOG(INFO) << "Endpoint " << peer_nic_path
                      << " already exists in FIFOEndpointStore";
            return existing;
        }
    }
    if (!cq) {
        LOG(ERROR) << "Cannot insert endpoint " << peer_nic_path
                   << ": completion queue is null";
        return nullptr;
    }

    // Allocate and construct QP resources outside endpoint_map_lock_ so
    // blocking ibv_create_qp() and RdmaEndPoint::lock_ never stall concurrent
    // getEndpoint() readers.
    auto endpoint = std::make_shared<RdmaEndPoint>(*context);
    if (!endpoint) {
        LOG(ERROR) << "Failed to allocate memory for RdmaEndPoint";
        return nullptr;
    }
    auto &config = globalConfig();
    int ret = endpoint->construct(cq, config.num_qp_per_ep, config.max_sge,
                                  config.max_wr, config.max_inline);
    if (ret) return nullptr;
    endpoint->setPeerNicPath(peer_nic_path);

    // Declare local holders before WriteGuard so evicted endpoints and any
    // losing endpoint from a concurrent insert race are destroyed outside the
    // lock.
    std::shared_ptr<RdmaEndPoint> existing;
    std::vector<std::shared_ptr<RdmaEndPoint>> evicted;
    std::vector<std::string> evicted_paths;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        auto iter = endpoint_map_.find(peer_nic_path);
        if (iter != endpoint_map_.end()) {
            existing = iter->second;
        } else {
            while (endpoint_map_.size() >= max_size_) {
                std::string victim_path;
                auto victim = evictEndpointLocked(&victim_path);
                if (!victim) break;
                evicted.push_back(std::move(victim));
                evicted_paths.push_back(std::move(victim_path));
            }
            endpoint_map_[peer_nic_path] = endpoint;
            ptr_to_path_[endpoint.get()] = peer_nic_path;
            fifo_list_.push_back(peer_nic_path);
            auto it = fifo_list_.end();
            fifo_map_[peer_nic_path] = --it;
        }
    }

    if (existing) {
        LOG(INFO) << "Endpoint " << peer_nic_path
                  << " already exists in FIFOEndpointStore";
        // Local `endpoint` is destroyed on return, outside endpoint_map_lock_.
        return existing;
    }
    for (size_t i = 0; i < evicted.size(); ++i) {
        LOG(INFO) << evicted_paths[i] << " evicted";
        evicted[i]->beginDestroy();
    }
    return endpoint;
}

int FIFOEndpointStore::deleteEndpoint(const std::string &peer_nic_path) {
    std::shared_ptr<RdmaEndPoint> to_destroy;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        auto iter = endpoint_map_.find(peer_nic_path);
        // Begin two-phase destruction: detach from active containers and move
        // into waiting_list_ under the write lock, then call beginDestroy()
        // outside the lock. Before beginDestroy() runs, the endpoint keeps
        // active_ == true and status_ != DESTROYING, so concurrent
        // reclaimEndpoint() will not prematurely reclaim it (gated by
        // RdmaEndPoint::finishDestroy()'s active_ check), while
        // getEndpointByPtr() continues to find it throughout CQ draining.
        if (iter != endpoint_map_.end()) {
            to_destroy = iter->second;
            ptr_to_path_.erase(to_destroy.get());
            if (waiting_list_.insert(to_destroy).second) {
                waiting_list_len_.fetch_add(1, std::memory_order_release);
            }
            endpoint_map_.erase(iter);
            auto fifo_iter = fifo_map_[peer_nic_path];
            fifo_list_.erase(fifo_iter);
            fifo_map_.erase(peer_nic_path);
        }
    }
    if (to_destroy) {
        to_destroy->beginDestroy();
    }
    return 0;
}

int FIFOEndpointStore::deleteEndpointByPtr(const RdmaEndPoint *endpoint_ptr,
                                           std::string *deleted_peer_nic_path) {
    std::shared_ptr<RdmaEndPoint> to_destroy;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        auto ptr_iter = ptr_to_path_.find(endpoint_ptr);
        if (ptr_iter == ptr_to_path_.end()) {
            return -1;  // Not found
        }
        std::string peer_nic_path = ptr_iter->second;
        ptr_to_path_.erase(ptr_iter);
        auto iter = endpoint_map_.find(peer_nic_path);
        if (iter == endpoint_map_.end() || iter->second.get() != endpoint_ptr) {
            return -1;
        }
        if (deleted_peer_nic_path) *deleted_peer_nic_path = peer_nic_path;
        to_destroy = iter->second;
        if (waiting_list_.insert(to_destroy).second) {
            waiting_list_len_.fetch_add(1, std::memory_order_release);
        }
        endpoint_map_.erase(iter);
        auto fifo_iter = fifo_map_[peer_nic_path];
        fifo_list_.erase(fifo_iter);
        fifo_map_.erase(peer_nic_path);
    }
    if (to_destroy) {
        to_destroy->beginDestroy();
    }
    return 0;
}

std::shared_ptr<RdmaEndPoint> FIFOEndpointStore::evictEndpointLocked(
    std::string *evicted_path) {
    if (fifo_list_.empty()) return nullptr;
    std::string victim = fifo_list_.front();
    fifo_list_.pop_front();
    fifo_map_.erase(victim);
    auto iter = endpoint_map_.find(victim);
    if (iter == endpoint_map_.end()) return nullptr;
    auto victim_endpoint = iter->second;
    ptr_to_path_.erase(victim_endpoint.get());
    if (waiting_list_.insert(victim_endpoint).second) {
        waiting_list_len_.fetch_add(1, std::memory_order_release);
    }
    endpoint_map_.erase(iter);
    if (evicted_path) *evicted_path = std::move(victim);
    return victim_endpoint;
}

void FIFOEndpointStore::evictEndpoint() {
    std::shared_ptr<RdmaEndPoint> victim;
    std::string victim_path;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        victim = evictEndpointLocked(&victim_path);
    }
    if (victim) {
        LOG(INFO) << victim_path << " evicted";
        victim->beginDestroy();
    }
}

void FIFOEndpointStore::reclaimEndpoint() {
    if (waiting_list_len_.load(std::memory_order_acquire) == 0) return;

    // Declare local containers before any lock guard so RdmaEndPoint
    // destructors always execute after endpoint_map_lock_ is released.
    std::vector<std::shared_ptr<RdmaEndPoint>> candidates;
    std::vector<std::shared_ptr<RdmaEndPoint>> to_delete;
    {
        RWSpinlock::ReadGuard guard(endpoint_map_lock_);
        if (waiting_list_.empty()) return;
        candidates.reserve(waiting_list_.size());
        for (const auto &endpoint : waiting_list_) {
            candidates.push_back(endpoint);
        }
    }

    for (auto &endpoint : candidates) {
        // Endpoints moved to waiting_list_ before their out-of-lock
        // beginDestroy() runs remain active_ == true and status_ != DESTROYING;
        // finishDestroy() returns false for them so they are not prematurely
        // reclaimed.
        if (endpoint->finishDestroy()) {
            to_delete.push_back(endpoint);
        }
    }

    if (!to_delete.empty()) {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        size_t erased = 0;
        for (const auto &endpoint : to_delete) {
            erased += waiting_list_.erase(endpoint);
        }
        if (erased > 0) {
            waiting_list_len_.fetch_sub(erased, std::memory_order_release);
        }
    }
}

size_t FIFOEndpointStore::getSize() {
    RWSpinlock::ReadGuard guard(endpoint_map_lock_);
    return endpoint_map_.size();
}

int FIFOEndpointStore::destroyQPs() {
    std::vector<std::shared_ptr<RdmaEndPoint>> endpoints;
    {
        RWSpinlock::ReadGuard guard(endpoint_map_lock_);
        endpoints.reserve(waiting_list_.size() + endpoint_map_.size());
        for (const auto &endpoint : waiting_list_) {
            endpoints.push_back(endpoint);
        }
        for (const auto &kv : endpoint_map_) {
            endpoints.push_back(kv.second);
        }
    }

    int ret = 0;
    // Always transition QPs to ERR before destroy to flush inflight WRs.
    for (auto &endpoint : endpoints) {
        endpoint->beginDestroy();
    }
    for (auto &endpoint : endpoints) {
        if (endpoint->destroyQP()) ret = -1;
    }
    return ret;
}

int FIFOEndpointStore::disconnectQPs() {
    std::vector<std::shared_ptr<RdmaEndPoint>> to_disconnect;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        to_disconnect.reserve(endpoint_map_.size());
        size_t added = 0;
        for (auto &kv : endpoint_map_) {
            to_disconnect.push_back(kv.second);
            if (waiting_list_.insert(kv.second).second) {
                ++added;
            }
        }
        if (added > 0) {
            waiting_list_len_.fetch_add(added, std::memory_order_release);
        }
        endpoint_map_.clear();
        ptr_to_path_.clear();
        fifo_list_.clear();
        fifo_map_.clear();
    }
    for (auto &endpoint : to_disconnect) {
        endpoint->beginDestroy();
    }
    return 0;
}

size_t FIFOEndpointStore::getTotalQPNumber() {
    std::vector<std::shared_ptr<RdmaEndPoint>> endpoints;
    {
        RWSpinlock::ReadGuard guard(endpoint_map_lock_);
        endpoints.reserve(endpoint_map_.size());
        for (const auto &kv : endpoint_map_) {
            endpoints.push_back(kv.second);
        }
    }
    size_t total_qps = 0;
    for (const auto &endpoint : endpoints) {
        total_qps += endpoint->getQPNumber();
    }
    return total_qps;
}

void FIFOEndpointStore::testOnlyInsertWaiting(
    std::shared_ptr<RdmaEndPoint> ep) {
    RWSpinlock::WriteGuard guard(endpoint_map_lock_);
    if (waiting_list_.insert(ep).second) {
        waiting_list_len_.fetch_add(1, std::memory_order_release);
    }
}

void FIFOEndpointStore::testOnlyInsertEndpoint(
    const std::string &peer_nic_path, std::shared_ptr<RdmaEndPoint> ep) {
    std::shared_ptr<RdmaEndPoint> replaced;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        auto existing = endpoint_map_.find(peer_nic_path);
        if (existing != endpoint_map_.end()) {
            replaced = existing->second;
            ptr_to_path_.erase(replaced.get());
            auto fifo_iter = fifo_map_.find(peer_nic_path);
            if (fifo_iter != fifo_map_.end()) {
                fifo_list_.erase(fifo_iter->second);
                fifo_map_.erase(fifo_iter);
            }
        }
        endpoint_map_[peer_nic_path] = ep;
        ptr_to_path_[ep.get()] = peer_nic_path;
        fifo_list_.push_back(peer_nic_path);
        auto it = fifo_list_.end();
        fifo_map_[peer_nic_path] = --it;
    }
}

std::shared_ptr<RdmaEndPoint> SIEVEEndpointStore::getEndpoint(
    const std::string &peer_nic_path) {
    RWSpinlock::ReadGuard guard(endpoint_map_lock_);
    auto iter = endpoint_map_.find(peer_nic_path);
    if (iter != endpoint_map_.end()) {
        iter->second.second.store(
            true, std::memory_order_relaxed);  // This is safe within read lock
                                               // because of idempotence
        return iter->second.first;
    }
    // LOG(INFO) << "Endpoint " << peer_nic_path << " not found in
    // SIEVEEndpointStore";
    return nullptr;
}

std::shared_ptr<RdmaEndPoint> SIEVEEndpointStore::getEndpointByPtr(
    const RdmaEndPoint *endpoint_ptr) {
    RWSpinlock::ReadGuard guard(endpoint_map_lock_);
    auto ptr_iter = ptr_to_path_.find(endpoint_ptr);
    if (ptr_iter != ptr_to_path_.end()) {
        auto map_iter = endpoint_map_.find(ptr_iter->second);
        if (map_iter != endpoint_map_.end()) return map_iter->second.first;
    }
    for (auto &endpoint : waiting_list_) {
        if (endpoint.get() == endpoint_ptr) return endpoint;
    }
    return nullptr;
}

std::shared_ptr<RdmaEndPoint> SIEVEEndpointStore::insertEndpoint(
    const std::string &peer_nic_path, RdmaContext *context, ibv_cq *cq) {
    {
        std::shared_ptr<RdmaEndPoint> existing;
        {
            RWSpinlock::ReadGuard guard(endpoint_map_lock_);
            auto iter = endpoint_map_.find(peer_nic_path);
            if (iter != endpoint_map_.end()) {
                existing = iter->second.first;
            }
        }
        if (existing) {
            LOG(INFO) << "Endpoint " << peer_nic_path
                      << " already exists in SIEVEEndpointStore";
            return existing;
        }
    }
    if (!cq) {
        LOG(ERROR) << "Cannot insert endpoint " << peer_nic_path
                   << ": completion queue is null";
        return nullptr;
    }

    // Allocate and construct QP resources outside endpoint_map_lock_ so
    // blocking ibv_create_qp() and RdmaEndPoint::lock_ never stall concurrent
    // getEndpoint() readers.
    auto endpoint = std::make_shared<RdmaEndPoint>(*context);
    if (!endpoint) {
        LOG(ERROR) << "Failed to allocate memory for RdmaEndPoint";
        return nullptr;
    }
    auto &config = globalConfig();
    int ret = endpoint->construct(cq, config.num_qp_per_ep, config.max_sge,
                                  config.max_wr, config.max_inline);
    if (ret) return nullptr;
    endpoint->setPeerNicPath(peer_nic_path);

    // Declare local holders before WriteGuard so evicted endpoints and any
    // losing endpoint from a concurrent insert race are destroyed outside the
    // lock.
    std::shared_ptr<RdmaEndPoint> existing;
    std::vector<std::shared_ptr<RdmaEndPoint>> evicted;
    std::vector<std::string> evicted_paths;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        auto iter = endpoint_map_.find(peer_nic_path);
        if (iter != endpoint_map_.end()) {
            existing = iter->second.first;
        } else {
            while (endpoint_map_.size() >= max_size_) {
                std::string victim_path;
                auto victim = evictEndpointLocked(&victim_path);
                if (!victim) break;
                evicted.push_back(std::move(victim));
                evicted_paths.push_back(std::move(victim_path));
            }
            endpoint_map_[peer_nic_path] = std::make_pair(endpoint, true);
            ptr_to_path_[endpoint.get()] = peer_nic_path;
            fifo_list_.push_front(peer_nic_path);
            fifo_map_[peer_nic_path] = fifo_list_.begin();
        }
    }

    if (existing) {
        LOG(INFO) << "Endpoint " << peer_nic_path
                  << " already exists in SIEVEEndpointStore";
        // Local `endpoint` is destroyed on return, outside endpoint_map_lock_.
        return existing;
    }
    for (size_t i = 0; i < evicted.size(); ++i) {
        LOG(INFO) << evicted_paths[i] << " evicted";
        evicted[i]->beginDestroy();
    }
    return endpoint;
}

int SIEVEEndpointStore::deleteEndpoint(const std::string &peer_nic_path) {
    std::shared_ptr<RdmaEndPoint> to_destroy;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        auto iter = endpoint_map_.find(peer_nic_path);
        // Begin two-phase destruction: detach from active containers and move
        // into waiting_list_ under the write lock, then call beginDestroy()
        // outside the lock. Before beginDestroy() runs, the endpoint keeps
        // active_ == true and status_ != DESTROYING, so concurrent
        // reclaimEndpoint() will not prematurely reclaim it (gated by
        // RdmaEndPoint::finishDestroy()'s active_ check), while
        // getEndpointByPtr() continues to find it throughout CQ draining.
        if (iter != endpoint_map_.end()) {
            to_destroy = iter->second.first;
            ptr_to_path_.erase(to_destroy.get());
            if (waiting_list_.insert(to_destroy).second) {
                waiting_list_len_.fetch_add(1, std::memory_order_release);
            }
            endpoint_map_.erase(iter);
            auto fifo_iter = fifo_map_[peer_nic_path];
            if (hand_.has_value() && hand_.value() == fifo_iter) {
                fifo_iter == fifo_list_.begin() ? hand_ = std::nullopt
                                                : hand_ = std::prev(fifo_iter);
            }
            fifo_list_.erase(fifo_iter);
            fifo_map_.erase(peer_nic_path);
        }
    }
    if (to_destroy) {
        to_destroy->beginDestroy();
    }
    return 0;
}

int SIEVEEndpointStore::deleteEndpointByPtr(
    const RdmaEndPoint *endpoint_ptr, std::string *deleted_peer_nic_path) {
    std::shared_ptr<RdmaEndPoint> to_destroy;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        auto ptr_iter = ptr_to_path_.find(endpoint_ptr);
        if (ptr_iter == ptr_to_path_.end()) {
            return -1;  // Not found
        }
        std::string peer_nic_path = ptr_iter->second;
        ptr_to_path_.erase(ptr_iter);
        auto iter = endpoint_map_.find(peer_nic_path);
        if (iter == endpoint_map_.end() ||
            iter->second.first.get() != endpoint_ptr) {
            return -1;
        }
        if (deleted_peer_nic_path) *deleted_peer_nic_path = peer_nic_path;
        to_destroy = iter->second.first;
        if (waiting_list_.insert(to_destroy).second) {
            waiting_list_len_.fetch_add(1, std::memory_order_release);
        }
        auto fifo_iter = fifo_map_[peer_nic_path];
        if (hand_.has_value() && hand_.value() == fifo_iter) {
            fifo_iter == fifo_list_.begin() ? hand_ = std::nullopt
                                            : hand_ = std::prev(fifo_iter);
        }
        fifo_list_.erase(fifo_iter);
        fifo_map_.erase(peer_nic_path);
        endpoint_map_.erase(iter);
    }
    if (to_destroy) {
        to_destroy->beginDestroy();
    }
    return 0;
}

std::shared_ptr<RdmaEndPoint> SIEVEEndpointStore::evictEndpointLocked(
    std::string *evicted_path) {
    if (fifo_list_.empty()) {
        return nullptr;
    }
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
    o == fifo_list_.begin() ? hand_ = std::nullopt : hand_ = std::prev(o);
    fifo_list_.erase(o);
    fifo_map_.erase(victim);
    auto iter = endpoint_map_.find(victim);
    if (iter == endpoint_map_.end()) return nullptr;
    auto victim_instance = iter->second.first;
    ptr_to_path_.erase(victim_instance.get());
    if (waiting_list_.insert(victim_instance).second) {
        waiting_list_len_.fetch_add(1, std::memory_order_release);
    }
    endpoint_map_.erase(iter);
    if (evicted_path) *evicted_path = std::move(victim);
    return victim_instance;
}

void SIEVEEndpointStore::evictEndpoint() {
    std::shared_ptr<RdmaEndPoint> victim;
    std::string victim_path;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        victim = evictEndpointLocked(&victim_path);
    }
    if (victim) {
        LOG(INFO) << victim_path << " evicted";
        victim->beginDestroy();
    }
}

void SIEVEEndpointStore::reclaimEndpoint() {
    if (waiting_list_len_.load(std::memory_order_acquire) == 0) return;

    // Declare local containers before any lock guard so RdmaEndPoint
    // destructors always execute after endpoint_map_lock_ is released.
    std::vector<std::shared_ptr<RdmaEndPoint>> candidates;
    std::vector<std::shared_ptr<RdmaEndPoint>> to_delete;
    {
        RWSpinlock::ReadGuard guard(endpoint_map_lock_);
        if (waiting_list_.empty()) return;
        candidates.reserve(waiting_list_.size());
        for (const auto &endpoint : waiting_list_) {
            candidates.push_back(endpoint);
        }
    }

    for (auto &endpoint : candidates) {
        // Endpoints moved to waiting_list_ before their out-of-lock
        // beginDestroy() runs remain active_ == true and status_ != DESTROYING;
        // finishDestroy() returns false for them so they are not prematurely
        // reclaimed.
        if (endpoint->finishDestroy()) {
            to_delete.push_back(endpoint);
        }
    }

    if (!to_delete.empty()) {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        size_t erased = 0;
        for (const auto &endpoint : to_delete) {
            erased += waiting_list_.erase(endpoint);
        }
        if (erased > 0) {
            waiting_list_len_.fetch_sub(erased, std::memory_order_release);
        }
    }
}

int SIEVEEndpointStore::destroyQPs() {
    std::vector<std::shared_ptr<RdmaEndPoint>> endpoints;
    {
        RWSpinlock::ReadGuard guard(endpoint_map_lock_);
        endpoints.reserve(waiting_list_.size() + endpoint_map_.size());
        for (const auto &endpoint : waiting_list_) {
            endpoints.push_back(endpoint);
        }
        for (const auto &kv : endpoint_map_) {
            endpoints.push_back(kv.second.first);
        }
    }

    int ret = 0;
    // Always transition QPs to ERR before destroy to flush inflight WRs.
    for (auto &endpoint : endpoints) {
        endpoint->beginDestroy();
    }
    for (auto &endpoint : endpoints) {
        if (endpoint->destroyQP()) ret = -1;
    }
    return ret;
}

int SIEVEEndpointStore::disconnectQPs() {
    std::vector<std::shared_ptr<RdmaEndPoint>> to_disconnect;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        to_disconnect.reserve(endpoint_map_.size());
        size_t added = 0;
        for (auto &kv : endpoint_map_) {
            to_disconnect.push_back(kv.second.first);
            if (waiting_list_.insert(kv.second.first).second) {
                ++added;
            }
        }
        if (added > 0) {
            waiting_list_len_.fetch_add(added, std::memory_order_release);
        }
        endpoint_map_.clear();
        ptr_to_path_.clear();
        fifo_list_.clear();
        fifo_map_.clear();
        hand_ = std::nullopt;
    }
    for (auto &endpoint : to_disconnect) {
        endpoint->beginDestroy();
    }
    return 0;
}

size_t SIEVEEndpointStore::getSize() {
    RWSpinlock::ReadGuard guard(endpoint_map_lock_);
    return endpoint_map_.size();
}

void SIEVEEndpointStore::testOnlyInsertWaiting(
    std::shared_ptr<RdmaEndPoint> ep) {
    RWSpinlock::WriteGuard guard(endpoint_map_lock_);
    if (waiting_list_.insert(ep).second) {
        waiting_list_len_.fetch_add(1, std::memory_order_release);
    }
}

void SIEVEEndpointStore::testOnlyInsertEndpoint(
    const std::string &peer_nic_path, std::shared_ptr<RdmaEndPoint> ep) {
    std::shared_ptr<RdmaEndPoint> replaced;
    {
        RWSpinlock::WriteGuard guard(endpoint_map_lock_);
        auto existing = endpoint_map_.find(peer_nic_path);
        if (existing != endpoint_map_.end()) {
            replaced = existing->second.first;
            ptr_to_path_.erase(replaced.get());
            auto fifo_iter = fifo_map_.find(peer_nic_path);
            if (fifo_iter != fifo_map_.end()) {
                if (hand_.has_value() && hand_.value() == fifo_iter->second) {
                    fifo_iter->second == fifo_list_.begin()
                        ? hand_ = std::nullopt
                        : hand_ = std::prev(fifo_iter->second);
                }
                fifo_list_.erase(fifo_iter->second);
                fifo_map_.erase(fifo_iter);
            }
        }
        endpoint_map_[peer_nic_path] = std::make_pair(ep, true);
        ptr_to_path_[ep.get()] = peer_nic_path;
        fifo_list_.push_front(peer_nic_path);
        fifo_map_[peer_nic_path] = fifo_list_.begin();
    }
}

size_t SIEVEEndpointStore::getTotalQPNumber() {
    std::vector<std::shared_ptr<RdmaEndPoint>> endpoints;
    {
        RWSpinlock::ReadGuard guard(endpoint_map_lock_);
        endpoints.reserve(endpoint_map_.size() + waiting_list_.size());
        // Snapshot active and waiting endpoints under ReadGuard, then query
        // getQPNumber() outside endpoint_map_lock_ so RdmaEndPoint::lock_ is
        // never nested under endpoint_map_lock_.
        for (const auto &kv : endpoint_map_) {
            endpoints.push_back(kv.second.first);
        }
        for (const auto &endpoint : waiting_list_) {
            endpoints.push_back(endpoint);
        }
    }
    size_t total_qps = 0;
    for (const auto &endpoint : endpoints) {
        total_qps += endpoint->getQPNumber();
    }
    return total_qps;
}

}  // namespace mooncake
