// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <limits>
#include <list>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "client_service.h"

namespace mooncake {

// Process-local, Master-lease-bounded metadata cache keyed by (tenant_id, key).
// Stores standard QueryResult entries with steady_clock deadlines so physical
// addresses never leave MooncakeDistributedStore. Uses FIFO eviction on cap.
class LocationCache {
   public:
    static constexpr size_t kMaxCapacity = 1u << 20;  // 1M entries upper bound
    static constexpr size_t kEpochBuckets = 256;

    struct EpochSnapshot {
        uint64_t clear_epoch{0};
        uint64_t bucket_epoch{0};
    };

    explicit LocationCache(size_t capacity = 0)
        : capacity_(std::min(capacity, kMaxCapacity)) {
        for (auto& b : bucket_epochs_) {
            b.store(0, std::memory_order_relaxed);
        }
    }

    bool Enabled() const {
        return capacity_.load(std::memory_order_acquire) > 0;
    }

    size_t Capacity() const {
        return capacity_.load(std::memory_order_acquire);
    }

    EpochSnapshot SnapshotEpoch(std::string_view tenant_id,
                                std::string_view key) const {
        const size_t bucket = BucketIndex(tenant_id, key);
        return {clear_epoch_.load(std::memory_order_acquire),
                bucket_epochs_[bucket].load(std::memory_order_acquire)};
    }

    void SetCapacity(size_t capacity) {
        const size_t clamped = std::min(capacity, kMaxCapacity);
        std::unique_lock<std::shared_mutex> lock(mu_);
        capacity_.store(clamped, std::memory_order_release);
        while (entries_.size() > clamped) {
            EvictBackLocked();
        }
    }

    size_t Size() const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        return map_.size();
    }

    void Clear() {
        std::unique_lock<std::shared_mutex> lock(mu_);
        clear_epoch_.fetch_add(1, std::memory_order_acq_rel);
        map_.clear();
        entries_.clear();
    }

    // Pure read-only lookup under shared_lock (no container mutation).
    std::optional<QueryResult> Get(std::string_view tenant_id,
                                   std::string_view key,
                                   std::chrono::steady_clock::time_point now =
                                       std::chrono::steady_clock::now()) const {
        if (!Enabled()) {
            return std::nullopt;
        }
        std::shared_lock<std::shared_mutex> lock(mu_);
        if (map_.empty()) {
            return std::nullopt;
        }
        const std::string ck = MakeCacheKey(tenant_id, key);
        auto it = map_.find(std::string_view(ck));
        if (it == map_.end()) {
            return std::nullopt;
        }
        const auto& qr = it->second->second;
        if (now >= qr.lease_timeout) {
            return std::nullopt;
        }
        return qr;
    }

    void Put(std::string_view tenant_id, std::string_view key,
             const QueryResult& qr,
             std::chrono::steady_clock::time_point now =
                 std::chrono::steady_clock::now(),
             std::optional<EpochSnapshot> expected_epoch = std::nullopt) {
        if (!Enabled() || qr.replicas.empty() || now >= qr.lease_timeout) {
            return;
        }
        const bool has_complete = std::any_of(
            qr.replicas.begin(), qr.replicas.end(),
            [](const auto& r) { return r.status == ReplicaStatus::COMPLETE; });
        if (!has_complete) {
            return;
        }
        const auto rem = std::chrono::duration_cast<std::chrono::milliseconds>(
            qr.lease_timeout - now);
        if (rem < std::chrono::milliseconds(10)) {
            return;
        }
        const auto margin = std::min(rem / 10, std::chrono::milliseconds(500));
        if (rem <= margin) {
            return;
        }
        auto replicas_copy = qr.replicas;
        QueryResult bounded(std::move(replicas_copy), qr.lease_timeout - margin,
                            qr.object_checksum, qr.resolved_tenant_id,
                            qr.hot_cache_token, /*from_location_cache=*/true);

        const size_t bucket = BucketIndex(tenant_id, key);
        std::unique_lock<std::shared_mutex> lock(mu_);
        const size_t cap = capacity_.load(std::memory_order_acquire);
        if (cap == 0) {
            return;
        }
        if (expected_epoch.has_value() &&
            (clear_epoch_.load(std::memory_order_relaxed) !=
                 expected_epoch->clear_epoch ||
             bucket_epochs_[bucket].load(std::memory_order_relaxed) !=
                 expected_epoch->bucket_epoch)) {
            return;
        }
        std::string ck = MakeCacheKey(tenant_id, key);
        auto it = map_.find(std::string_view(ck));
        if (it != map_.end()) {
            auto node_it = it->second;
            map_.erase(it);
            entries_.erase(node_it);
        }
        entries_.emplace_front(std::move(ck), std::move(bounded));
        map_.emplace(std::string_view(entries_.front().first),
                     entries_.begin());
        while (entries_.size() > cap) {
            EvictBackLocked();
        }
    }

    void Invalidate(std::string_view tenant_id, std::string_view key) {
        if (!Enabled()) {
            return;
        }
        const size_t bucket = BucketIndex(tenant_id, key);
        std::unique_lock<std::shared_mutex> lock(mu_);
        bucket_epochs_[bucket].fetch_add(1, std::memory_order_acq_rel);
        if (map_.empty()) {
            return;
        }
        const std::string ck = MakeCacheKey(tenant_id, key);
        auto it = map_.find(std::string_view(ck));
        if (it != map_.end()) {
            auto node_it = it->second;
            map_.erase(it);
            entries_.erase(node_it);
        }
    }

    void InvalidateBatch(std::string_view tenant_id,
                         std::span<const std::string> keys) {
        if (!Enabled() || keys.empty()) {
            return;
        }
        std::unique_lock<std::shared_mutex> lock(mu_);
        for (const auto& key : keys) {
            const size_t bucket = BucketIndex(tenant_id, key);
            bucket_epochs_[bucket].fetch_add(1, std::memory_order_acq_rel);
            if (!map_.empty()) {
                const std::string ck = MakeCacheKey(tenant_id, key);
                auto it = map_.find(std::string_view(ck));
                if (it != map_.end()) {
                    auto node_it = it->second;
                    map_.erase(it);
                    entries_.erase(node_it);
                }
            }
        }
    }

    // Strict decimal parser: rejects whitespace, signs, trailing chars,
    // and overflow; clamps valid values to kMaxCapacity.
    static std::optional<size_t> ParseCapacityEnv(const char* raw) {
        if (raw == nullptr || raw[0] == '\0') {
            return std::nullopt;
        }
        for (const char* p = raw; *p != '\0'; ++p) {
            if (!std::isdigit(static_cast<unsigned char>(*p))) {
                return std::nullopt;
            }
        }
        char* end = nullptr;
        errno = 0;
        const unsigned long long val = std::strtoull(raw, &end, 10);
        if (errno != 0 || end == raw || *end != '\0' ||
            val > std::numeric_limits<size_t>::max()) {
            return std::nullopt;
        }
        return std::min(static_cast<size_t>(val), kMaxCapacity);
    }

   private:
    static size_t BucketIndex(std::string_view tenant_id,
                              std::string_view key) {
        size_t h = std::hash<std::string_view>{}(tenant_id);
        h ^= std::hash<std::string_view>{}(key) + 0x9e3779b97f4a7c15ULL +
             (h << 6) + (h >> 2);
        return h & (kEpochBuckets - 1);
    }

    // Length-prefixed key encoding prevents cross-tenant collisions even with
    // embedded NUL bytes.
    static std::string MakeCacheKey(std::string_view tenant_id,
                                    std::string_view key) {
        const uint64_t tlen = static_cast<uint64_t>(tenant_id.size());
        std::string out;
        out.resize(sizeof(tlen) + tenant_id.size() + key.size());
        std::memcpy(out.data(), &tlen, sizeof(tlen));
        if (!tenant_id.empty()) {
            std::memcpy(out.data() + sizeof(tlen), tenant_id.data(),
                        tenant_id.size());
        }
        if (!key.empty()) {
            std::memcpy(out.data() + sizeof(tlen) + tenant_id.size(),
                        key.data(), key.size());
        }
        return out;
    }

    void EvictBackLocked() {
        if (entries_.empty()) return;
        map_.erase(std::string_view(entries_.back().first));
        entries_.pop_back();
    }

    mutable std::shared_mutex mu_;
    std::atomic<size_t> capacity_{0};
    std::atomic<uint64_t> clear_epoch_{0};
    std::array<std::atomic<uint64_t>, kEpochBuckets> bucket_epochs_{};
    using ListType = std::list<std::pair<std::string, QueryResult>>;
    ListType entries_;
    std::unordered_map<std::string_view, ListType::iterator> map_;
};

}  // namespace mooncake
