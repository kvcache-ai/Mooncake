#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <list>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>

#include "types.h"

namespace mooncake {

// Bounded short-lived fence recording abnormally aborted PiecePut rounds
// (target unmount, client offboarding, preemption, or timeout expiry) so late
// peers sharing the same (tenant_id, key, write_id) receive a deterministic
// error instead of silently opening a fresh incomplete round. Sharded by
// (tenant_id, key) and lock-free per shard when empty.
class AbortedPieceWriteFence {
   public:
    static constexpr size_t kShardCount = 64;
    static constexpr size_t kMaxEntries = 65536;
    static constexpr size_t kMaxEntriesPerShard = kMaxEntries / kShardCount;

    static_assert((kShardCount & (kShardCount - 1)) == 0,
                  "kShardCount must be a power of two");
    static_assert(kMaxEntriesPerShard > 0 && kMaxEntries % kShardCount == 0,
                  "kMaxEntries must be divisible by kShardCount");

    void Record(std::string_view tenant_id, std::string_view key,
                std::string_view write_id, ErrorCode reason,
                std::chrono::system_clock::time_point expires_at,
                std::chrono::system_clock::time_point now) {
        if (write_id.empty()) {
            return;
        }
        Shard& shard = shards_[ShardIndex(tenant_id, key)];
        if (expires_at <= now) {
            if (!shard.has_entries.load(std::memory_order_acquire)) {
                return;
            }
            std::lock_guard<std::mutex> lock(shard.mutex);
            PruneExpiredFrontLocked(shard, now, kMaxEntriesPerShard);
            const EntryKeyView lookup{tenant_id, key, write_id};
            if (const auto it = shard.entries.find(lookup);
                it != shard.entries.end() && it->second->expires_at <= now) {
                EraseNodeLocked(shard, it);
            }
            return;
        }

        std::lock_guard<std::mutex> lock(shard.mutex);
        PruneExpiredFrontLocked(shard, now, kMaxEntriesPerShard);
        const EntryKeyView lookup{tenant_id, key, write_id};
        if (const auto it = shard.entries.find(lookup);
            it != shard.entries.end()) {
            it->second->reason = reason;
            it->second->expires_at =
                std::max(it->second->expires_at, expires_at);
            shard.order.splice(shard.order.end(), shard.order, it->second);
            return;
        }
        if (shard.order.size() >= kMaxEntriesPerShard) {
            PruneAllExpiredLocked(shard, now);
            if (shard.order.size() >= kMaxEntriesPerShard) {
                shard.entries.erase(ViewOf(shard.order.front()));
                shard.order.pop_front();
            }
        }
        shard.order.push_back(Node{
            .tenant_id = std::string(tenant_id),
            .key = std::string(key),
            .write_id = std::string(write_id),
            .reason = reason,
            .expires_at = expires_at,
        });
        const auto node_it = std::prev(shard.order.end());
        shard.entries.emplace(ViewOf(*node_it), node_it);
        shard.has_entries.store(true, std::memory_order_release);
    }

    std::optional<ErrorCode> Find(std::string_view tenant_id,
                                  std::string_view key,
                                  std::string_view write_id,
                                  std::chrono::system_clock::time_point now) {
        if (write_id.empty()) {
            return std::nullopt;
        }
        Shard& shard = shards_[ShardIndex(tenant_id, key)];
        if (!shard.has_entries.load(std::memory_order_acquire)) {
            return std::nullopt;
        }
        std::lock_guard<std::mutex> lock(shard.mutex);
        // Bounded front-sweep so expired entries cannot pin `has_entries` true
        // forever between background expiry sweeps.
        PruneExpiredFrontLocked(shard, now, kFindPruneBudget);
        if (shard.order.empty()) {
            return std::nullopt;
        }
        const EntryKeyView lookup{tenant_id, key, write_id};
        const auto it = shard.entries.find(lookup);
        if (it == shard.entries.end()) {
            return std::nullopt;
        }
        if (it->second->expires_at <= now) {
            EraseNodeLocked(shard, it);
            return std::nullopt;
        }
        return it->second->reason;
    }

    void Prune(std::chrono::system_clock::time_point now) {
        for (auto& shard : shards_) {
            if (!shard.has_entries.load(std::memory_order_acquire)) {
                continue;
            }
            std::lock_guard<std::mutex> lock(shard.mutex);
            PruneAllExpiredLocked(shard, now);
        }
    }

   private:
    static constexpr size_t kFindPruneBudget = 16;
    struct Node {
        std::string tenant_id;
        std::string key;
        std::string write_id;
        ErrorCode reason{ErrorCode::INVALID_VERSION};
        std::chrono::system_clock::time_point expires_at{};
    };

    struct EntryKeyView {
        std::string_view tenant_id;
        std::string_view key;
        std::string_view write_id;

        bool operator<(const EntryKeyView& other) const noexcept {
            return std::tie(tenant_id, key, write_id) <
                   std::tie(other.tenant_id, other.key, other.write_id);
        }
    };

    using ListIter = std::list<Node>::iterator;
    using MapIter = std::map<EntryKeyView, ListIter>::iterator;

    struct alignas(64) Shard {
        std::atomic<bool> has_entries{false};
        std::mutex mutex;
        // Declared before `entries` so string_view keys are destroyed before
        // the owning `Node` storage.
        std::list<Node> order;
        std::map<EntryKeyView, ListIter> entries;
    };

    static EntryKeyView ViewOf(const Node& node) noexcept {
        return {node.tenant_id, node.key, node.write_id};
    }

    static size_t ShardIndex(std::string_view tenant_id,
                             std::string_view key) noexcept {
        const size_t h1 = std::hash<std::string_view>{}(tenant_id);
        const size_t h2 = std::hash<std::string_view>{}(key);
        const size_t combined =
            h1 ^ (h2 + 0x9e3779b97f4a7c15ULL + (h1 << 6) + (h1 >> 2));
        return combined & (kShardCount - 1);
    }

    static void EraseNodeLocked(Shard& shard, MapIter it) noexcept {
        const auto node_it = it->second;
        shard.entries.erase(it);
        shard.order.erase(node_it);
        if (shard.order.empty()) {
            shard.has_entries.store(false, std::memory_order_release);
        }
    }

    static void PruneExpiredFrontLocked(
        Shard& shard, std::chrono::system_clock::time_point now,
        size_t max_prune) noexcept {
        size_t pruned = 0;
        while (pruned < max_prune && !shard.order.empty() &&
               shard.order.front().expires_at <= now) {
            shard.entries.erase(ViewOf(shard.order.front()));
            shard.order.pop_front();
            ++pruned;
        }
        if (shard.order.empty()) {
            shard.has_entries.store(false, std::memory_order_release);
        }
    }

    // Full shard sweep used by background Prune() and capacity eviction so
    // non-monotonic expires_at values cannot head-of-line block expiry.
    static void PruneAllExpiredLocked(
        Shard& shard, std::chrono::system_clock::time_point now) noexcept {
        for (auto it = shard.order.begin(); it != shard.order.end();) {
            if (it->expires_at <= now) {
                shard.entries.erase(ViewOf(*it));
                it = shard.order.erase(it);
            } else {
                ++it;
            }
        }
        if (shard.order.empty()) {
            shard.has_entries.store(false, std::memory_order_release);
        }
    }

    std::array<Shard, kShardCount> shards_;
};

}  // namespace mooncake
