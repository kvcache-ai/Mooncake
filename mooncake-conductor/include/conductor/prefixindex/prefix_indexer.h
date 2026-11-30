#pragma once

#include <cstddef>
#include <cstdint>
#include <list>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <shared_mutex>
#include <span>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "conductor/prefixindex/types.h"

namespace mooncake::conductor::prefixindex {

class HybridIndex;
struct GroupMutation;
struct SourceLayout;

struct RegistrationResult {
    bool inserted = false;
    std::string error;
};

struct BlockPresence {
    std::set<EngineOwner> device_owners;
    std::set<EngineOwner> cpu_local_owners;
    // vLLM CPU-tier store announcements per owner. vLLM's offloading
    // connector re-announces a hash once per chunk that contains it and fans a
    // chunk eviction out to all of the chunk's hashes, so an owner leaves
    // cpu_local_owners only when its last announcement is removed.
    std::map<EngineOwner, uint32_t> cpu_local_refs;
    std::set<SharedObjectOwner> cpu_share_owners;
    std::set<TierOwner> disk_owners;

    bool Empty() const {
        return device_owners.empty() && cpu_local_owners.empty() &&
               cpu_share_owners.empty() && disk_owners.empty();
    }
};

struct EngineRankPolicy {
    common::PublisherKind publisher_kind;
    std::optional<common::SharedBackendIds> shared_backend_ids;

    bool CanAccessSharedBackend(const std::string& backend_id) const {
        return !shared_backend_ids || shared_backend_ids->contains(backend_id);
    }

    bool HasAccessibleSharedOwner(
        const std::set<SharedObjectOwner>& owners) const {
        // Keep unrestricted queries and vLLM CPU writes on the cheap
        // existing owner-presence check.
        return !shared_backend_ids
                   ? !owners.empty()
                   : HasScopedSharedOwner(*shared_backend_ids, owners);
    }

    bool operator==(const EngineRankPolicy&) const = default;

   private:
    static bool HasScopedSharedOwner(const common::SharedBackendIds& ids,
                                     const std::set<SharedObjectOwner>& owners);
};

// Default maximum number of prefixes tracked for each context; the service
// configuration (max_blocks_per_context) may override it.
constexpr size_t kDefaultMaxBlocks = 200000;
// Target occupancy ratio for a batched capacity eviction.
constexpr double kEvictTargetRatio = 0.9;

struct ContextState {
    explicit ContextState(HashProfile registered_profile,
                          size_t block_limit = kDefaultMaxBlocks)
        : profile(std::move(registered_profile)), max_blocks(block_limit) {}

    // Lock order is global context-map mutex, then this mutex. Code holding
    // this mutex must never reacquire the global mutex.
    mutable std::shared_mutex mutex;
    const HashProfile profile;
    std::map<std::string, std::set<int64_t>> instance_ranks;
    std::map<std::string, std::map<int64_t, EngineRankPolicy>>
        instance_policies;
    std::unordered_map<ProjectedPrefix, BlockPresence> blocks;

    // Store order: newest prefix at the front, oldest at the back. Query does
    // not update this order, so read-only queries can keep a shared lock.
    std::list<ProjectedPrefix> write_order;
    std::unordered_map<ProjectedPrefix, std::list<ProjectedPrefix>::iterator>
        order_pos;
    const size_t max_blocks;
    // Cumulative number of entries removed by capacity eviction.
    int64_t evicted_by_capacity = 0;
    // Allocated only for contexts requiring grouped KV matching.
    std::shared_ptr<HybridIndex> hybrid;
};

struct RankCacheHitResult {
    int64_t device = 0;
    int64_t cpu_local = 0;
    int64_t cpu_share = 0;
    int64_t disk = 0;

    bool operator==(const RankCacheHitResult&) const = default;
};

struct CacheHitResult {
    int64_t longest_match_tokens = 0;
    std::map<int64_t, int64_t> dp;
    std::map<int64_t, RankCacheHitResult> rank_matches;
    int64_t device = 0;
    int64_t cpu_local = 0;
    int64_t cpu_share = 0;
    int64_t disk = 0;

    bool operator==(const CacheHitResult&) const = default;
};

struct ContextView {
    ContextKey context;
    HashProfile profile;
    std::map<std::string, std::set<int64_t>> instance_ranks;
    size_t prefix_count = 0;
};

struct GlobalView {
    int32_t context_count = 0;
    std::vector<ContextView> contexts;
};

class PrefixCacheTable {
   public:
    PrefixCacheTable() = default;
    // Per-context block limit; zero disables capacity eviction.
    explicit PrefixCacheTable(size_t block_limit) : block_limit_(block_limit) {}
    PrefixCacheTable(const PrefixCacheTable&) = delete;
    PrefixCacheTable& operator=(const PrefixCacheTable&) = delete;

    static RegistrationResult ValidateRegistration(
        const EngineRegistration& registration);

    RegistrationResult Register(const EngineRegistration& registration);
    std::string BindLayout(const ContextKey& context,
                           const HashProfile& profile,
                           std::shared_ptr<const CacheLayout> layout);
    std::string ActivateDeployment(const ContextKey& context,
                                   const HashProfile& profile,
                                   const SourceLayout& binding,
                                   const std::string& instance, int64_t rank);
    bool GetDeployment(const ContextKey& context, SourceLayout* binding) const;
    std::string ValidateProfileBinding(
        const ContextKey& context, const HashProfile& profile,
        std::shared_ptr<const CacheLayout> layout = nullptr) const;
    std::string Unregister(const ContextKey& context,
                           const std::string& instance_id, int64_t dp_rank);

    std::string StoreEngine(const EngineMutation& mutation);
    std::string RemoveEngine(const EngineMutation& mutation);
    std::string ClearEngine(const EngineClear& clear);

    std::string StoreShared(const SharedMutation& mutation);
    std::string RemoveShared(const SharedMutation& mutation);
    std::string ClearShared(const SharedClear& clear);

    std::string StoreGrouped(const GroupMutation& mutation);
    std::string RemoveGrouped(const GroupMutation& mutation);
    std::string ClearGroupedSource(
        const ContextKey& context, const std::string& source,
        const std::optional<std::string>& backend = std::nullopt);

    std::map<std::string, CacheHitResult> Query(
        const ContextKey& context, std::span<const int32_t> token_ids,
        std::optional<std::string> cache_salt = std::nullopt,
        std::optional<std::string> instance_filter = std::nullopt) const;

    GlobalView GetGlobalView() const;

   private:
    friend class PrefixCacheTableTestPeer;

    std::shared_ptr<ContextState> LoadContextState(
        const ContextKey& context) const;

    mutable std::shared_mutex context_map_mutex_;
    std::unordered_map<ContextKey, std::shared_ptr<ContextState>> contexts_;
    // Set at construction and copied into each context when it is registered.
    size_t block_limit_ = kDefaultMaxBlocks;
};

}  // namespace mooncake::conductor::prefixindex
