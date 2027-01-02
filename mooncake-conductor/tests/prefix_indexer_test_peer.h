#pragma once

#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <unordered_map>
#include <utility>
#include <vector>

#include "conductor/prefixindex/prefix_indexer.h"

namespace mooncake::conductor::prefixindex {

struct BlockPresenceSnapshot {
    std::set<EngineOwner> device_owners;
    std::set<EngineOwner> cpu_local_owners;
    std::set<SharedObjectOwner> cpu_share_owners;
    std::set<TierOwner> disk_owners;

    bool operator==(const BlockPresenceSnapshot&) const = default;
};

struct ContextStateSnapshot {
    HashProfile profile;
    std::optional<VllmExtraKeyFormat> extra_key_format;
    std::map<std::string, std::set<int64_t>> instance_ranks;
    std::map<std::string, std::map<int64_t, common::PublisherKind>>
        instance_publishers;
    std::map<std::string, size_t> instance_lookahead;
    std::unordered_map<ProjectedPrefix, BlockPresenceSnapshot> blocks;

    bool operator==(const ContextStateSnapshot&) const = default;
};

struct PrefixCacheTableSnapshot {
    std::unordered_map<ContextKey, ContextStateSnapshot> contexts;

    bool operator==(const PrefixCacheTableSnapshot&) const = default;
};

class PrefixCacheTableTestPeer {
   public:
    static bool ContextExists(const PrefixCacheTable& table,
                              const ContextKey& context) {
        return table.LoadContextState(context) != nullptr;
    }

    static std::shared_ptr<ContextState> LoadContextState(
        const PrefixCacheTable& table, const ContextKey& context) {
        return table.LoadContextState(context);
    }

    static std::string StoreSharedWithState(
        PrefixCacheTable& table, const std::shared_ptr<ContextState>& state,
        const SharedMutation& mutation) {
        return table.StoreSharedWithState(state, mutation);
    }

    static std::optional<RegistrationResult> RegisterWithState(
        PrefixCacheTable& table, const std::shared_ptr<ContextState>& state,
        const EngineRegistration& registration) {
        return table.RegisterWithState(state, registration);
    }

    static std::optional<std::string> BindLayoutWithState(
        PrefixCacheTable& table, const std::shared_ptr<ContextState>& state,
        const HashProfile& profile,
        const std::shared_ptr<const CacheLayout>& layout) {
        return table.BindLayoutWithState(state, profile, layout);
    }

    static std::string ActivateDeploymentWithState(
        PrefixCacheTable& table, const std::shared_ptr<ContextState>& state,
        const HashProfile& profile, const SourceLayout& binding,
        const std::string& instance, int64_t rank) {
        return table.ActivateDeploymentWithState(state, profile, binding,
                                                 instance, rank);
    }

    static bool GetDeploymentWithState(
        const PrefixCacheTable& table,
        const std::shared_ptr<ContextState>& state, SourceLayout* binding) {
        return table.GetDeploymentWithState(state, binding);
    }

    static std::string ValidateProfileBindingWithState(
        const PrefixCacheTable& table,
        const std::shared_ptr<ContextState>& state, const HashProfile& profile,
        const std::shared_ptr<const CacheLayout>& layout = nullptr) {
        return table.ValidateProfileBindingWithState(state, profile, layout);
    }

    static std::string StoreEngineWithState(
        PrefixCacheTable& table, const std::shared_ptr<ContextState>& state,
        const EngineMutation& mutation) {
        return table.StoreEngineWithState(state, mutation);
    }

    static std::string StoreGroupedWithState(
        PrefixCacheTable& table, const std::shared_ptr<ContextState>& state,
        const GroupMutation& mutation) {
        return table.StoreGroupedWithState(state, mutation);
    }

    static std::map<std::string, CacheHitResult> QueryWithState(
        const PrefixCacheTable& table,
        const std::shared_ptr<ContextState>& state, const ContextKey& context,
        std::span<const int32_t> token_ids,
        std::optional<std::string> cache_salt = std::nullopt,
        std::optional<std::string> instance_filter = std::nullopt) {
        return table.QueryWithState(state, context, token_ids,
                                    std::move(cache_salt),
                                    std::move(instance_filter));
    }

    static GlobalView BuildGlobalView(
        const std::vector<std::pair<ContextKey, std::shared_ptr<ContextState>>>&
            contexts) {
        return PrefixCacheTable::BuildGlobalView(contexts);
    }

    static std::unique_lock<std::shared_mutex> LockContextState(
        const PrefixCacheTable& table, const ContextKey& context) {
        auto state = table.LoadContextState(context);
        if (state == nullptr) return {};
        return std::unique_lock<std::shared_mutex>(state->mutex);
    }

    static std::optional<BlockPresenceSnapshot> Presence(
        const PrefixCacheTable& table, const ContextKey& context,
        ProjectedPrefix prefix) {
        auto state = table.LoadContextState(context);
        if (state == nullptr) return std::nullopt;

        std::shared_lock state_lock(state->mutex);
        const auto block = state->blocks.find(prefix);
        if (block == state->blocks.end()) return std::nullopt;
        return BlockPresenceSnapshot{
            block->second.device_owners, block->second.cpu_local_owners,
            block->second.cpu_share_owners, block->second.disk_owners};
    }

    // Snapshot sizes for validating order metadata invariants.
    struct OrderSizes {
        size_t write_order = 0;
        size_t order_pos = 0;
        size_t blocks = 0;
        int64_t evicted_by_capacity = 0;
    };

    static OrderSizes Order(const PrefixCacheTable& table,
                            const ContextKey& context) {
        auto state = table.LoadContextState(context);
        if (state == nullptr) return {};
        std::shared_lock state_lock(state->mutex);
        return {.write_order = state->write_order.size(),
                .order_pos = state->order_pos.size(),
                .blocks = state->blocks.size(),
                .evicted_by_capacity = state->evicted_by_capacity};
    }

    struct SlotState {
        uint32_t next_engine_slot = 0;
        std::set<uint32_t> free_engine_slots;
        std::map<std::string, std::map<int64_t, uint32_t>> instance_rank_slots;
    };

    static std::optional<SlotState> Slots(const PrefixCacheTable& table,
                                          const ContextKey& context) {
        auto state = table.LoadContextState(context);
        if (state == nullptr) return std::nullopt;
        std::shared_lock state_lock(state->mutex);
        return SlotState{state->next_engine_slot, state->free_engine_slots,
                         state->instance_rank_slots};
    }

    static std::optional<size_t> BlockExtraWords(const PrefixCacheTable& table,
                                                 const ContextKey& context,
                                                 ProjectedPrefix prefix) {
        auto state = table.LoadContextState(context);
        if (state == nullptr) return std::nullopt;
        std::shared_lock state_lock(state->mutex);
        const auto block = state->blocks.find(prefix);
        if (block == state->blocks.end()) return std::nullopt;
        return block->second.tier_masks.extra_words.size();
    }

    // Test-only capacity seam.  The per-context block limit is copied into a
    // ContextState by Register(), so it can only be changed before the first
    // registration; the lock plus the emptiness check keep that invariant.
    // Returns false when a context already exists.
    static bool SetBlockLimitBeforeRegistration(PrefixCacheTable& table,
                                                size_t block_limit) {
        std::unique_lock map_lock(table.context_map_mutex_);
        if (!table.contexts_.empty()) {
            return false;
        }
        table.block_limit_ = block_limit;
        return true;
    }

    static PrefixCacheTableSnapshot Snapshot(const PrefixCacheTable& table) {
        PrefixCacheTableSnapshot snapshot;
        std::vector<std::pair<ContextKey, std::shared_ptr<ContextState>>>
            contexts;
        {
            std::shared_lock map_lock(table.context_map_mutex_);
            contexts.reserve(table.contexts_.size());
            for (const auto& item : table.contexts_) {
                contexts.push_back(item);
            }
        }

        for (const auto& [context, state] : contexts) {
            std::shared_lock state_lock(state->mutex);
            ContextStateSnapshot state_snapshot;
            state_snapshot.profile = state->profile;
            state_snapshot.extra_key_format = state->extra_key_format;
            state_snapshot.instance_ranks = state->instance_ranks;
            state_snapshot.instance_publishers = state->instance_publishers;
            state_snapshot.instance_lookahead = state->instance_lookahead;
            for (const auto& [prefix, presence] : state->blocks) {
                state_snapshot.blocks.emplace(
                    prefix, BlockPresenceSnapshot{presence.device_owners,
                                                  presence.cpu_local_owners,
                                                  presence.cpu_share_owners,
                                                  presence.disk_owners});
            }
            snapshot.contexts.emplace(context, std::move(state_snapshot));
        }
        return snapshot;
    }
};

}  // namespace mooncake::conductor::prefixindex
