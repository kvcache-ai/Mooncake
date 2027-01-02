#pragma once

#include <array>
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

class HashStrategy;
class HybridIndex;
struct GroupMutation;
struct SourceLayout;

struct RegistrationResult {
    bool inserted = false;
    // This call created the context, so a failed setup can discard it.
    bool created_context = false;
    std::string error;
};

// Compact inline-first interleaved bitset across the 3 per-engine storage
// tiers (device, cpu_local, disk_engine), indexed by dense per-context engine
// slot IDs. Avoids heap allocation when a context tracks 64 or fewer
// (instance, dp_rank) endpoints, and stores overflow words in a single
// interleaved vector so multi-word queries fetch all three tiers together.
struct TierSlotBitset {
    static constexpr size_t kDevice = 0;
    static constexpr size_t kCpuLocal = 1;
    static constexpr size_t kDiskEngine = 2;
    static constexpr size_t kTierCount = 3;
    using WordGroup = std::array<uint64_t, kTierCount>;

    WordGroup inline_masks{};
    std::vector<WordGroup> extra_words;

    void Set(size_t tier, uint32_t slot) {
        if (slot < 64) {
            inline_masks[tier] |= (uint64_t{1} << slot);
            return;
        }
        const size_t idx = static_cast<size_t>(slot >> 6) - 1;
        if (idx >= extra_words.size()) {
            extra_words.resize(idx + 1, WordGroup{});
        }
        extra_words[idx][tier] |= (uint64_t{1} << (slot & 63));
    }

    void Clear(size_t tier, uint32_t slot) {
        if (slot < 64) {
            inline_masks[tier] &= ~(uint64_t{1} << slot);
            return;
        }
        const size_t idx = static_cast<size_t>(slot >> 6) - 1;
        if (idx < extra_words.size()) {
            extra_words[idx][tier] &= ~(uint64_t{1} << (slot & 63));
            if (idx + 1 == extra_words.size()) {
                TrimTrailingEmptyWords();
            }
        }
    }

    void ClearAllTiers(uint32_t slot) {
        if (slot < 64) {
            const uint64_t keep = ~(uint64_t{1} << slot);
            for (size_t t = 0; t < kTierCount; ++t) {
                inline_masks[t] &= keep;
            }
            return;
        }
        const size_t idx = static_cast<size_t>(slot >> 6) - 1;
        if (idx < extra_words.size()) {
            const uint64_t keep = ~(uint64_t{1} << (slot & 63));
            for (size_t t = 0; t < kTierCount; ++t) {
                extra_words[idx][t] &= keep;
            }
            if (idx + 1 == extra_words.size()) {
                TrimTrailingEmptyWords();
            }
        }
    }

    bool Test(size_t tier, uint32_t slot) const {
        if (slot < 64) {
            return (inline_masks[tier] & (uint64_t{1} << slot)) != 0;
        }
        const size_t idx = static_cast<size_t>(slot >> 6) - 1;
        return idx < extra_words.size() &&
               (extra_words[idx][tier] & (uint64_t{1} << (slot & 63))) != 0;
    }

    const WordGroup& Words(size_t word_idx) const {
        static constexpr WordGroup kZeroGroup{};
        if (word_idx == 0) {
            return inline_masks;
        }
        const size_t idx = word_idx - 1;
        return idx < extra_words.size() ? extra_words[idx] : kZeroGroup;
    }

    uint64_t Word(size_t tier, size_t word_idx) const {
        return Words(word_idx)[tier];
    }

    size_t WordCount() const {
        if (!extra_words.empty()) {
            return 1 + extra_words.size();
        }
        return IsZeroGroup(inline_masks) ? 0 : 1;
    }

    bool Empty() const {
        return IsZeroGroup(inline_masks) && extra_words.empty();
    }

    bool HasAny(size_t tier) const {
        if (inline_masks[tier] != 0) {
            return true;
        }
        for (const auto& group : extra_words) {
            if (group[tier] != 0) {
                return true;
            }
        }
        return false;
    }

   private:
    static constexpr bool IsZeroGroup(const WordGroup& group) {
        return (group[0] | group[1] | group[2]) == 0;
    }

    void TrimTrailingEmptyWords() {
        while (!extra_words.empty() && IsZeroGroup(extra_words.back())) {
            extra_words.pop_back();
        }
    }
};

struct BlockPresence {
    static constexpr size_t kDeviceMaskTier = TierSlotBitset::kDevice;
    static constexpr size_t kCpuLocalMaskTier = TierSlotBitset::kCpuLocal;
    static constexpr size_t kDiskEngineMaskTier = TierSlotBitset::kDiskEngine;

    std::set<EngineOwner> device_owners;
    std::set<EngineOwner> cpu_local_owners;
    // vLLM CPU-tier store announcements per owner. vLLM's offloading
    // connector re-announces a hash once per chunk that contains it and fans a
    // chunk eviction out to all of the chunk's hashes, so an owner leaves
    // cpu_local_owners only when its last announcement is removed.
    std::map<EngineOwner, uint32_t> cpu_local_refs;
    std::set<SharedObjectOwner> cpu_share_owners;
    std::set<TierOwner> disk_owners;

    // Query-side bitset acceleration maintained in lockstep with the owner
    // sets above under ContextState::mutex. Invariant per (tier, slot):
    //   stream_count == 0  <=>  bit == 0 and key absent from multi_stream_refs
    //   stream_count == 1  <=>  bit == 1 and key absent from multi_stream_refs
    //   stream_count >= 2  <=>  bit == 1 and multi_stream_refs[key] == count
    TierSlotBitset tier_masks;
    uint32_t shared_disk_count = 0;
    std::unique_ptr<std::unordered_map<uint64_t, uint32_t>> multi_stream_refs;

    static uint64_t MultiStreamKey(size_t tier, uint32_t slot) {
        return (static_cast<uint64_t>(tier) << 32) | slot;
    }

    void AddEngineSlot(size_t tier, uint32_t slot) {
        if (!tier_masks.Test(tier, slot)) {
            tier_masks.Set(tier, slot);
            return;
        }
        if (!multi_stream_refs) {
            multi_stream_refs =
                std::make_unique<std::unordered_map<uint64_t, uint32_t>>();
        }
        auto [it, inserted] =
            multi_stream_refs->emplace(MultiStreamKey(tier, slot), 2U);
        if (!inserted) {
            ++it->second;
        }
    }

    void RemoveEngineSlot(size_t tier, uint32_t slot) {
        if (multi_stream_refs) {
            auto it = multi_stream_refs->find(MultiStreamKey(tier, slot));
            if (it != multi_stream_refs->end()) {
                if (--it->second == 1U) {
                    multi_stream_refs->erase(it);
                    if (multi_stream_refs->empty()) {
                        multi_stream_refs.reset();
                    }
                }
                return;
            }
        }
        tier_masks.Clear(tier, slot);
    }

    void ClearEngineSlotAllTiers(uint32_t slot) {
        tier_masks.ClearAllTiers(slot);
        if (multi_stream_refs) {
            multi_stream_refs->erase(MultiStreamKey(kDeviceMaskTier, slot));
            multi_stream_refs->erase(MultiStreamKey(kCpuLocalMaskTier, slot));
            multi_stream_refs->erase(MultiStreamKey(kDiskEngineMaskTier, slot));
            if (multi_stream_refs->empty()) {
                multi_stream_refs.reset();
            }
        }
    }

    bool Empty() const {
        return device_owners.empty() && cpu_local_owners.empty() &&
               cpu_share_owners.empty() && disk_owners.empty();
    }
};

// Default maximum number of prefixes tracked for each context; the service
// configuration (max_blocks_per_context) may override it.
constexpr size_t kDefaultMaxBlocks = 200000;
// Target occupancy ratio for a batched capacity eviction.
constexpr double kEvictTargetRatio = 0.9;

struct ContextState {
    explicit ContextState(HashProfile registered_profile,
                          size_t block_limit = kDefaultMaxBlocks);

    // Lock order is global context-map mutex, then this mutex. Code holding
    // this mutex must never reacquire the global mutex.
    mutable std::shared_mutex mutex;
    const HashProfile profile;
    // Cached immutable HashStrategy instances for kRaw queries (untagged and
    // tagged vLLM extra-key formats), avoiding per-query profile validation
    // and root-digest hex decoding.
    std::shared_ptr<const HashStrategy> raw_strategy_untagged;
    std::shared_ptr<const HashStrategy> raw_strategy_tagged;
    // Set by the first engine registration with a detected version; queries
    // use kUntagged until then.
    std::optional<VllmExtraKeyFormat> extra_key_format;
    std::map<std::string, std::set<int64_t>> instance_ranks;
    std::map<std::string, std::map<int64_t, common::PublisherKind>>
        instance_publishers;
    // Only nonzero lookahead lengths learned from vLLM events. Guarded by
    // mutex. An absent instance hashes just the tokens inside each block.
    std::map<std::string, size_t> instance_lookahead;
    // Dense per-context slot assignment for registered (instance_id, dp_rank)
    // endpoints, guarded by mutex. Unregister clears the slot from every
    // block's bitset before releasing it, trims contiguous trailing free slots
    // from next_engine_slot, and recycles the lowest free slot on re-register.
    std::map<std::string, std::map<int64_t, uint32_t>> instance_rank_slots;
    std::set<uint32_t> free_engine_slots;
    uint32_t next_engine_slot = 0;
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
    // Set before erasing an empty context from the map. Callers holding an old
    // shared_ptr must treat it as unregistered (or retry in Register and
    // BindLayout) instead of reading or mutating it.
    bool retired = false;
};

// Returns the cached immutable kRaw HashStrategy on `state` for `format`,
// falling back to CreateHashStrategy for lookahead or a missing strategy.
const HashStrategy* SelectRawHashStrategy(
    const ContextState& state, VllmExtraKeyFormat format,
    std::unique_ptr<HashStrategy>* fallback, std::string* error,
    size_t hash_lookahead_tokens = 0);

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
    // Sets *created_context when it is given and this call created the context.
    std::string BindLayout(const ContextKey& context,
                           const HashProfile& profile,
                           std::shared_ptr<const CacheLayout> layout,
                           bool* created_context = nullptr);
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
    // Erases the context if no engine is registered and no entry is indexed.
    void DiscardUnusedContext(const ContextKey& context);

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
    std::optional<RegistrationResult> RegisterWithState(
        const std::shared_ptr<ContextState>& state,
        const EngineRegistration& registration);
    std::optional<std::string> BindLayoutWithState(
        const std::shared_ptr<ContextState>& state, const HashProfile& profile,
        const std::shared_ptr<const CacheLayout>& layout);
    std::string ActivateDeploymentWithState(
        const std::shared_ptr<ContextState>& state, const HashProfile& profile,
        const SourceLayout& binding, const std::string& instance, int64_t rank);
    bool GetDeploymentWithState(const std::shared_ptr<ContextState>& state,
                                SourceLayout* binding) const;
    std::string ValidateProfileBindingWithState(
        const std::shared_ptr<ContextState>& state, const HashProfile& profile,
        const std::shared_ptr<const CacheLayout>& layout) const;
    std::string StoreEngineWithState(const std::shared_ptr<ContextState>& state,
                                     const EngineMutation& mutation);
    std::string StoreSharedWithState(const std::shared_ptr<ContextState>& state,
                                     const SharedMutation& mutation);
    std::string StoreGroupedWithState(
        const std::shared_ptr<ContextState>& state,
        const GroupMutation& mutation);
    std::map<std::string, CacheHitResult> QueryWithState(
        const std::shared_ptr<ContextState>& state, const ContextKey& context,
        std::span<const int32_t> token_ids,
        std::optional<std::string> cache_salt,
        std::optional<std::string> instance_filter) const;
    static GlobalView BuildGlobalView(
        const std::vector<std::pair<ContextKey, std::shared_ptr<ContextState>>>&
            contexts);

    // Query instances with the same hash lookahead using one chain.
    static std::map<std::string, CacheHitResult> QueryInstances(
        const std::shared_ptr<ContextState>& state, const ContextKey& context,
        std::span<const int32_t> token_ids,
        std::optional<std::string> cache_salt,
        const std::optional<std::string>& instance_filter,
        VllmExtraKeyFormat extra_key_format, size_t hash_lookahead_tokens,
        bool blocks_empty);

    mutable std::shared_mutex context_map_mutex_;
    std::unordered_map<ContextKey, std::shared_ptr<ContextState>> contexts_;
    // Set at construction and copied into each context when it is registered.
    size_t block_limit_ = kDefaultMaxBlocks;
};

}  // namespace mooncake::conductor::prefixindex
