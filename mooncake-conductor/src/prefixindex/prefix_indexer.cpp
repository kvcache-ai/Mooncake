#include "conductor/prefixindex/prefix_indexer.h"

#include <glog/logging.h>

#include <algorithm>
#include <array>
#include <bit>
#include <limits>
#include <mutex>
#include <utility>

#include "conductor/prefixindex/hash_strategy.h"
#include "conductor/prefixindex/hybrid_index.h"

namespace mooncake::conductor::prefixindex {

namespace {

bool MatchesLayout(const std::shared_ptr<HybridIndex>& index,
                   const std::shared_ptr<const CacheLayout>& requested) {
    if (!index || !requested) return !index && !requested;
    const auto& current = index->Layout();
    return current == *requested ||
           (!requested->unavailable_reason.empty() &&
            requested->id == current.id &&
            requested->hash_unit_tokens == current.hash_unit_tokens);
}

std::string ValidateContext(const ContextKey& context) {
    if (context.tenant_id.empty()) {
        return "tenant_id is required";
    }
    if (context.model_name.empty()) {
        return "model_name is required";
    }
    if (context.block_size <= 0) {
        return "block_size must be positive";
    }
    return "";
}

std::string ValidateLayout(const ContextKey& context,
                           int64_t effective_block_size,
                           std::optional<int64_t> cache_group) {
    if (auto error = ValidateContext(context); !error.empty()) {
        return error;
    }
    if (effective_block_size <= 0) {
        return "effective_block_size must be positive";
    }
    if (effective_block_size != context.block_size) {
        return "effective_block_size must equal ContextKey block_size";
    }
    if (cache_group.has_value() && *cache_group != 0) {
        return "only cache group 0 is supported";
    }
    return "";
}

std::string ValidateEngineOwner(const EngineOwner& owner) {
    if (owner.source_stream.empty()) {
        return "engine owner source_stream is required";
    }
    if (owner.instance_id.empty()) {
        return "engine owner instance_id is required";
    }
    if (owner.dp_rank < 0) {
        return "engine owner dp_rank must be non-negative";
    }
    return "";
}

std::string ValidateSharedOwner(const SharedObjectOwner& owner) {
    if (owner.source_stream.empty()) {
        return "shared owner source_stream is required";
    }
    if (owner.backend_id.empty()) {
        return "shared owner backend_id is required";
    }
    if (owner.object_id.empty()) {
        return "shared owner object_id is required";
    }
    return "";
}

std::string ValidateEngineMutation(const EngineMutation& mutation) {
    if (auto error =
            ValidateLayout(mutation.context, mutation.effective_block_size,
                           mutation.cache_group);
        !error.empty()) {
        return error;
    }
    if (mutation.tier != StorageTier::kDevice &&
        mutation.tier != StorageTier::kCpuLocal &&
        mutation.tier != StorageTier::kDisk) {
        return "engine mutation tier must be DEVICE, CPU_LOCAL, or DISK";
    }
    return ValidateEngineOwner(mutation.owner);
}

std::string ValidateEngineClear(const EngineClear& clear) {
    if (auto error = ValidateLayout(clear.context, clear.effective_block_size,
                                    clear.cache_group);
        !error.empty()) {
        return error;
    }
    if (clear.tier.has_value() && *clear.tier != StorageTier::kDevice &&
        *clear.tier != StorageTier::kCpuLocal &&
        *clear.tier != StorageTier::kDisk) {
        return "engine clear tier must be DEVICE, CPU_LOCAL, DISK, or omitted";
    }
    return ValidateEngineOwner(clear.owner);
}

bool IsSharedTier(StorageTier tier) {
    return tier == StorageTier::kCpuShare || tier == StorageTier::kDisk;
}

std::string ValidateSharedMutation(const SharedMutation& mutation) {
    if (auto error =
            ValidateLayout(mutation.context, mutation.effective_block_size,
                           mutation.cache_group);
        !error.empty()) {
        return error;
    }
    if (!IsSharedTier(mutation.tier)) {
        return "shared mutation tier must be CPU_SHARE or DISK";
    }
    return ValidateSharedOwner(mutation.owner);
}

std::string ValidateSharedClear(const SharedClear& clear) {
    if (auto error = ValidateLayout(clear.context, clear.effective_block_size,
                                    clear.cache_group);
        !error.empty()) {
        return error;
    }
    if (clear.tier.has_value() && !IsSharedTier(*clear.tier)) {
        return "shared clear tier must be CPU_SHARE, DISK, or omitted";
    }
    return ValidateSharedOwner(clear.owner);
}

// Remove empty blocks and their order metadata. The caller holds state.mutex.
void EraseEmptyBlocks(ContextState& state) {
    std::erase_if(state.blocks, [&state](const auto& item) {
        if (!item.second.Empty()) {
            return false;
        }
        auto pos = state.order_pos.find(item.first);
        if (pos != state.order_pos.end()) {
            state.write_order.erase(pos->second);
            state.order_pos.erase(pos);
        }
        return true;
    });
}

// Remove a prefix from the insertion-order metadata. The caller holds
// state.mutex.
void ForgetOrder(ContextState& state, ProjectedPrefix prefix) {
    auto pos = state.order_pos.find(prefix);
    if (pos != state.order_pos.end()) {
        state.write_order.erase(pos->second);
        state.order_pos.erase(pos);
    }
}

// Move a prefix to the front of the insertion-order list, adding it if absent.
// The caller holds the state write lock.
void TouchOrder(ContextState& state, ProjectedPrefix prefix) {
    auto pos = state.order_pos.find(prefix);
    if (pos != state.order_pos.end()) {
        state.write_order.splice(state.write_order.begin(), state.write_order,
                                 pos->second);
        return;
    }
    state.write_order.push_front(prefix);
    state.order_pos.emplace(prefix, state.write_order.begin());
}

// Evict oldest entries in batches until the target occupancy is reached. The
// caller holds the state write lock.
void EvictIfOverCapacity(ContextState& state) {
    if (state.max_blocks == 0 || state.blocks.size() <= state.max_blocks) {
        return;
    }
    const size_t target =
        static_cast<size_t>(state.max_blocks * kEvictTargetRatio);
    while (state.blocks.size() > target && !state.write_order.empty()) {
        const ProjectedPrefix oldest = state.write_order.back();
        state.write_order.pop_back();
        state.order_pos.erase(oldest);
        state.blocks.erase(oldest);
        ++state.evicted_by_capacity;
    }
    LOG_EVERY_N(WARNING, 100)
        << "Prefix index hit the capacity limit; oldest entries dropped."
        << " limit=" << state.max_blocks << " now=" << state.blocks.size()
        << " cumulative_evicted=" << state.evicted_by_capacity
        << " (capacity eviction can reduce reported cache coverage)";
}

int64_t TokensForBlocks(size_t block_count, int64_t block_size) {
    const uint64_t max_blocks =
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max() / block_size);
    if (block_count > max_blocks) {
        return std::numeric_limits<int64_t>::max();
    }
    return static_cast<int64_t>(block_count) * block_size;
}

// Tokens reusable from a matched run of blocks. The SGLang chains end in a
// partial block, so a run that reaches the last block covers only the tokens
// the query actually carries. Reporting a whole block there would hand the
// router reusable tokens that no indexed block holds, and the engine would
// then skip recomputing slots whose KV belongs to some other request.
int64_t MatchedTokens(size_t block_count, int64_t block_size,
                      size_t queried_tokens) {
    const int64_t queried =
        queried_tokens >
                static_cast<size_t>(std::numeric_limits<int64_t>::max())
            ? std::numeric_limits<int64_t>::max()
            : static_cast<int64_t>(queried_tokens);
    return std::min(TokensForBlocks(block_count, block_size), queried);
}

uint32_t AssignEngineSlot(ContextState& state, const std::string& instance_id,
                          int64_t dp_rank) {
    auto& rank_slots = state.instance_rank_slots[instance_id];
    auto it = rank_slots.find(dp_rank);
    if (it != rank_slots.end()) {
        return it->second;
    }
    uint32_t slot = 0;
    if (!state.free_engine_slots.empty()) {
        auto lowest = state.free_engine_slots.begin();
        slot = *lowest;
        state.free_engine_slots.erase(lowest);
    } else {
        slot = state.next_engine_slot++;
    }
    rank_slots.emplace(dp_rank, slot);
    return slot;
}

void ReleaseEngineSlot(ContextState& state, uint32_t slot) {
    state.free_engine_slots.insert(slot);
    while (state.next_engine_slot > 0 && !state.free_engine_slots.empty()) {
        auto tail = std::prev(state.free_engine_slots.end());
        if (*tail != state.next_engine_slot - 1) {
            break;
        }
        state.free_engine_slots.erase(tail);
        --state.next_engine_slot;
    }
}

std::optional<uint32_t> FindEngineSlot(const ContextState& state,
                                       const std::string& instance_id,
                                       int64_t dp_rank) {
    auto inst = state.instance_rank_slots.find(instance_id);
    if (inst == state.instance_rank_slots.end()) {
        return std::nullopt;
    }
    auto rank = inst->second.find(dp_rank);
    if (rank == inst->second.end()) {
        return std::nullopt;
    }
    return rank->second;
}

size_t InstanceLookahead(const ContextState& state, const std::string& id) {
    if (state.instance_lookahead.empty()) return 0;
    auto it = state.instance_lookahead.find(id);
    return it == state.instance_lookahead.end() ? 0 : it->second;
}

// Resolve slots under the probe lock: ranks can unregister and slots can be
// recycled while hashing. Zero hits and shared tiers use the same selection.
struct InstanceSelection {
    const std::optional<std::string>& filter;
    size_t lookahead;

    template <typename Visit>
    void ForEach(const ContextState& state, Visit visit) const {
        if (filter) {
            auto it = state.instance_rank_slots.find(*filter);
            if (it != state.instance_rank_slots.end() &&
                InstanceLookahead(state, it->first) == lookahead) {
                visit(it->first, it->second);
            }
            return;
        }
        for (const auto& [id, slots] : state.instance_rank_slots) {
            if (InstanceLookahead(state, id) == lookahead) visit(id, slots);
        }
    }
};

std::map<std::string, CacheHitResult> BuildZeroHitResults(
    const ContextState& state, const InstanceSelection& selection) {
    std::map<std::string, CacheHitResult> results;
    selection.ForEach(state, [&](const std::string& instance_id,
                                 const auto& rank_slots) {
        auto it =
            results.emplace_hint(results.end(), instance_id, CacheHitResult{});
        auto& result = it->second;
        for (const auto& [rank, slot] : rank_slots) {
            (void)slot;
            result.dp.emplace_hint(result.dp.end(), rank, 0);
            result.rank_matches.emplace_hint(result.rank_matches.end(), rank,
                                             RankCacheHitResult{});
        }
    });
    return results;
}

// Match all selected (instance_id, dp_rank) candidates in a single pass using
// per-block engine slot bitsets. Caller holds state.mutex (shared or unique).
std::map<std::string, CacheHitResult> MatchCandidatesBitset(
    const ContextState& state, const InstanceSelection& selection,
    HashChain& chain, size_t block_count, int64_t block_size,
    size_t queried_tokens, std::string* chain_error) {
    if (state.instance_ranks.empty()) {
        return {};
    }

    // No tier can extend a prefix whose first block is absent. Preserve
    // registered zero-hit ranks without allocating match buffers.
    const HashBlock* first =
        block_count == 0 ? nullptr : chain.At(0, chain_error);
    if (first == nullptr || !state.blocks.contains(first->projected)) {
        if (!chain_error->empty()) {
            return {};
        }
        return BuildZeroHitResults(state, selection);
    }

    const uint32_t slot_space = state.next_engine_slot;
    const size_t word_count = (static_cast<size_t>(slot_space) + 63) / 64;
    if (word_count == 0) {
        return BuildZeroHitResults(state, selection);
    }

    // Stack-backed mask and active-word arrays cover up to 1024 slots
    // (kInlineWords * 64) without heap allocation; per-slot depths below
    // use a separate 128-slot inline buffer before falling back to heap.
    constexpr size_t kInlineWords = 16;
    std::array<uint64_t, kInlineWords> inline_dev{};
    std::array<uint64_t, kInlineWords> inline_loc{};
    std::array<uint64_t, kInlineWords> inline_shr{};
    std::array<uint64_t, kInlineWords> inline_dsk{};
    std::vector<uint64_t> heap_dev;
    std::vector<uint64_t> heap_loc;
    std::vector<uint64_t> heap_shr;
    std::vector<uint64_t> heap_dsk;
    uint64_t* dev_masks = inline_dev.data();
    uint64_t* loc_masks = inline_loc.data();
    uint64_t* shr_masks = inline_shr.data();
    uint64_t* dsk_masks = inline_dsk.data();
    if (word_count > kInlineWords) {
        heap_dev.assign(word_count, 0);
        heap_loc.assign(word_count, 0);
        heap_shr.assign(word_count, 0);
        heap_dsk.assign(word_count, 0);
        dev_masks = heap_dev.data();
        loc_masks = heap_loc.data();
        shr_masks = heap_shr.data();
        dsk_masks = heap_dsk.data();
    }

    selection.ForEach(state, [&](const std::string&, const auto& rank_slots) {
        for (const auto& [unused_rank, slot] : rank_slots) {
            (void)unused_rank;
            const size_t w = static_cast<size_t>(slot >> 6);
            const uint64_t bit = uint64_t{1} << (slot & 63);
            dev_masks[w] |= bit;
            loc_masks[w] |= bit;
            shr_masks[w] |= bit;
            dsk_masks[w] |= bit;
        }
    });

    std::array<size_t, kInlineWords> inline_active{};
    std::vector<size_t> heap_active;
    size_t* active_words = inline_active.data();
    size_t active_word_count = 0;
    if (word_count > kInlineWords) {
        heap_active.reserve(word_count);
        for (size_t w = 0; w < word_count; ++w) {
            if (dsk_masks[w] != 0) heap_active.push_back(w);
        }
        active_words = heap_active.data();
        active_word_count = heap_active.size();
    } else {
        for (size_t w = 0; w < word_count; ++w) {
            if (dsk_masks[w] != 0) active_words[active_word_count++] = w;
        }
    }

    // Per-slot depths for [device, cpu_local, cpu_share, disk].
    // Stack-backed for <= 128 slots; larger slot spaces fall back to heap.
    constexpr size_t kInlineDepthSlots = 128;
    std::array<std::array<size_t, 4>, kInlineDepthSlots> inline_depths;
    std::vector<std::array<size_t, 4>> heap_depths;
    std::array<size_t, 4>* depths = inline_depths.data();
    if (slot_space > kInlineDepthSlots) {
        heap_depths.assign(slot_space, {});
        depths = heap_depths.data();
    } else {
        std::fill_n(depths, slot_space, std::array<size_t, 4>{});
    }

    auto record_dropped = [&](uint64_t dropped, size_t word_base, size_t tier,
                              size_t depth) {
        while (dropped != 0) {
            const uint32_t bit =
                static_cast<uint32_t>(std::countr_zero(dropped));
            depths[word_base + bit][tier] = depth;
            dropped &= dropped - 1;
        }
    };

    size_t depth = 0;
    for (; depth < block_count && active_word_count > 0; ++depth) {
        const HashBlock* hashed = chain.At(depth, chain_error);
        if (hashed == nullptr) break;
        auto block = state.blocks.find(hashed->projected);
        if (block == state.blocks.end()) break;

        const BlockPresence& bp = block->second;
        const bool has_cpu_share = !bp.cpu_share_owners.empty();
        const bool has_shared_disk = bp.shared_disk_count > 0;

        size_t next_active_count = 0;
        for (size_t idx = 0; idx < active_word_count; ++idx) {
            const size_t w = active_words[idx];
            const size_t word_base = w << 6;

            const auto& words = bp.tier_masks.Words(w);
            const uint64_t bm_dev = words[BlockPresence::kDeviceMaskTier];
            const uint64_t bm_loc =
                bm_dev | words[BlockPresence::kCpuLocalMaskTier];
            const uint64_t bm_shr = has_cpu_share ? ~uint64_t{0} : bm_loc;
            const uint64_t bm_dsk =
                has_shared_disk
                    ? ~uint64_t{0}
                    : (bm_shr | words[BlockPresence::kDiskEngineMaskTier]);

            if (const uint64_t cur = dev_masks[w]; cur != 0) {
                const uint64_t next = cur & bm_dev;
                if (next != cur) {
                    record_dropped(cur ^ next, word_base, 0, depth);
                    dev_masks[w] = next;
                }
            }
            if (const uint64_t cur = loc_masks[w]; cur != 0) {
                const uint64_t next = cur & bm_loc;
                if (next != cur) {
                    record_dropped(cur ^ next, word_base, 1, depth);
                    loc_masks[w] = next;
                }
            }
            if (const uint64_t cur = shr_masks[w]; cur != 0) {
                const uint64_t next = cur & bm_shr;
                if (next != cur) {
                    record_dropped(cur ^ next, word_base, 2, depth);
                    shr_masks[w] = next;
                }
            }
            const uint64_t cur_dsk = dsk_masks[w];
            const uint64_t next_dsk = cur_dsk & bm_dsk;
            if (next_dsk != cur_dsk) {
                record_dropped(cur_dsk ^ next_dsk, word_base, 3, depth);
                dsk_masks[w] = next_dsk;
            }
            if (next_dsk != 0) {
                active_words[next_active_count++] = w;
            }
        }
        active_word_count = next_active_count;
    }

    if (!chain_error->empty()) {
        return {};
    }

    // Any bit still set survived through all blocks [0, depth).
    for (size_t idx = 0; idx < active_word_count; ++idx) {
        const size_t w = active_words[idx];
        const size_t word_base = w << 6;
        if (dev_masks[w]) record_dropped(dev_masks[w], word_base, 0, depth);
        if (loc_masks[w]) record_dropped(loc_masks[w], word_base, 1, depth);
        if (shr_masks[w]) record_dropped(shr_masks[w], word_base, 2, depth);
        if (dsk_masks[w]) record_dropped(dsk_masks[w], word_base, 3, depth);
    }

    std::map<std::string, CacheHitResult> results;
    selection.ForEach(state, [&](const std::string& instance_id,
                                 const auto& rank_slots) {
        auto it =
            results.emplace_hint(results.end(), instance_id, CacheHitResult{});
        auto& result = it->second;
        for (const auto& [rank, slot] : rank_slots) {
            const auto& d = depths[slot];
            const RankCacheHitResult match{
                .device = MatchedTokens(d[0], block_size, queried_tokens),
                .cpu_local = MatchedTokens(d[1], block_size, queried_tokens),
                .cpu_share = MatchedTokens(d[2], block_size, queried_tokens),
                .disk = MatchedTokens(d[3], block_size, queried_tokens)};
            result.dp.emplace_hint(result.dp.end(), rank, match.device);
            result.rank_matches.emplace_hint(result.rank_matches.end(), rank,
                                             match);
            result.device = std::max(result.device, match.device);
            result.cpu_local = std::max(result.cpu_local, match.cpu_local);
            result.cpu_share = std::max(result.cpu_share, match.cpu_share);
            result.disk = std::max(result.disk, match.disk);
        }
        result.longest_match_tokens = result.disk;
    });
    return results;
}

VllmExtraKeyFormat ResolveEffectiveExtraKeyFormat(const ContextState& state,
                                                  bool needs_format) {
    return needs_format
               ? state.extra_key_format.value_or(VllmExtraKeyFormat::kUntagged)
               : VllmExtraKeyFormat::kUntagged;
}

}  // namespace

const HashStrategy* SelectRawHashStrategy(
    const ContextState& state, VllmExtraKeyFormat format,
    std::unique_ptr<HashStrategy>* fallback, std::string* error,
    size_t hash_lookahead_tokens) {
    const HashStrategy* cached = format == VllmExtraKeyFormat::kTagged
                                     ? state.raw_strategy_tagged.get()
                                     : state.raw_strategy_untagged.get();
    if (cached != nullptr && hash_lookahead_tokens == 0) {
        return cached;
    }
    *fallback = CreateHashStrategy(state.profile, error, HashDomain::kRaw,
                                   std::nullopt, format, hash_lookahead_tokens);
    return fallback->get();
}

ContextState::ContextState(HashProfile registered_profile, size_t block_limit)
    : profile(std::move(registered_profile)), max_blocks(block_limit) {
    std::string error;
    raw_strategy_untagged =
        CreateHashStrategy(profile, &error, HashDomain::kRaw, std::nullopt,
                           VllmExtraKeyFormat::kUntagged);
    if (profile.strategy == "vllm_v1") {
        raw_strategy_tagged =
            CreateHashStrategy(profile, &error, HashDomain::kRaw, std::nullopt,
                               VllmExtraKeyFormat::kTagged);
    } else {
        raw_strategy_tagged = raw_strategy_untagged;
    }
}

RegistrationResult PrefixCacheTable::ValidateRegistration(
    const EngineRegistration& registration) {
    if (auto error = ValidateLayout(registration.context,
                                    registration.effective_block_size,
                                    registration.cache_group);
        !error.empty()) {
        return {.error = std::move(error)};
    }
    if (registration.instance_id.empty()) {
        return {.error = "instance_id is required"};
    }
    if (registration.dp_rank < 0) {
        return {.error = "dp_rank must be non-negative"};
    }
    if (registration.publisher_kind != common::PublisherKind::kVllm &&
        registration.publisher_kind != common::PublisherKind::kSglang) {
        return {.error = "engine publisher must be vLLM or SGLang"};
    }
    if (auto error = ValidateHashProfile(registration.profile);
        !error.empty()) {
        return {.error = std::move(error)};
    }
    if (registration.layout) {
        if (auto error = ValidateCacheLayout(*registration.layout);
            !error.empty()) {
            return {.error = std::move(error)};
        }
        if (auto error = ValidateLayoutProfile(*registration.layout,
                                               registration.profile);
            !error.empty())
            return {.error = std::move(error)};
    }
    return {};
}

RegistrationResult PrefixCacheTable::Register(
    const EngineRegistration& registration) {
    if (auto validation = ValidateRegistration(registration);
        !validation.error.empty()) {
        return validation;
    }

    auto candidate =
        std::make_shared<ContextState>(registration.profile, block_limit_);
    candidate->extra_key_format = registration.extra_key_format;
    if (registration.layout) {
        candidate->hybrid = std::make_shared<HybridIndex>(registration.layout);
        candidate->hybrid->Register(registration.instance_id,
                                    registration.dp_rank,
                                    registration.readable_domains);
    }
    candidate->instance_ranks[registration.instance_id].insert(
        registration.dp_rank);
    candidate->instance_publishers[registration.instance_id].emplace(
        registration.dp_rank, registration.publisher_kind);
    AssignEngineSlot(*candidate, registration.instance_id,
                     registration.dp_rank);

    for (;;) {
        std::shared_ptr<ContextState> state;
        {
            std::unique_lock map_lock(context_map_mutex_);
            auto [it, inserted] =
                contexts_.try_emplace(registration.context, candidate);
            if (inserted) {
                return {.inserted = true, .created_context = true, .error = ""};
            }
            state = it->second;
        }
        if (auto result = RegisterWithState(state, registration)) {
            return std::move(*result);
        }
    }
}

std::optional<RegistrationResult> PrefixCacheTable::RegisterWithState(
    const std::shared_ptr<ContextState>& state,
    const EngineRegistration& registration) {
    std::unique_lock state_lock(state->mutex);
    if (state->retired) {
        return std::nullopt;
    }
    if (state->profile != registration.profile) {
        return RegistrationResult{
            .error = "registration conflicts with the ContextKey hash profile"};
    }
    if (!MatchesLayout(state->hybrid, registration.layout)) {
        return RegistrationResult{
            .error = "registration conflicts with the ContextKey cache layout"};
    }
    if (state->extra_key_format && registration.extra_key_format &&
        *state->extra_key_format != *registration.extra_key_format) {
        return RegistrationResult{
            .error =
                "registration conflicts with the ContextKey extra-key format: "
                "vLLM < v0.31 and >= v0.31 cannot share a context"};
    }
    auto publisher = state->instance_publishers.find(registration.instance_id);
    if (publisher != state->instance_publishers.end()) {
        auto rank = publisher->second.find(registration.dp_rank);
        if (rank != publisher->second.end() &&
            rank->second != registration.publisher_kind) {
            return RegistrationResult{
                .error =
                    "registration conflicts with the engine publisher kind"};
        }
    }
    if (state->hybrid) {
        if (auto error = state->hybrid->Register(registration.instance_id,
                                                 registration.dp_rank,
                                                 registration.readable_domains);
            !error.empty()) {
            return RegistrationResult{.error = std::move(error)};
        }
    }
    if (registration.extra_key_format) {
        state->extra_key_format = registration.extra_key_format;
    }
    const bool inserted = state->instance_ranks[registration.instance_id]
                              .insert(registration.dp_rank)
                              .second;
    state->instance_publishers[registration.instance_id].emplace(
        registration.dp_rank, registration.publisher_kind);
    AssignEngineSlot(*state, registration.instance_id, registration.dp_rank);
    return RegistrationResult{.inserted = inserted, .error = ""};
}

std::string PrefixCacheTable::BindLayout(
    const ContextKey& context, const HashProfile& profile,
    std::shared_ptr<const CacheLayout> layout, bool* created_context) {
    if (auto error = ValidateContext(context); !error.empty()) return error;
    if (auto error = ValidateHashProfile(profile); !error.empty()) return error;
    if (layout) {
        if (auto error = ValidateCacheLayout(*layout); !error.empty())
            return error;
        if (auto error = ValidateLayoutProfile(*layout, profile);
            !error.empty())
            return error;
    }
    auto candidate = std::make_shared<ContextState>(profile, block_limit_);
    if (layout) candidate->hybrid = std::make_shared<HybridIndex>(layout);
    for (;;) {
        std::shared_ptr<ContextState> state;
        {
            std::unique_lock lock(context_map_mutex_);
            auto [it, inserted] = contexts_.try_emplace(context, candidate);
            if (inserted) {
                if (created_context) *created_context = true;
                return "";
            }
            state = it->second;
        }
        if (auto result = BindLayoutWithState(state, profile, layout)) {
            return std::move(*result);
        }
    }
}

std::optional<std::string> PrefixCacheTable::BindLayoutWithState(
    const std::shared_ptr<ContextState>& state, const HashProfile& profile,
    const std::shared_ptr<const CacheLayout>& layout) {
    std::shared_lock lock(state->mutex);
    if (state->retired) return std::nullopt;
    if (state->profile != profile)
        return std::string("hash profile conflicts with registered context");
    if (!MatchesLayout(state->hybrid, layout))
        return std::string("cache layout conflicts with registered context");
    return std::string();
}

std::string PrefixCacheTable::ActivateDeployment(const ContextKey& context,
                                                 const HashProfile& profile,
                                                 const SourceLayout& binding,
                                                 const std::string& instance,
                                                 int64_t rank) {
    if (!binding.layout || !binding.layout->unavailable_reason.empty())
        return "a complete deployment layout is required";
    if (auto error = ValidateCacheLayout(*binding.layout); !error.empty())
        return error;
    if (auto error = ValidateLayoutProfile(*binding.layout, profile);
        !error.empty())
        return error;
    const auto state = LoadContextState(context);
    if (!state) return "deployment context is not registered";
    return ActivateDeploymentWithState(state, profile, binding, instance, rank);
}

std::string PrefixCacheTable::ActivateDeploymentWithState(
    const std::shared_ptr<ContextState>& state, const HashProfile& profile,
    const SourceLayout& binding, const std::string& instance, int64_t rank) {
    std::unique_lock lock(state->mutex);
    if (state->retired) return "deployment context is not registered";
    if (state->profile != profile || !state->hybrid)
        return "deployment conflicts with context profile/layout";
    return state->hybrid->ActivateDeployment(binding, instance, rank);
}

bool PrefixCacheTable::GetDeployment(const ContextKey& context,
                                     SourceLayout* binding) const {
    const auto state = LoadContextState(context);
    if (!state) return false;
    return GetDeploymentWithState(state, binding);
}

bool PrefixCacheTable::GetDeploymentWithState(
    const std::shared_ptr<ContextState>& state, SourceLayout* binding) const {
    std::shared_lock lock(state->mutex);
    if (state->retired || !state->hybrid) return false;
    const auto deployment = state->hybrid->Deployment();
    if (!deployment) return false;
    *binding = *deployment;
    return true;
}

std::shared_ptr<ContextState> PrefixCacheTable::LoadContextState(
    const ContextKey& context) const {
    std::shared_lock map_lock(context_map_mutex_);
    auto it = contexts_.find(context);
    return it == contexts_.end() ? nullptr : it->second;
}

std::string PrefixCacheTable::ValidateProfileBinding(
    const ContextKey& context, const HashProfile& profile,
    std::shared_ptr<const CacheLayout> layout) const {
    if (auto error = ValidateContext(context); !error.empty()) {
        return error;
    }
    if (auto error = ValidateHashProfile(profile); !error.empty()) {
        return error;
    }
    auto state = LoadContextState(context);
    if (!state) {
        return "ContextKey is not registered";
    }
    return ValidateProfileBindingWithState(state, profile, layout);
}

std::string PrefixCacheTable::ValidateProfileBindingWithState(
    const std::shared_ptr<ContextState>& state, const HashProfile& profile,
    const std::shared_ptr<const CacheLayout>& layout) const {
    std::shared_lock state_lock(state->mutex);
    if (state->retired) {
        return "ContextKey is not registered";
    }
    if (state->profile != profile) {
        return "hash profile conflicts with the registered ContextKey profile";
    }
    if (!MatchesLayout(state->hybrid, layout))
        return "cache layout conflicts with registered context";
    return "";
}

std::string PrefixCacheTable::Unregister(const ContextKey& context,
                                         const std::string& instance_id,
                                         int64_t dp_rank) {
    if (auto error = ValidateContext(context); !error.empty()) {
        return error;
    }
    if (instance_id.empty()) {
        return "instance_id is required";
    }
    if (dp_rank < 0) {
        return "dp_rank must be non-negative";
    }

    auto state = LoadContextState(context);
    if (!state) {
        return "";
    }

    std::unique_lock state_lock(state->mutex);
    if (state->retired) {
        return "";
    }
    auto instance = state->instance_ranks.find(instance_id);
    if (instance != state->instance_ranks.end()) {
        instance->second.erase(dp_rank);
        if (instance->second.empty()) {
            state->instance_ranks.erase(instance);
            state->instance_lookahead.erase(instance_id);
        }
    }
    auto publisher = state->instance_publishers.find(instance_id);
    if (publisher != state->instance_publishers.end()) {
        publisher->second.erase(dp_rank);
        if (publisher->second.empty()) {
            state->instance_publishers.erase(publisher);
        }
    }

    std::optional<uint32_t> removed_slot;
    auto slot_inst = state->instance_rank_slots.find(instance_id);
    if (slot_inst != state->instance_rank_slots.end()) {
        auto slot_rank = slot_inst->second.find(dp_rank);
        if (slot_rank != slot_inst->second.end()) {
            removed_slot = slot_rank->second;
            slot_inst->second.erase(slot_rank);
            if (slot_inst->second.empty()) {
                state->instance_rank_slots.erase(slot_inst);
            }
        }
    }

    if (state->hybrid) {
        if (removed_slot.has_value()) {
            ReleaseEngineSlot(*state, *removed_slot);
        }
        state->hybrid->Unregister(instance_id, dp_rank);
        return "";
    }

    for (auto& [unused_prefix, presence] : state->blocks) {
        (void)unused_prefix;
        std::erase_if(presence.device_owners, [&](const EngineOwner& owner) {
            return owner.instance_id == instance_id && owner.dp_rank == dp_rank;
        });
        auto matches_engine = [&](const TierOwner& owner) {
            const auto* engine = std::get_if<EngineOwner>(&owner);
            return engine && engine->instance_id == instance_id &&
                   engine->dp_rank == dp_rank;
        };
        std::erase_if(presence.cpu_local_owners, [&](const EngineOwner& owner) {
            return owner.instance_id == instance_id && owner.dp_rank == dp_rank;
        });
        std::erase_if(presence.cpu_local_refs, [&](const auto& ref) {
            return ref.first.instance_id == instance_id &&
                   ref.first.dp_rank == dp_rank;
        });
        std::erase_if(presence.disk_owners, matches_engine);
        if (removed_slot.has_value()) {
            presence.ClearEngineSlotAllTiers(*removed_slot);
        }
    }
    if (removed_slot.has_value()) {
        ReleaseEngineSlot(*state, *removed_slot);
    }
    EraseEmptyBlocks(*state);
    return "";
}

void PrefixCacheTable::DiscardUnusedContext(const ContextKey& context) {
    std::unique_lock map_lock(context_map_mutex_);
    auto it = contexts_.find(context);
    if (it == contexts_.end()) {
        return;
    }
    std::unique_lock state_lock(it->second->mutex);
    const auto& hybrid = it->second->hybrid;
    if (it->second->instance_ranks.empty() &&
        it->second->instance_publishers.empty() && it->second->blocks.empty() &&
        (!hybrid ||
         (hybrid->PrefixCount() == 0 && hybrid->RecordCount() == 0))) {
        // Mark the detached state before erasing so in-flight writers fail
        // instead of silently inserting into a dead context.
        it->second->retired = true;
        state_lock.unlock();
        contexts_.erase(it);
    }
}

std::string PrefixCacheTable::StoreEngine(const EngineMutation& mutation) {
    if (auto error = ValidateEngineMutation(mutation); !error.empty()) {
        return error;
    }
    auto state = LoadContextState(mutation.context);
    if (!state) {
        return "ContextKey is not registered";
    }
    return StoreEngineWithState(state, mutation);
}

std::string PrefixCacheTable::StoreEngineWithState(
    const std::shared_ptr<ContextState>& state,
    const EngineMutation& mutation) {
    std::unique_lock state_lock(state->mutex);
    if (state->retired) {
        return "ContextKey is not registered";
    }
    if (state->hybrid) return "special-KV context requires a grouped mutation";
    const auto slot = FindEngineSlot(*state, mutation.owner.instance_id,
                                     mutation.owner.dp_rank);
    if (!slot.has_value()) {
        return "engine owner instance/rank is not registered";
    }
    // KV connectors may announce blocks without their lookahead tokens. Only
    // device blocks prove that the engine hashes without lookahead.
    if (mutation.hash_lookahead_tokens > 0 ||
        (mutation.tier == StorageTier::kDevice && !mutation.prefixes.empty())) {
        const auto& id = mutation.owner.instance_id;
        const size_t known = InstanceLookahead(*state, id);
        if (known != mutation.hash_lookahead_tokens) {
            if (mutation.hash_lookahead_tokens == 0) {
                state->instance_lookahead.erase(id);
            } else {
                state->instance_lookahead[id] = mutation.hash_lookahead_tokens;
            }
            LOG(INFO) << "vLLM hash lookahead changed model="
                      << mutation.context.model_name << " instance=" << id
                      << " previous=" << known
                      << " current=" << mutation.hash_lookahead_tokens;
        }
    }
    const bool vllm_local =
        mutation.tier == StorageTier::kCpuLocal &&
        state->instance_publishers.at(mutation.owner.instance_id)
                .at(mutation.owner.dp_rank) == common::PublisherKind::kVllm;
    for (ProjectedPrefix prefix : mutation.prefixes) {
        if (vllm_local) {
            auto existing = state->blocks.find(prefix);
            if (existing != state->blocks.end() &&
                !existing->second.cpu_share_owners.empty()) {
                continue;
            }
        }
        auto& presence = state->blocks[prefix];
        if (mutation.tier == StorageTier::kDevice) {
            if (presence.device_owners.insert(mutation.owner).second) {
                presence.AddEngineSlot(BlockPresence::kDeviceMaskTier, *slot);
            }
        } else if (mutation.tier == StorageTier::kCpuLocal) {
            if (presence.cpu_local_owners.insert(mutation.owner).second) {
                presence.AddEngineSlot(BlockPresence::kCpuLocalMaskTier, *slot);
            }
            if (vllm_local) {
                ++presence.cpu_local_refs[mutation.owner];
            }
        } else {
            if (presence.disk_owners.insert(mutation.owner).second) {
                presence.AddEngineSlot(BlockPresence::kDiskEngineMaskTier,
                                       *slot);
            }
        }
        TouchOrder(*state, prefix);
    }
    EvictIfOverCapacity(*state);
    return "";
}

std::string PrefixCacheTable::RemoveEngine(const EngineMutation& mutation) {
    if (auto error = ValidateEngineMutation(mutation); !error.empty()) {
        return error;
    }
    auto state = LoadContextState(mutation.context);
    if (!state) {
        return "";
    }

    std::unique_lock state_lock(state->mutex);
    if (state->retired) {
        return "";
    }
    if (state->hybrid) return "special-KV context requires a grouped mutation";
    const auto slot = FindEngineSlot(*state, mutation.owner.instance_id,
                                     mutation.owner.dp_rank);
    // Only prefixes in the mutation can become empty, so avoid a full scan.
    for (ProjectedPrefix prefix : mutation.prefixes) {
        auto block = state->blocks.find(prefix);
        if (block != state->blocks.end()) {
            if (mutation.tier == StorageTier::kDevice) {
                if (block->second.device_owners.erase(mutation.owner) > 0 &&
                    slot.has_value()) {
                    block->second.RemoveEngineSlot(
                        BlockPresence::kDeviceMaskTier, *slot);
                }
            } else if (mutation.tier == StorageTier::kCpuLocal) {
                auto& refs = block->second.cpu_local_refs;
                if (auto ref = refs.find(mutation.owner); ref != refs.end()) {
                    if (--ref->second > 0) {
                        continue;  // another resident chunk still holds it
                    }
                    refs.erase(ref);
                }
                if (block->second.cpu_local_owners.erase(mutation.owner) > 0 &&
                    slot.has_value()) {
                    block->second.RemoveEngineSlot(
                        BlockPresence::kCpuLocalMaskTier, *slot);
                }
            } else {
                if (block->second.disk_owners.erase(mutation.owner) > 0 &&
                    slot.has_value()) {
                    block->second.RemoveEngineSlot(
                        BlockPresence::kDiskEngineMaskTier, *slot);
                }
            }
            if (block->second.Empty()) {
                state->blocks.erase(block);
                ForgetOrder(*state, prefix);
            }
        }
    }
    return "";
}

std::string PrefixCacheTable::ClearEngine(const EngineClear& clear) {
    if (auto error = ValidateEngineClear(clear); !error.empty()) {
        return error;
    }
    auto state = LoadContextState(clear.context);
    if (!state) {
        return "";
    }

    std::unique_lock state_lock(state->mutex);
    if (state->retired) {
        return "";
    }
    if (state->hybrid) {
        state->hybrid->Clear(clear.owner.source_stream, std::nullopt,
                             clear.tier);
        return "";
    }
    const auto slot =
        FindEngineSlot(*state, clear.owner.instance_id, clear.owner.dp_rank);
    for (auto& [unused_prefix, presence] : state->blocks) {
        (void)unused_prefix;
        if (!clear.tier || *clear.tier == StorageTier::kDevice) {
            if (presence.device_owners.erase(clear.owner) > 0 &&
                slot.has_value()) {
                presence.RemoveEngineSlot(BlockPresence::kDeviceMaskTier,
                                          *slot);
            }
        }
        if (!clear.tier || *clear.tier == StorageTier::kCpuLocal) {
            if (presence.cpu_local_owners.erase(clear.owner) > 0 &&
                slot.has_value()) {
                presence.RemoveEngineSlot(BlockPresence::kCpuLocalMaskTier,
                                          *slot);
            }
            presence.cpu_local_refs.erase(clear.owner);
        }
        if (!clear.tier || *clear.tier == StorageTier::kDisk) {
            if (presence.disk_owners.erase(clear.owner) > 0 &&
                slot.has_value()) {
                presence.RemoveEngineSlot(BlockPresence::kDiskEngineMaskTier,
                                          *slot);
            }
        }
    }
    EraseEmptyBlocks(*state);
    return "";
}

std::string PrefixCacheTable::StoreShared(const SharedMutation& mutation) {
    if (auto error = ValidateSharedMutation(mutation); !error.empty()) {
        return error;
    }
    auto state = LoadContextState(mutation.context);
    if (!state) {
        return "ContextKey is not registered";
    }
    return StoreSharedWithState(state, mutation);
}

std::string PrefixCacheTable::StoreSharedWithState(
    const std::shared_ptr<ContextState>& state,
    const SharedMutation& mutation) {
    std::unique_lock state_lock(state->mutex);
    if (state->retired) {
        return "ContextKey is not registered";
    }
    if (state->hybrid) return "special-KV context requires a grouped mutation";
    for (ProjectedPrefix prefix : mutation.prefixes) {
        auto& presence = state->blocks[prefix];
        if (mutation.tier == StorageTier::kCpuShare) {
            presence.cpu_share_owners.insert(mutation.owner);
            for (auto it = presence.cpu_local_owners.begin();
                 it != presence.cpu_local_owners.end();) {
                const EngineOwner& owner = *it;
                auto instance =
                    state->instance_publishers.find(owner.instance_id);
                bool is_vllm = false;
                if (instance != state->instance_publishers.end()) {
                    auto rank = instance->second.find(owner.dp_rank);
                    is_vllm = rank != instance->second.end() &&
                              rank->second == common::PublisherKind::kVllm;
                }
                if (is_vllm) {
                    if (auto slot = FindEngineSlot(*state, owner.instance_id,
                                                   owner.dp_rank);
                        slot.has_value()) {
                        presence.RemoveEngineSlot(
                            BlockPresence::kCpuLocalMaskTier, *slot);
                    }
                    it = presence.cpu_local_owners.erase(it);
                } else {
                    ++it;
                }
            }
            std::erase_if(presence.cpu_local_refs, [&](const auto& ref) {
                return !presence.cpu_local_owners.contains(ref.first);
            });
        } else {
            if (presence.disk_owners.insert(mutation.owner).second) {
                ++presence.shared_disk_count;
            }
        }
        TouchOrder(*state, prefix);
    }
    EvictIfOverCapacity(*state);
    return "";
}

std::string PrefixCacheTable::RemoveShared(const SharedMutation& mutation) {
    if (auto error = ValidateSharedMutation(mutation); !error.empty()) {
        return error;
    }
    auto state = LoadContextState(mutation.context);
    if (!state) {
        return "";
    }

    std::unique_lock state_lock(state->mutex);
    if (state->retired) {
        return "";
    }
    if (state->hybrid) return "special-KV context requires a grouped mutation";
    // Only prefixes in the mutation can become empty, so avoid a full scan.
    for (ProjectedPrefix prefix : mutation.prefixes) {
        auto block = state->blocks.find(prefix);
        if (block != state->blocks.end()) {
            if (mutation.tier == StorageTier::kCpuShare) {
                block->second.cpu_share_owners.erase(mutation.owner);
            } else {
                if (block->second.disk_owners.erase(mutation.owner) > 0) {
                    --block->second.shared_disk_count;
                }
            }
            if (block->second.Empty()) {
                state->blocks.erase(block);
                ForgetOrder(*state, prefix);
            }
        }
    }
    return "";
}

std::string PrefixCacheTable::ClearShared(const SharedClear& clear) {
    if (auto error = ValidateSharedClear(clear); !error.empty()) {
        return error;
    }
    auto state = LoadContextState(clear.context);
    if (!state) {
        return "";
    }

    std::unique_lock state_lock(state->mutex);
    if (state->retired) {
        return "";
    }
    if (state->hybrid) {
        state->hybrid->Clear(clear.owner.source_stream, clear.owner.backend_id,
                             clear.tier);
        return "";
    }
    for (auto& [unused_prefix, presence] : state->blocks) {
        (void)unused_prefix;
        if (!clear.tier.has_value() || *clear.tier == StorageTier::kCpuShare) {
            presence.cpu_share_owners.erase(clear.owner);
        }
        if (!clear.tier.has_value() || *clear.tier == StorageTier::kDisk) {
            if (presence.disk_owners.erase(clear.owner) > 0) {
                --presence.shared_disk_count;
            }
        }
    }
    EraseEmptyBlocks(*state);
    return "";
}

std::string PrefixCacheTable::StoreGrouped(const GroupMutation& mutation) {
    if (auto error = ValidateContext(mutation.context); !error.empty())
        return error;
    auto state = LoadContextState(mutation.context);
    if (!state) return "special-KV context is not registered";
    return StoreGroupedWithState(state, mutation);
}

std::string PrefixCacheTable::StoreGroupedWithState(
    const std::shared_ptr<ContextState>& state, const GroupMutation& mutation) {
    std::unique_lock lock(state->mutex);
    if (state->retired || !state->hybrid)
        return "special-KV context is not registered";
    if (auto error = state->hybrid->Validate(mutation); !error.empty())
        return error;
    state->hybrid->Store(mutation);
    return "";
}

std::string PrefixCacheTable::RemoveGrouped(const GroupMutation& mutation) {
    if (auto error = ValidateContext(mutation.context); !error.empty())
        return error;
    auto state = LoadContextState(mutation.context);
    if (!state) return "";
    std::unique_lock lock(state->mutex);
    if (state->retired) return "";
    if (!state->hybrid) return "special-KV context is not registered";
    if (auto error = state->hybrid->Validate(mutation); !error.empty())
        return error;
    state->hybrid->Remove(mutation);
    return "";
}

std::string PrefixCacheTable::ClearGroupedSource(
    const ContextKey& context, const std::string& source,
    const std::optional<std::string>& backend) {
    if (auto error = ValidateContext(context); !error.empty()) return error;
    if (source.empty()) return "source must not be empty";
    auto state = LoadContextState(context);
    if (!state) return "";
    std::unique_lock lock(state->mutex);
    if (state->retired) return "";
    if (!state->hybrid) return "special-KV context is not registered";
    state->hybrid->Clear(source, backend);
    return "";
}

std::map<std::string, CacheHitResult> PrefixCacheTable::Query(
    const ContextKey& context, std::span<const int32_t> token_ids,
    std::optional<std::string> cache_salt,
    std::optional<std::string> instance_filter) const {
    auto state = LoadContextState(context);
    if (!state) {
        return {};
    }
    return QueryWithState(state, context, token_ids, std::move(cache_salt),
                          std::move(instance_filter));
}

std::map<std::string, CacheHitResult> PrefixCacheTable::QueryWithState(
    const std::shared_ptr<ContextState>& state, const ContextKey& context,
    std::span<const int32_t> token_ids, std::optional<std::string> cache_salt,
    std::optional<std::string> instance_filter) const {
    std::map<std::string, CacheHitResult> results;
    if (state->hybrid) {
        return state->hybrid->Query(*state, context, token_ids, cache_salt,
                                    instance_filter);
    }

    // Inspect filter/format/emptiness without deep-copying instance_ranks.
    const bool needs_extra_key_format =
        DependsOnExtraKeyFormat(state->profile, context, cache_salt);
    auto extra_key_format = VllmExtraKeyFormat::kUntagged;
    bool blocks_empty = false;
    size_t lookahead = 0;
    std::set<size_t> other_lookaheads;
    {
        std::shared_lock select_lock(state->mutex);
        if (state->retired) {
            return results;
        }
        if (instance_filter.has_value()) {
            if (!state->instance_ranks.contains(*instance_filter)) {
                return results;
            }
            lookahead = InstanceLookahead(*state, *instance_filter);
        } else if (state->instance_ranks.empty()) {
            return results;
        } else if (!state->instance_lookahead.empty()) {
            // The sparse map omits engines without lookahead. Keep a single
            // length inline so uniform contexts need no group allocation.
            if (state->instance_lookahead.size() ==
                state->instance_ranks.size()) {
                lookahead = state->instance_lookahead.begin()->second;
            }
            for (const auto& [id, count] : state->instance_lookahead) {
                (void)id;
                if (count != lookahead) other_lookaheads.insert(count);
            }
        }
        blocks_empty = state->blocks.empty();
        extra_key_format =
            ResolveEffectiveExtraKeyFormat(*state, needs_extra_key_format);
    }

    auto primary = QueryInstances(
        state, context, token_ids,
        other_lookaheads.empty() ? std::move(cache_salt) : cache_salt,
        instance_filter, extra_key_format, lookahead, blocks_empty);
    for (size_t count : other_lookaheads) {
        primary.merge(QueryInstances(state, context, token_ids, cache_salt,
                                     instance_filter, extra_key_format, count,
                                     blocks_empty));
    }
    return primary;
}

std::map<std::string, CacheHitResult> PrefixCacheTable::QueryInstances(
    const std::shared_ptr<ContextState>& state, const ContextKey& context,
    std::span<const int32_t> token_ids, std::optional<std::string> cache_salt,
    const std::optional<std::string>& instance_filter,
    VllmExtraKeyFormat extra_key_format, size_t hash_lookahead_tokens,
    bool blocks_empty) {
    const InstanceSelection selection{instance_filter, hash_lookahead_tokens};
    std::map<std::string, CacheHitResult> results;
    const bool needs_extra_key_format =
        DependsOnExtraKeyFormat(state->profile, context, cache_salt);
    // Reusable logical KV positions carried by this query. The bigram chains
    // hash token pairs, so n raw tokens cover n - 1 positions and the chain is
    // built over that length. Capping at the raw count there would still let a
    // full match report one position no indexed block holds.
    const size_t queried_tokens =
        (state->profile.strategy == "sglang_bigram" && !token_ids.empty())
            ? token_ids.size() - 1
            : token_ids.size();

    // ContextState::extra_key_format transitions at most once (from nullopt to
    // the first versioned engine registration). If a concurrent registration
    // establishes a different format while we hash unlocked, retry with the
    // updated format so matching never pairs untagged hashes with a tagged
    // engine (or vice versa).
    constexpr int kMaxFormatRetries = 3;
    for (int attempt = 0; attempt < kMaxFormatRetries; ++attempt) {
        std::string strategy_error;
        std::unique_ptr<HashStrategy> fallback_strategy;
        const HashStrategy* strategy_ptr =
            SelectRawHashStrategy(*state, extra_key_format, &fallback_strategy,
                                  &strategy_error, hash_lookahead_tokens);
        if (strategy_ptr == nullptr) {
            LOG(ERROR) << "Registered hash profile became invalid: "
                       << strategy_error;
            return results;
        }

        std::string chain_error;
        auto chain = strategy_ptr->CreateChain(
            context, token_ids,
            needs_extra_key_format ? cache_salt : std::move(cache_salt),
            &chain_error);
        if (!chain) {
            LOG(ERROR) << "Query hash chain setup failed: " << chain_error;
            return results;
        }
        const size_t block_count = chain->BlockCount();

        // Fast path for empty prompts or empty tables (re-checked under
        // state->mutex after chain input validation has already succeeded).
        if (block_count == 0 || blocks_empty) {
            std::shared_lock state_lock(state->mutex);
            if (state->retired) {
                return {};
            }
            if (block_count == 0 || state->blocks.empty()) {
                return BuildZeroHitResults(*state, selection);
            }
            blocks_empty = false;
            if (needs_extra_key_format) {
                const auto current_format =
                    ResolveEffectiveExtraKeyFormat(*state, true);
                if (current_format != extra_key_format) {
                    extra_key_format = current_format;
                    continue;
                }
            }
        }

        // Probe indexed block presence in chunks. Hashing runs outside the
        // lock; start with 1 block so cold misses hash only block 0, then ramp
        // quickly (1 -> 8 -> 16 -> ... -> 512). Keep the final probe lock
        // through the bitset match to avoid an extra unlock/relock cycle.
        constexpr size_t kProbeChunkFirst = 1;
        constexpr size_t kProbeChunkRamp = 8;
        constexpr size_t kProbeChunkMax = 512;
        size_t chunk = kProbeChunkFirst;
        size_t probe_depth = 0;
        bool format_changed = false;
        while (probe_depth < block_count) {
            const size_t chunk_end = std::min(probe_depth + chunk, block_count);
            chunk = (chunk == kProbeChunkFirst)
                        ? kProbeChunkRamp
                        : std::min(chunk * 2, kProbeChunkMax);
            // Compute hashes without holding state.mutex.
            bool hash_failed = false;
            for (size_t i = probe_depth; i < chunk_end; ++i) {
                if (chain->At(i, &chain_error) == nullptr) {
                    hash_failed = true;
                    break;
                }
            }
            if (hash_failed) {
                LOG(ERROR) << "Query hash computation failed: " << chain_error;
                return {};
            }

            std::shared_lock probe_lock(state->mutex);
            if (state->retired) {
                return {};
            }
            if (needs_extra_key_format) {
                const auto current_format =
                    ResolveEffectiveExtraKeyFormat(*state, true);
                if (current_format != extra_key_format) {
                    extra_key_format = current_format;
                    format_changed = true;
                    break;
                }
            }
            bool stalled = false;
            while (probe_depth < chunk_end) {
                const HashBlock* hashed = chain->At(probe_depth, &chain_error);
                if (hashed == nullptr ||
                    !state->blocks.contains(hashed->projected)) {
                    stalled = true;
                    break;
                }
                ++probe_depth;
            }
            if (stalled || probe_depth == block_count) {
                if (!chain_error.empty()) {
                    LOG(ERROR)
                        << "Query hash computation failed: " << chain_error;
                    return {};
                }
                if (probe_depth == 0) {
                    return BuildZeroHitResults(*state, selection);
                }
                results = MatchCandidatesBitset(*state, selection, *chain,
                                                probe_depth, context.block_size,
                                                queried_tokens, &chain_error);
                if (!chain_error.empty()) {
                    LOG(ERROR)
                        << "Query hash computation failed: " << chain_error;
                    return {};
                }
                return results;
            }
        }
        if (!format_changed) {
            break;
        }
    }
    LOG_EVERY_N(WARNING, 100)
        << "Prefix query exhausted extra_key_format retries for model="
        << context.model_name;
    return results;
}

GlobalView PrefixCacheTable::GetGlobalView() const {
    std::vector<std::pair<ContextKey, std::shared_ptr<ContextState>>> contexts;
    {
        std::shared_lock map_lock(context_map_mutex_);
        contexts.reserve(contexts_.size());
        for (const auto& item : contexts_) {
            contexts.push_back(item);
        }
    }
    return BuildGlobalView(contexts);
}

GlobalView PrefixCacheTable::BuildGlobalView(
    const std::vector<std::pair<ContextKey, std::shared_ptr<ContextState>>>&
        contexts) {
    GlobalView view;
    view.contexts.reserve(contexts.size());
    for (const auto& [context, state] : contexts) {
        std::shared_lock state_lock(state->mutex);
        if (state->retired) continue;
        ContextView context_view;
        context_view.context = context;
        context_view.profile = state->profile;
        context_view.instance_ranks = state->instance_ranks;
        context_view.prefix_count =
            state->hybrid ? state->hybrid->PrefixCount() : state->blocks.size();
        view.contexts.push_back(std::move(context_view));
    }
    view.context_count = static_cast<int32_t>(view.contexts.size());
    return view;
}

}  // namespace mooncake::conductor::prefixindex
