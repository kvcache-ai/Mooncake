#include "conductor/prefixindex/prefix_indexer.h"

#include <glog/logging.h>

#include <algorithm>
#include <array>
#include <limits>
#include <mutex>
#include <string_view>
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

// Project stream-scoped ownership into query candidates once per block.
// Persistent owner sets remain unchanged: clearing one stream must not remove
// another stream's copy for the same instance and rank.
std::map<std::string, CacheHitResult> MatchMultipleCandidates(
    const ContextState& state,
    const std::map<std::string, std::set<int64_t>>& selected_instances,
    size_t candidate_count, HashChain& chain, size_t block_count,
    int64_t block_size, size_t queried_tokens, std::string* chain_error) {
    std::map<std::string, CacheHitResult> results;
    // No tier can extend a prefix whose first block is absent. Preserve
    // registered zero-hit ranks without allocating the owner projection.
    const HashBlock* first =
        block_count == 0 ? nullptr : chain.At(0, chain_error);
    if (first == nullptr || !state.blocks.contains(first->projected)) {
        if (!chain_error->empty()) {
            return {};
        }
        for (const auto& [instance_id, ranks] : selected_instances) {
            auto& result = results[instance_id];
            for (int64_t rank : ranks) {
                result.dp.emplace(rank, 0);
                result.rank_matches.emplace(rank, RankCacheHitResult{});
            }
        }
        return results;
    }

    struct Candidate {
        const std::string* instance_id;
        int64_t rank;
        uint8_t active = 0xf;
        std::array<size_t, 4> depths{};
    };
    std::vector<Candidate> candidates;
    candidates.reserve(candidate_count);
    for (const auto& [instance_id, ranks] : selected_instances) {
        for (int64_t rank : ranks) {
            candidates.push_back({&instance_id, rank});
        }
    }

    // Skip the hash-map projection index when a single instance or a small
    // candidate set is selected, or when the first block holds too few engine
    // owners to amortize building the map: direct checks avoid map allocation
    // and hashing overhead while still scanning each block's owners at most
    // once and stopping as soon as every active candidate hits device.
    constexpr size_t kDirectCandidateThreshold = 4;
    const bool single_instance = selected_instances.size() == 1;
    const auto& first_owners = state.blocks.at(first->projected);
    const size_t first_engine_owners = first_owners.device_owners.size() +
                                       first_owners.cpu_local_owners.size() +
                                       first_owners.disk_owners.size();
    const bool use_hash_index = !single_instance &&
                                candidate_count > kDirectCandidateThreshold &&
                                first_engine_owners > kDirectCandidateThreshold;
    std::unordered_map<std::string_view, std::unordered_map<int64_t, size_t>>
        candidate_index;
    if (use_hash_index) {
        candidate_index.reserve(selected_instances.size());
        size_t idx = 0;
        for (const auto& [instance_id, ranks] : selected_instances) {
            auto& rank_index = candidate_index[instance_id];
            rank_index.reserve(ranks.size());
            for (int64_t rank : ranks) {
                rank_index.emplace(rank, idx++);
            }
        }
    }

    std::vector<uint8_t> presence(candidate_count);
    std::vector<size_t> active_candidates;
    active_candidates.reserve(candidate_count);
    for (size_t i = 0; i < candidate_count; ++i) active_candidates.push_back(i);

    for (size_t depth = 0; depth < block_count && !active_candidates.empty();
         ++depth) {
        const HashBlock* hashed = chain.At(depth, chain_error);
        if (hashed == nullptr) break;
        auto block = state.blocks.find(hashed->projected);
        if (block == state.blocks.end()) break;
        for (size_t i : active_candidates) presence[i] = 0;
        const auto& owners = block->second;
        size_t remaining_device = active_candidates.size();
        auto mark_candidate = [&](size_t idx, uint8_t tiers) {
            if ((candidates[idx].active & tiers) == 0) return;
            const uint8_t prev = presence[idx];
            presence[idx] = prev | tiers;
            if (tiers == 0xf && (prev & 0x1) == 0) {
                --remaining_device;
            }
        };
        auto scan_owners = [&](auto&& lookup) {
            for (const auto& owner : owners.device_owners) {
                const size_t idx = lookup(owner);
                if (idx != candidate_count) {
                    mark_candidate(idx, 0xf);
                    if (remaining_device == 0) return;
                }
            }
            for (const auto& owner : owners.cpu_local_owners) {
                const size_t idx = lookup(owner);
                if (idx != candidate_count) {
                    mark_candidate(idx, 0xe);
                }
            }
            uint8_t shared_tiers = owners.cpu_share_owners.empty() ? 0 : 0xc;
            for (const auto& owner : owners.disk_owners) {
                if (const auto* engine = std::get_if<EngineOwner>(&owner)) {
                    const size_t idx = lookup(*engine);
                    if (idx != candidate_count) {
                        mark_candidate(idx, 0x8);
                    }
                } else {
                    shared_tiers |= 0x8;
                }
            }
            if (shared_tiers != 0) {
                for (size_t i : active_candidates) {
                    presence[i] |= shared_tiers;
                }
            }
        };
        if (single_instance) {
            const std::string& target_instance =
                selected_instances.begin()->first;
            scan_owners([&](const EngineOwner& owner) -> size_t {
                if (owner.instance_id != target_instance) {
                    return candidate_count;
                }
                for (size_t i : active_candidates) {
                    if (candidates[i].rank == owner.dp_rank) return i;
                }
                return candidate_count;
            });
        } else if (!use_hash_index ||
                   active_candidates.size() <= kDirectCandidateThreshold) {
            scan_owners([&](const EngineOwner& owner) -> size_t {
                for (size_t i : active_candidates) {
                    if (candidates[i].rank == owner.dp_rank &&
                        *candidates[i].instance_id == owner.instance_id) {
                        return i;
                    }
                }
                return candidate_count;
            });
        } else {
            scan_owners([&](const EngineOwner& owner) -> size_t {
                auto instance = candidate_index.find(owner.instance_id);
                if (instance == candidate_index.end()) {
                    return candidate_count;
                }
                auto rank = instance->second.find(owner.dp_rank);
                return rank == instance->second.end() ? candidate_count
                                                      : rank->second;
            });
        }
        for (size_t offset = 0; offset < active_candidates.size();) {
            const size_t i = active_candidates[offset];
            auto& candidate = candidates[i];
            // A tier cannot resume matching after a gap. Each bit denotes
            // the cumulative prefix available at that tier or above.
            candidate.active &= presence[i];
            if (candidate.active == 0) {
                active_candidates[offset] = active_candidates.back();
                active_candidates.pop_back();
                continue;
            }
            for (size_t tier = 0; tier < candidate.depths.size(); ++tier) {
                if (candidate.active & (1 << tier)) {
                    candidate.depths[tier] = depth + 1;
                }
            }
            ++offset;
        }
    }
    for (const auto& candidate : candidates) {
        auto& result = results[*candidate.instance_id];
        RankCacheHitResult match{
            .device =
                MatchedTokens(candidate.depths[0], block_size, queried_tokens),
            .cpu_local =
                MatchedTokens(candidate.depths[1], block_size, queried_tokens),
            .cpu_share =
                MatchedTokens(candidate.depths[2], block_size, queried_tokens),
            .disk =
                MatchedTokens(candidate.depths[3], block_size, queried_tokens)};
        result.dp.emplace(candidate.rank, match.device);
        result.rank_matches.emplace(candidate.rank, match);
        result.device = std::max(result.device, match.device);
        result.cpu_local = std::max(result.cpu_local, match.cpu_local);
        result.cpu_share = std::max(result.cpu_share, match.cpu_share);
        result.disk = std::max(result.disk, match.disk);
        result.longest_match_tokens = result.disk;
    }
    if (!chain_error->empty()) {
        return {};
    }
    return results;
}

}  // namespace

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

    std::shared_ptr<ContextState> state;
    {
        std::unique_lock map_lock(context_map_mutex_);
        auto [it, inserted] =
            contexts_.try_emplace(registration.context, std::move(candidate));
        if (inserted) {
            return {.inserted = true, .created_context = true, .error = ""};
        }
        state = it->second;
    }

    std::unique_lock state_lock(state->mutex);
    if (state->profile != registration.profile) {
        return {.error =
                    "registration conflicts with the ContextKey hash profile"};
    }
    if (!MatchesLayout(state->hybrid, registration.layout)) {
        return {.error =
                    "registration conflicts with the ContextKey cache layout"};
    }
    if (state->extra_key_format && registration.extra_key_format &&
        *state->extra_key_format != *registration.extra_key_format) {
        return {
            .error =
                "registration conflicts with the ContextKey extra-key format: "
                "vLLM < v0.31 and >= v0.31 cannot share a context"};
    }
    auto publisher = state->instance_publishers.find(registration.instance_id);
    if (publisher != state->instance_publishers.end()) {
        auto rank = publisher->second.find(registration.dp_rank);
        if (rank != publisher->second.end() &&
            rank->second != registration.publisher_kind) {
            return {
                .error =
                    "registration conflicts with the engine publisher kind"};
        }
    }
    if (state->hybrid) {
        if (auto error = state->hybrid->Register(registration.instance_id,
                                                 registration.dp_rank,
                                                 registration.readable_domains);
            !error.empty()) {
            return {.error = std::move(error)};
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
    return {.inserted = inserted, .error = ""};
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
    std::shared_ptr<ContextState> state;
    {
        std::unique_lock lock(context_map_mutex_);
        auto [it, inserted] =
            contexts_.try_emplace(context, std::move(candidate));
        if (inserted) {
            if (created_context) *created_context = true;
            return "";
        }
        state = it->second;
    }
    std::shared_lock lock(state->mutex);
    if (state->profile != profile)
        return "hash profile conflicts with registered context";
    if (!MatchesLayout(state->hybrid, layout))
        return "cache layout conflicts with registered context";
    return "";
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
    std::unique_lock lock(state->mutex);
    if (state->profile != profile || !state->hybrid)
        return "deployment conflicts with context profile/layout";
    return state->hybrid->ActivateDeployment(binding, instance, rank);
}

bool PrefixCacheTable::GetDeployment(const ContextKey& context,
                                     SourceLayout* binding) const {
    const auto state = LoadContextState(context);
    if (!state) return false;
    std::shared_lock lock(state->mutex);
    if (!state->hybrid) return false;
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

    std::shared_lock state_lock(state->mutex);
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
    auto instance = state->instance_ranks.find(instance_id);
    if (instance != state->instance_ranks.end()) {
        instance->second.erase(dp_rank);
        if (instance->second.empty()) {
            state->instance_ranks.erase(instance);
        }
    }
    auto publisher = state->instance_publishers.find(instance_id);
    if (publisher != state->instance_publishers.end()) {
        publisher->second.erase(dp_rank);
        if (publisher->second.empty()) {
            state->instance_publishers.erase(publisher);
        }
    }

    if (state->hybrid) {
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
        std::erase_if(presence.vllm_cpu_chunk_end_refs, [&](const auto& ref) {
            return ref.first.instance_id == instance_id &&
                   ref.first.dp_rank == dp_rank;
        });
        std::erase_if(presence.disk_owners, matches_engine);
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

    std::unique_lock state_lock(state->mutex);
    if (state->hybrid) return "special-KV context requires a grouped mutation";
    auto instance = state->instance_ranks.find(mutation.owner.instance_id);
    if (instance == state->instance_ranks.end() ||
        !instance->second.contains(mutation.owner.dp_rank)) {
        return "engine owner instance/rank is not registered";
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
            presence.device_owners.insert(mutation.owner);
        } else if (mutation.tier == StorageTier::kCpuLocal) {
            presence.cpu_local_owners.insert(mutation.owner);
            if (vllm_local) {
                ++presence.cpu_local_refs[mutation.owner];
                if (prefix == mutation.prefixes.back()) {
                    ++presence.vllm_cpu_chunk_end_refs[mutation.owner];
                }
            }
        } else {
            presence.disk_owners.insert(mutation.owner);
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
    if (state->hybrid) return "special-KV context requires a grouped mutation";
    // Only prefixes in the mutation can become empty, so avoid a full scan.
    for (ProjectedPrefix prefix : mutation.prefixes) {
        auto block = state->blocks.find(prefix);
        if (block != state->blocks.end()) {
            if (mutation.tier == StorageTier::kDevice) {
                block->second.device_owners.erase(mutation.owner);
            } else if (mutation.tier == StorageTier::kCpuLocal) {
                if (prefix == mutation.prefixes.back()) {
                    auto& ends = block->second.vllm_cpu_chunk_end_refs;
                    if (auto end = ends.find(mutation.owner);
                        end != ends.end()) {
                        if (--end->second == 0) {
                            ends.erase(end);
                        }
                    }
                }
                auto& refs = block->second.cpu_local_refs;
                if (auto ref = refs.find(mutation.owner); ref != refs.end()) {
                    if (--ref->second > 0) {
                        continue;  // another resident chunk still holds it
                    }
                    refs.erase(ref);
                }
                block->second.cpu_local_owners.erase(mutation.owner);
            } else {
                block->second.disk_owners.erase(mutation.owner);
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
    if (state->hybrid) {
        state->hybrid->Clear(clear.owner.source_stream, std::nullopt,
                             clear.tier);
        return "";
    }
    for (auto& [unused_prefix, presence] : state->blocks) {
        (void)unused_prefix;
        if (!clear.tier || *clear.tier == StorageTier::kDevice) {
            presence.device_owners.erase(clear.owner);
        }
        if (!clear.tier || *clear.tier == StorageTier::kCpuLocal) {
            presence.cpu_local_owners.erase(clear.owner);
            presence.cpu_local_refs.erase(clear.owner);
            presence.vllm_cpu_chunk_end_refs.erase(clear.owner);
        }
        if (!clear.tier || *clear.tier == StorageTier::kDisk) {
            presence.disk_owners.erase(clear.owner);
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
            std::erase_if(
                presence.cpu_local_owners, [&](const EngineOwner& owner) {
                    auto instance =
                        state->instance_publishers.find(owner.instance_id);
                    if (instance == state->instance_publishers.end()) {
                        return false;
                    }
                    auto rank = instance->second.find(owner.dp_rank);
                    return rank != instance->second.end() &&
                           rank->second == common::PublisherKind::kVllm;
                });
            std::erase_if(presence.cpu_local_refs, [&](const auto& ref) {
                return !presence.cpu_local_owners.contains(ref.first);
            });
            std::erase_if(
                presence.vllm_cpu_chunk_end_refs, [&](const auto& ref) {
                    return !presence.cpu_local_owners.contains(ref.first);
                });
        } else {
            presence.disk_owners.insert(mutation.owner);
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
    if (state->hybrid) return "special-KV context requires a grouped mutation";
    // Only prefixes in the mutation can become empty, so avoid a full scan.
    for (ProjectedPrefix prefix : mutation.prefixes) {
        auto block = state->blocks.find(prefix);
        if (block != state->blocks.end()) {
            if (mutation.tier == StorageTier::kCpuShare) {
                block->second.cpu_share_owners.erase(mutation.owner);
            } else {
                block->second.disk_owners.erase(mutation.owner);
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
            presence.disk_owners.erase(clear.owner);
        }
    }
    EraseEmptyBlocks(*state);
    return "";
}

std::string PrefixCacheTable::StoreGrouped(const GroupMutation& mutation) {
    if (auto error = ValidateContext(mutation.context); !error.empty())
        return error;
    auto state = LoadContextState(mutation.context);
    if (!state || !state->hybrid) return "special-KV context is not registered";
    std::unique_lock lock(state->mutex);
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
    if (!state->hybrid) return "special-KV context is not registered";
    std::unique_lock lock(state->mutex);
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
    if (!state->hybrid) return "special-KV context is not registered";
    std::unique_lock lock(state->mutex);
    state->hybrid->Clear(source, backend);
    return "";
}

std::map<std::string, CacheHitResult> PrefixCacheTable::Query(
    const ContextKey& context, std::span<const int32_t> token_ids,
    std::optional<std::string> cache_salt,
    std::optional<std::string> instance_filter) const {
    std::map<std::string, CacheHitResult> results;
    auto state = LoadContextState(context);
    if (!state) {
        return results;
    }

    if (state->hybrid) {
        return state->hybrid->Query(*state, context, token_ids, cache_salt,
                                    instance_filter);
    }

    // Resolve the optional filter and copy rank sets before probing. The copies
    // remain valid while the probe releases and reacquires state.mutex.
    std::map<std::string, std::set<int64_t>> selected_instances;
    auto extra_key_format = VllmExtraKeyFormat::kUntagged;
    const bool needs_extra_key_format =
        DependsOnExtraKeyFormat(state->profile, context, cache_salt);
    {
        std::shared_lock select_lock(state->mutex);
        if (instance_filter.has_value()) {
            auto instance = state->instance_ranks.find(*instance_filter);
            if (instance == state->instance_ranks.end()) {
                return results;
            }
            selected_instances.emplace(instance->first, instance->second);
        } else {
            selected_instances = state->instance_ranks;
        }
        if (needs_extra_key_format) {
            extra_key_format =
                state->extra_key_format.value_or(VllmExtraKeyFormat::kUntagged);
        }
    }
    if (selected_instances.empty()) {
        return results;
    }

    // The profile is immutable, and the shared_ptr keeps state alive while the
    // hash strategy and chain are built without holding state.mutex.
    std::string strategy_error;
    auto strategy =
        CreateHashStrategy(state->profile, &strategy_error, HashDomain::kRaw,
                           std::nullopt, extra_key_format);
    if (!strategy) {
        LOG(ERROR) << "Registered hash profile became invalid: "
                   << strategy_error;
        return results;
    }

    std::string chain_error;
    auto chain = strategy->CreateChain(context, token_ids,
                                       std::move(cache_salt), &chain_error);
    if (!chain) {
        LOG(ERROR) << "Query hash chain setup failed: " << chain_error;
        return results;
    }
    const size_t block_count = chain->BlockCount();
    // Reusable logical KV positions carried by this query. The bigram chains
    // hash token pairs, so n raw tokens cover n - 1 positions and the chain is
    // built over that length. Capping at the raw count there would still let a
    // full match report one position no indexed block holds.
    const size_t queried_tokens =
        (state->profile.strategy == "sglang_bigram" && !token_ids.empty())
            ? token_ids.size() - 1
            : token_ids.size();

    // Probe indexed block presence in chunks. Hashing runs outside the lock;
    // each chunk holds a shared lock only for table lookups.
    constexpr size_t kProbeChunkMin = 8;
    constexpr size_t kProbeChunkMax = 512;
    size_t chunk = kProbeChunkMin;
    size_t probe_depth = 0;
    bool probe_stalled = false;
    while (!probe_stalled && probe_depth < block_count) {
        const size_t chunk_end = std::min(probe_depth + chunk, block_count);
        chunk = std::min(chunk * 2, kProbeChunkMax);
        // Compute hashes without holding state.mutex; retain any error for the
        // final check below.
        for (size_t i = probe_depth; i < chunk_end; ++i) {
            if (chain->At(i, &chain_error) == nullptr) {
                probe_stalled = true;
                break;
            }
        }
        std::shared_lock probe_lock(state->mutex);
        while (probe_depth < chunk_end) {
            const HashBlock* hashed = chain->At(probe_depth, &chain_error);
            if (hashed == nullptr ||
                !state->blocks.contains(hashed->projected)) {
                probe_stalled = true;
                break;
            }
            ++probe_depth;
        }
    }

    std::shared_lock state_lock(state->mutex);

    size_t candidate_count = 0;
    for (const auto& [instance_id, ranks] : selected_instances) {
        candidate_count += ranks.size();
    }
    if (candidate_count > 1) {
        results = MatchMultipleCandidates(
            *state, selected_instances, candidate_count, *chain, block_count,
            context.block_size, queried_tokens, &chain_error);
        if (!chain_error.empty()) {
            LOG(ERROR) << "Query hash computation failed: " << chain_error;
            return {};
        }
        return results;
    }

    // Hashes needed by the probe are memoized, so the final read-locked walk
    // performs only vector access and indexed lookups.
    auto advance_cursor = [&](size_t& cursor, const auto& present) {
        while (cursor < block_count) {
            const HashBlock* hashed = chain->At(cursor, &chain_error);
            if (hashed == nullptr) {
                cursor = block_count;  // stall every remaining walk
                return;
            }
            auto block = state->blocks.find(hashed->projected);
            if (block == state->blocks.end() || !present(block->second)) {
                break;
            }
            ++cursor;
        }
    };

    // vLLM looks up one OffloadKey per chunk, not one key per block. Commit a
    // local run only when its last block is a recorded chunk boundary; a prompt
    // suffix or a partial run from another request's chunk is not loadable.
    auto advance_chunked_cursor = [&](size_t& cursor, const auto& present,
                                      const auto& chunk_end,
                                      const auto& device_hit) {
        while (cursor < block_count) {
            // Device blocks are directly loadable and need no OffloadKey. Only
            // a run backed by the CPU tier has to end at a complete chunk key.
            const HashBlock* current = chain->At(cursor, &chain_error);
            if (current == nullptr) {
                cursor = block_count;
                return;
            }
            auto current_block = state->blocks.find(current->projected);
            if (current_block != state->blocks.end() &&
                device_hit(current_block->second)) {
                ++cursor;
                continue;
            }

            size_t chunk_cursor = cursor;
            bool complete_chunk = false;
            while (chunk_cursor < block_count) {
                const HashBlock* hashed = chain->At(chunk_cursor, &chain_error);
                if (hashed == nullptr) {
                    cursor = block_count;
                    return;
                }
                auto block = state->blocks.find(hashed->projected);
                if (block == state->blocks.end() || !present(block->second)) {
                    break;
                }
                if (chunk_end(block->second)) {
                    cursor = chunk_cursor + 1;
                    complete_chunk = true;
                    break;
                }
                ++chunk_cursor;
            }
            if (!complete_chunk) {
                break;
            }
        }
    };

    for (const auto& [instance_id, ranks] : selected_instances) {
        CacheHitResult result;

        for (int64_t rank : ranks) {
            auto engine_present = [&](const std::set<EngineOwner>& owners) {
                return std::any_of(owners.begin(), owners.end(),
                                   [&](const EngineOwner& owner) {
                                       return owner.instance_id ==
                                                  instance_id &&
                                              owner.dp_rank == rank;
                                   });
            };
            auto device_present = [&](const BlockPresence& block) {
                return engine_present(block.device_owners);
            };

            size_t cursor = 0;
            advance_cursor(cursor, device_present);

            RankCacheHitResult rank_match;
            rank_match.device =
                MatchedTokens(cursor, context.block_size, queried_tokens);

            auto accessible = [&](const std::set<TierOwner>& owners) {
                return std::any_of(
                    owners.begin(), owners.end(), [&](const TierOwner& owner) {
                        const auto* engine = std::get_if<EngineOwner>(&owner);
                        return !engine || (engine->instance_id == instance_id &&
                                           engine->dp_rank == rank);
                    });
            };
            auto local_present = [&](const BlockPresence& block) {
                return device_present(block) ||
                       engine_present(block.cpu_local_owners);
            };
            auto chunk_end_present = [&](const BlockPresence& block) {
                return std::any_of(block.vllm_cpu_chunk_end_refs.begin(),
                                   block.vllm_cpu_chunk_end_refs.end(),
                                   [&](const auto& entry) {
                                       const auto& owner = entry.first;
                                       return owner.instance_id ==
                                                  instance_id &&
                                              owner.dp_rank == rank;
                                   });
            };
            const bool vllm_rank =
                state->instance_publishers.at(instance_id).at(rank) ==
                common::PublisherKind::kVllm;
            if (vllm_rank) {
                advance_chunked_cursor(cursor, local_present, chunk_end_present,
                                       device_present);
            } else {
                advance_cursor(cursor, local_present);
            }
            // The allowed sets are nested; keep one cursor for all four tiers.
            // Each successful prefix is visited once per rank, not per tier.
            rank_match.cpu_local =
                MatchedTokens(cursor, context.block_size, queried_tokens);

            // Do not let a partial local chunk leak into the cumulative tiers.
            // A genuinely independent shared/disk prefix may still continue
            // when the next block is not part of that local run.
            bool partial_local_chunk = false;
            if (vllm_rank && cursor < block_count) {
                const HashBlock* hashed = chain->At(cursor, &chain_error);
                if (hashed != nullptr) {
                    auto block = state->blocks.find(hashed->projected);
                    partial_local_chunk = block != state->blocks.end() &&
                                          local_present(block->second);
                }
            }
            auto shared_present = [&](const BlockPresence& block) {
                return !block.cpu_share_owners.empty() || local_present(block);
            };
            if (!partial_local_chunk) {
                advance_cursor(cursor, shared_present);
            }
            rank_match.cpu_share =
                MatchedTokens(cursor, context.block_size, queried_tokens);

            if (!partial_local_chunk) {
                advance_cursor(cursor, [&](const BlockPresence& block) {
                    return shared_present(block) ||
                           accessible(block.disk_owners);
                });
            }
            rank_match.disk =
                MatchedTokens(cursor, context.block_size, queried_tokens);

            result.dp.emplace(rank, rank_match.device);
            result.rank_matches.emplace(rank, rank_match);
            result.device = std::max(result.device, rank_match.device);
            result.cpu_local = std::max(result.cpu_local, rank_match.cpu_local);
            result.cpu_share = std::max(result.cpu_share, rank_match.cpu_share);
            result.disk = std::max(result.disk, rank_match.disk);
        }
        result.longest_match_tokens = result.disk;
        results.emplace(instance_id, std::move(result));
    }
    if (!chain_error.empty()) {
        LOG(ERROR) << "Query hash computation failed: " << chain_error;
        return {};
    }
    return results;
}

GlobalView PrefixCacheTable::GetGlobalView() const {
    GlobalView view;
    std::vector<std::pair<ContextKey, std::shared_ptr<ContextState>>> contexts;
    {
        std::shared_lock map_lock(context_map_mutex_);
        contexts.reserve(contexts_.size());
        for (const auto& item : contexts_) {
            contexts.push_back(item);
        }
    }

    view.context_count = static_cast<int32_t>(contexts.size());
    view.contexts.reserve(contexts.size());
    for (const auto& [context, state] : contexts) {
        std::shared_lock state_lock(state->mutex);
        ContextView context_view;
        context_view.context = context;
        context_view.profile = state->profile;
        context_view.instance_ranks = state->instance_ranks;
        context_view.prefix_count =
            state->hybrid ? state->hybrid->PrefixCount() : state->blocks.size();
        view.contexts.push_back(std::move(context_view));
    }
    return view;
}

}  // namespace mooncake::conductor::prefixindex
