#include "conductor/prefixindex/prefix_indexer.h"

#include <glog/logging.h>

#include <algorithm>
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

}  // namespace

bool EngineRankPolicy::HasScopedSharedOwner(
    const common::SharedBackendIds& ids,
    const std::set<SharedObjectOwner>& owners) {
    if (ids.empty()) {
        return false;
    }
    return std::any_of(owners.begin(), owners.end(),
                       [&](const SharedObjectOwner& owner) {
                           return ids.contains(owner.backend_id);
                       });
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
    if (registration.shared_backend_ids &&
        registration.shared_backend_ids->contains("")) {
        return {.error = "shared_backend_ids must contain non-empty strings"};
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
    const EngineRankPolicy policy{registration.publisher_kind,
                                  registration.shared_backend_ids};
    if (registration.layout) {
        candidate->hybrid = std::make_shared<HybridIndex>(registration.layout);
        candidate->hybrid->Register(registration.instance_id,
                                    registration.dp_rank,
                                    registration.readable_domains);
    }
    candidate->instance_ranks[registration.instance_id].insert(
        registration.dp_rank);
    candidate->instance_policies[registration.instance_id].emplace(
        registration.dp_rank, policy);

    std::shared_ptr<ContextState> state;
    {
        std::unique_lock map_lock(context_map_mutex_);
        auto [it, inserted] =
            contexts_.try_emplace(registration.context, std::move(candidate));
        if (inserted) {
            return {.inserted = true, .error = ""};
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
    auto instance = state->instance_policies.find(registration.instance_id);
    if (instance != state->instance_policies.end()) {
        auto rank = instance->second.find(registration.dp_rank);
        if (rank != instance->second.end()) {
            if (rank->second.publisher_kind != policy.publisher_kind) {
                return {.error =
                            "registration conflicts with the engine "
                            "publisher kind"};
            }
            if (rank->second.shared_backend_ids != policy.shared_backend_ids) {
                return {.error =
                            "registration conflicts with the engine "
                            "shared_backend_ids"};
            }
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
    const bool inserted = state->instance_ranks[registration.instance_id]
                              .insert(registration.dp_rank)
                              .second;
    state->instance_policies[registration.instance_id].emplace(
        registration.dp_rank, policy);
    return {.inserted = inserted, .error = ""};
}

std::string PrefixCacheTable::BindLayout(
    const ContextKey& context, const HashProfile& profile,
    std::shared_ptr<const CacheLayout> layout) {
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
        if (inserted) return "";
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
    auto policies = state->instance_policies.find(instance_id);
    if (policies != state->instance_policies.end()) {
        policies->second.erase(dp_rank);
        if (policies->second.empty()) {
            state->instance_policies.erase(policies);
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
        std::erase_if(presence.disk_owners, matches_engine);
    }
    EraseEmptyBlocks(*state);
    return "";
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
    const EngineRankPolicy* vllm_local = nullptr;
    if (mutation.tier == StorageTier::kCpuLocal) {
        const auto& policy =
            state->instance_policies.at(mutation.owner.instance_id)
                .at(mutation.owner.dp_rank);
        if (policy.publisher_kind == common::PublisherKind::kVllm) {
            vllm_local = &policy;
        }
    }
    for (ProjectedPrefix prefix : mutation.prefixes) {
        if (vllm_local) {
            auto existing = state->blocks.find(prefix);
            if (existing != state->blocks.end() &&
                vllm_local->HasAccessibleSharedOwner(
                    existing->second.cpu_share_owners)) {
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

    std::unique_lock state_lock(state->mutex);
    if (state->hybrid) return "special-KV context requires a grouped mutation";
    for (ProjectedPrefix prefix : mutation.prefixes) {
        auto& presence = state->blocks[prefix];
        if (mutation.tier == StorageTier::kCpuShare) {
            presence.cpu_share_owners.insert(mutation.owner);
            std::erase_if(
                presence.cpu_local_owners, [&](const EngineOwner& owner) {
                    auto instance =
                        state->instance_policies.find(owner.instance_id);
                    if (instance == state->instance_policies.end()) {
                        return false;
                    }
                    auto rank = instance->second.find(owner.dp_rank);
                    return rank != instance->second.end() &&
                           rank->second.publisher_kind ==
                               common::PublisherKind::kVllm &&
                           rank->second.CanAccessSharedBackend(
                               mutation.owner.backend_id);
                });
            std::erase_if(presence.cpu_local_refs, [&](const auto& ref) {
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

    // The profile is immutable, and the shared_ptr keeps state alive while the
    // hash strategy and chain are built without holding state.mutex.
    std::string strategy_error;
    auto strategy = CreateHashStrategy(state->profile, &strategy_error);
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

    // Resolve the optional filter and copy rank sets before probing. The copies
    // remain valid while the probe releases and reacquires state.mutex.
    std::map<std::string, std::set<int64_t>> selected_instances;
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
    }
    if (selected_instances.empty()) {
        return results;
    }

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

    for (const auto& [instance_id, ranks] : selected_instances) {
        CacheHitResult result;
        // The rank set was selected before hashing, outside this lock. Never
        // fall back to unrestricted visibility for a concurrently removed or
        // re-registered rank; use only its current registration policy.
        auto instance = state->instance_policies.find(instance_id);
        if (instance == state->instance_policies.end()) {
            continue;
        }

        for (int64_t rank : ranks) {
            auto policy_it = instance->second.find(rank);
            if (policy_it == instance->second.end()) {
                continue;
            }
            const auto& policy = policy_it->second;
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
                        if (engine) {
                            return engine->instance_id == instance_id &&
                                   engine->dp_rank == rank;
                        }
                        return policy.CanAccessSharedBackend(
                            std::get<SharedObjectOwner>(owner).backend_id);
                    });
            };
            auto local_present = [&](const BlockPresence& block) {
                return device_present(block) ||
                       engine_present(block.cpu_local_owners);
            };
            // The allowed sets are nested; keep one cursor for all four tiers.
            // Each successful prefix is visited once per rank, not per tier.
            advance_cursor(cursor, local_present);
            rank_match.cpu_local =
                MatchedTokens(cursor, context.block_size, queried_tokens);

            auto shared_present = [&](const BlockPresence& block) {
                return policy.HasAccessibleSharedOwner(
                           block.cpu_share_owners) ||
                       local_present(block);
            };
            advance_cursor(cursor, shared_present);
            rank_match.cpu_share =
                MatchedTokens(cursor, context.block_size, queried_tokens);

            advance_cursor(cursor, [&](const BlockPresence& block) {
                return shared_present(block) || accessible(block.disk_owners);
            });
            rank_match.disk =
                MatchedTokens(cursor, context.block_size, queried_tokens);

            result.dp.emplace(rank, rank_match.device);
            result.rank_matches.emplace(rank, rank_match);
            result.device = std::max(result.device, rank_match.device);
            result.cpu_local = std::max(result.cpu_local, rank_match.cpu_local);
            result.cpu_share = std::max(result.cpu_share, rank_match.cpu_share);
            result.disk = std::max(result.disk, rank_match.disk);
        }
        if (!result.rank_matches.empty()) {
            result.longest_match_tokens = result.disk;
            results.emplace(instance_id, std::move(result));
        }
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
