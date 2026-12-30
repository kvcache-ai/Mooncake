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
#include "conductor/prefixindex/layout_parser.h"

namespace mooncake::conductor::prefixindex {

namespace {

constexpr size_t kMaxInlineMigrationBlocks = 4096;
constexpr size_t kHybridRecordsPerBlockCap = 64;
constexpr size_t kHybridHardRecordCeiling = 16000000;

bool IsSglangProfile(const HashProfile& profile) {
    return profile.strategy == "sglang" || profile.strategy == "sglang_bigram";
}

size_t ComputeHybridMaxRecords(size_t max_blocks) {
    if (max_blocks == 0) return 0;
    if (max_blocks > kHybridHardRecordCeiling / kHybridRecordsPerBlockCap) {
        return kHybridHardRecordCeiling;
    }
    return max_blocks * kHybridRecordsPerBlockCap;
}

void ApplyHybridCapacity(CacheLayout& layout, size_t max_blocks) {
    layout.max_blocks = max_blocks;
    layout.max_records = ComputeHybridMaxRecords(max_blocks);
}

SourceLayout NormalizeSourceLayoutForCapacity(const SourceLayout& source,
                                              size_t max_blocks) {
    SourceLayout copy = source;
    if (copy.layout) {
        auto adjusted = std::make_shared<CacheLayout>(*copy.layout);
        ApplyHybridCapacity(*adjusted, max_blocks);
        copy.layout = std::move(adjusted);
    }
    return copy;
}

bool MatchesLayout(const std::shared_ptr<HybridIndex>& index,
                   const std::shared_ptr<const CacheLayout>& requested) {
    // Wildcard: an engine or Mooncake publisher without an explicit layout is
    // compatible with any existing Ordinary or Hybrid context.
    if (!requested) return true;
    if (!index) return false;
    const auto& current = index->Layout();
    return current == *requested ||
           (!current.unavailable_reason.empty() &&
            !requested->unavailable_reason.empty() &&
            requested->id == current.id &&
            requested->hash_unit_tokens == current.hash_unit_tokens);
}

bool HasConfirmedMambaGroup(const CacheLayout& layout) {
    return std::any_of(layout.groups.begin(), layout.groups.end(),
                       [](const CacheGroupLayout& group) {
                           return group.policy_confirmed &&
                                  (group.event_kind == "mamba" ||
                                   group.match == MatchPolicy::kCheckpoint);
                       });
}

std::string FormatLayoutGroupsSummary(const CacheLayout& layout) {
    std::string out;
    for (size_t i = 0; i < layout.groups.size(); ++i) {
        if (i > 0) out += ',';
        const auto& g = layout.groups[i];
        out += g.id;
        out += ':';
        if (!g.event_kind.empty()) {
            out += g.event_kind;
        } else if (g.match == MatchPolicy::kCheckpoint) {
            out += "checkpoint";
        } else if (g.match == MatchPolicy::kWindow) {
            out += "window";
        } else {
            out += "dense";
        }
        out += '(';
        out += std::to_string(g.block_tokens);
        if (g.match == MatchPolicy::kWindow && g.window_tokens > 0) {
            out += ",win=";
            out += std::to_string(g.window_tokens);
        }
        if (!g.policy_confirmed) {
            out += ",provisional";
        }
        out += ')';
    }
    return out;
}

void FillLayoutSnapshotLocked(const ContextState& state, bool* is_hybrid,
                              SourceLayout* out_layout, uint64_t* out_version) {
    if (out_version) {
        *out_version = state.layout_version.load(std::memory_order_acquire);
    }
    if (is_hybrid) {
        *is_hybrid = (state.hybrid != nullptr);
    }
    if (out_layout) {
        if (state.hybrid) {
            *out_layout = state.hybrid->CurrentSourceLayout();
        } else {
            *out_layout = SourceLayout{};
        }
    }
}

void FailCloseLocked(
    ContextState& state, const ContextKey& context, const std::string& reason,
    std::unordered_map<ProjectedPrefix, BlockPresence>* old_blocks,
    std::list<ProjectedPrefix>* old_write_order,
    std::unordered_map<ProjectedPrefix, std::list<ProjectedPrefix>::iterator>*
        old_order_pos) {
    const bool sglang = IsSglangProfile(state.profile);
    auto fail_layout = std::make_shared<CacheLayout>();
    fail_layout->id = context.model_name;
    fail_layout->hash_unit_tokens = context.block_size;
    fail_layout->alignment_tokens = context.block_size;
    fail_layout->require_dense_group = !sglang;
    ApplyHybridCapacity(*fail_layout, state.max_blocks);
    fail_layout->hash_domains = {sglang ? HashDomain::kSglangStorage
                                        : HashDomain::kRaw};
    fail_layout->unavailable_reason = reason;

    SourceLayout fail_source;
    fail_source.layout = fail_layout;
    fail_source.source = sglang ? LayoutSource::kSglang : LayoutSource::kVllm;
    fail_source.storage_domain = "context-default";
    fail_source.readable_domains = state.default_readable_domains;
    fail_source.hash_domain = fail_layout->hash_domains.front();
    fail_source.dynamic_groups_allowed = false;

    if (state.hybrid) {
        state.hybrid->ClearAll();
        state.hybrid->UpdateLayout(fail_layout, std::move(fail_source));
    } else {
        auto hybrid =
            std::make_shared<HybridIndex>(fail_layout, std::move(fail_source));
        for (const auto& [inst, ranks] : state.instance_ranks) {
            for (int64_t rank : ranks) {
                hybrid->Register(inst, rank, state.default_readable_domains);
            }
        }
        state.hybrid = std::move(hybrid);
        *old_blocks = std::move(state.blocks);
        *old_write_order = std::move(state.write_order);
        *old_order_pos = std::move(state.order_pos);
        state.blocks.clear();
        state.write_order.clear();
        state.order_pos.clear();
    }
    state.sglang_probe_pending = false;
    state.layout_version.fetch_add(1, std::memory_order_release);
    LOG(WARNING) << "Special-KV context fail-closed model="
                 << context.model_name << " tenant=" << context.tenant_id
                 << " block_size=" << context.block_size
                 << " reason=" << reason;
}

bool HasOrdinaryDeviceBlocks(const ContextState& state) {
    for (const auto& [unused_prefix, presence] : state.blocks) {
        (void)unused_prefix;
        if (!presence.device_owners.empty()) {
            return true;
        }
    }
    return false;
}

void EnsureProvisionalGroupZeroIfNeeded(CacheLayout& next_layout,
                                        SourceLayout& next_source,
                                        bool* changed) {
    bool has_positive_group = false;
    for (const auto& [gid, unused_slot] : next_source.groups) {
        (void)unused_slot;
        if (gid > 0) {
            has_positive_group = true;
            break;
        }
    }
    if (has_positive_group && !next_source.groups.contains(0)) {
        CacheGroupLayout prov;
        prov.id = "0";
        prov.match = MatchPolicy::kDense;
        prov.block_tokens = next_layout.hash_unit_tokens;
        prov.alignment_tokens = next_layout.hash_unit_tokens;
        prov.required = true;
        prov.policy_confirmed = false;
        prov.parts = {"any"};
        const size_t slot = next_layout.groups.size();
        next_layout.groups.push_back(std::move(prov));
        next_source.groups.emplace(0, slot);
        if (changed) *changed = true;
    }
}

void MigrateOrdinaryVllmBlocksLocked(
    const ContextState& state, const ContextKey& context,
    CacheLayout& next_layout, SourceLayout& next_source,
    const std::shared_ptr<HybridIndex>& hybrid,
    const ExtractStoreGroupIdFn& extract_store_group_id) {
    if (state.blocks.size() > kMaxInlineMigrationBlocks) {
        LOG(WARNING)
            << "Skipping inline Ordinary->Hybrid migration; block count="
            << state.blocks.size() << " exceeds limit="
            << kMaxInlineMigrationBlocks << " model=" << context.model_name;
        return;
    }
    // Reverse iterate write_order (oldest -> newest) so HybridIndex::Store's
    // push_front preserves the original LRU order.
    for (auto it = state.write_order.rbegin(); it != state.write_order.rend();
         ++it) {
        const ProjectedPrefix prefix = *it;
        auto block_it = state.blocks.find(prefix);
        if (block_it == state.blocks.end()) continue;
        const BlockPresence& presence = block_it->second;
        if (!presence.device_owners.empty()) {
            auto g0_it = next_source.groups.find(0);
            if (g0_it != next_source.groups.end()) {
                for (const auto& owner : presence.device_owners) {
                    // Grouped queries cannot recompute lookahead hashes.
                    if (state.instance_lookahead.contains(owner.instance_id)) {
                        continue;
                    }
                    GroupMutation m{
                        .context = context,
                        .prefixes = {prefix},
                        .group = g0_it->second,
                        .part = std::nullopt,
                        .tier = StorageTier::kDevice,
                        .owner = owner,
                        .hash_domain = HashDomain::kRaw,
                    };
                    if (hybrid->Validate(m).empty()) {
                        hybrid->Store(m);
                    }
                }
            }
        }
        auto migrate_shared = [&](const SharedObjectOwner& owner,
                                  StorageTier tier) {
            if (!extract_store_group_id) return;
            const auto gid = extract_store_group_id(owner.object_id);
            if (!gid.has_value() || *gid < 0) return;
            auto g_it = next_source.groups.find(*gid);
            if (g_it == next_source.groups.end()) {
                CacheGroupLayout prov;
                prov.id = std::to_string(*gid);
                prov.match = MatchPolicy::kDense;
                prov.block_tokens = context.block_size;
                prov.alignment_tokens = context.block_size;
                prov.required = true;
                prov.policy_confirmed = false;
                prov.parts = {"any"};
                const size_t slot = next_layout.groups.size();
                next_layout.groups.push_back(std::move(prov));
                next_source.groups.emplace(*gid, slot);
                EnsureProvisionalGroupZeroIfNeeded(next_layout, next_source,
                                                   nullptr);
                auto updated = std::make_shared<const CacheLayout>(next_layout);
                next_source.layout = updated;
                hybrid->UpdateLayout(updated, next_source);
                g_it = next_source.groups.find(*gid);
            }
            GroupMutation m{
                .context = context,
                .prefixes = {prefix},
                .group = g_it->second,
                .part = 0,
                .tier = tier,
                .owner = owner,
                .storage_domain = next_source.storage_domain,
                .replica = "default",
                .hash_domain = HashDomain::kRaw,
            };
            if (hybrid->Validate(m).empty()) {
                hybrid->Store(m);
            }
        };
        for (const auto& owner : presence.cpu_share_owners) {
            migrate_shared(owner, StorageTier::kCpuShare);
        }
        for (const auto& tier_owner : presence.disk_owners) {
            if (const auto* shared =
                    std::get_if<SharedObjectOwner>(&tier_owner)) {
                migrate_shared(*shared, StorageTier::kDisk);
            }
        }
        // Do not migrate vLLM cpu_local_owners.
    }
}

void MigrateOrdinarySglangBlocksLocked(
    const ContextState& state, const ContextKey& context,
    const SourceLayout& next_source,
    const std::shared_ptr<HybridIndex>& hybrid,
    const ParseSglangStoredObjectFn& parse_sglang_object) {
    if (!parse_sglang_object || next_source.objects.empty()) return;
    if (state.blocks.size() > kMaxInlineMigrationBlocks) {
        LOG(WARNING) << "Skipping inline SGLang Ordinary->Hybrid migration; "
                        "block count="
                     << state.blocks.size() << " exceeds limit="
                     << kMaxInlineMigrationBlocks
                     << " model=" << context.model_name;
        return;
    }
    const std::string domain = next_source.storage_domain.empty()
                                   ? "context-default"
                                   : next_source.storage_domain;
    for (auto it = state.write_order.rbegin(); it != state.write_order.rend();
         ++it) {
        auto block_it = state.blocks.find(*it);
        if (block_it == state.blocks.end()) continue;
        const BlockPresence& presence = block_it->second;
        auto migrate_shared = [&](const SharedObjectOwner& owner,
                                  StorageTier tier) {
            std::string ns_prefix;
            std::string comp_suffix;
            ProjectedPrefix parsed_prefix;
            if (!parse_sglang_object(owner.object_id, &ns_prefix, &comp_suffix,
                                     &parsed_prefix)) {
                return;
            }
            const ObjectPartRule* matched = nullptr;
            for (const auto& rule : next_source.objects) {
                if (rule.key_prefix == ns_prefix &&
                    rule.key_suffix == comp_suffix) {
                    if (matched != nullptr) return;  // ambiguous
                    matched = &rule;
                }
            }
            if (matched == nullptr) return;
            GroupMutation m{
                .context = context,
                .prefixes = {parsed_prefix},
                .group = matched->group,
                .part = matched->part,
                .tier = tier,
                .owner = owner,
                .storage_domain = domain,
                .replica = matched->replica,
                .hash_domain = next_source.hash_domain,
            };
            if (hybrid->Validate(m).empty()) {
                hybrid->Store(m);
            }
        };
        for (const auto& owner : presence.cpu_share_owners) {
            migrate_shared(owner, StorageTier::kCpuShare);
        }
        for (const auto& tier_owner : presence.disk_owners) {
            if (const auto* shared =
                    std::get_if<SharedObjectOwner>(&tier_owner)) {
                migrate_shared(*shared, StorageTier::kDisk);
            }
        }
    }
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

std::map<std::string, CacheHitResult> BuildAllZeroHitResults(
    const ContextState& state,
    const std::optional<std::string>& instance_filter) {
    std::map<std::string, CacheHitResult> results;
    auto emit_instance = [&](const std::string& instance_id,
                             const std::set<int64_t>& ranks) {
        auto it =
            results.emplace_hint(results.end(), instance_id, CacheHitResult{});
        auto& result = it->second;
        for (int64_t rank : ranks) {
            result.dp.emplace_hint(result.dp.end(), rank, 0);
            result.rank_matches.emplace_hint(result.rank_matches.end(), rank,
                                             RankCacheHitResult{});
        }
    };
    if (instance_filter.has_value()) {
        auto it = state.instance_ranks.find(*instance_filter);
        if (it != state.instance_ranks.end()) {
            emit_instance(it->first, it->second);
        }
        return results;
    }
    for (const auto& [instance_id, ranks] : state.instance_ranks) {
        emit_instance(instance_id, ranks);
    }
    return results;
}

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
    std::shared_ptr<const CacheLayout> requested_layout = registration.layout;
    if (registration.source_layout && registration.source_layout->layout) {
        if (requested_layout &&
            requested_layout != registration.source_layout->layout &&
            *requested_layout != *registration.source_layout->layout) {
            return {.error = "registration layout conflicts with source_layout"};
        }
        requested_layout = registration.source_layout->layout;
    }
    if (requested_layout) {
        if (auto error = ValidateCacheLayout(*requested_layout);
            !error.empty()) {
            return {.error = std::move(error)};
        }
        if (auto error =
                ValidateLayoutProfile(*requested_layout, registration.profile);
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

    std::optional<SourceLayout> normalized_source;
    std::shared_ptr<const CacheLayout> requested_layout = registration.layout;
    if (registration.source_layout && registration.source_layout->layout) {
        normalized_source = NormalizeSourceLayoutForCapacity(
            *registration.source_layout, block_limit_);
        requested_layout = normalized_source->layout;
    }

    auto domains_for_new = [&]() -> std::set<std::string> {
        if (!registration.readable_domains.empty()) {
            return registration.readable_domains;
        }
        if (normalized_source && !normalized_source->readable_domains.empty()) {
            return normalized_source->readable_domains;
        }
        if (requested_layout) {
            return {};
        }
        return {"context-default"};
    };

    auto candidate =
        std::make_shared<ContextState>(registration.profile, block_limit_);
    candidate->profile_confirmed_by_engine = true;
    candidate->extra_key_format = registration.extra_key_format;
    candidate->sglang_probe_pending =
        registration.sglang_probe_pending && !requested_layout;
    candidate->any_non_align_mamba = registration.any_non_align_mamba;
    if (registration.observed_mamba_cache_mode.has_value() &&
        !registration.observed_mamba_cache_mode->empty()) {
        candidate->observed_mamba_cache_mode =
            registration.observed_mamba_cache_mode;
        if (*registration.observed_mamba_cache_mode != "align") {
            candidate->any_non_align_mamba = true;
        }
    }
    const auto initial_domains = domains_for_new();
    candidate->default_readable_domains = initial_domains;
    if (requested_layout) {
        SourceLayout src;
        if (normalized_source) {
            src = *normalized_source;
            if (src.readable_domains.empty()) {
                src.readable_domains = initial_domains;
            }
        } else {
            src.layout = requested_layout;
            src.source = IsSglangProfile(registration.profile)
                             ? LayoutSource::kSglang
                             : LayoutSource::kVllm;
            src.readable_domains = initial_domains;
            if (!requested_layout->hash_domains.empty()) {
                src.hash_domain = requested_layout->hash_domains.front();
            }
        }
        candidate->hybrid =
            std::make_shared<HybridIndex>(requested_layout, std::move(src));
        candidate->hybrid->Register(registration.instance_id,
                                    registration.dp_rank, initial_domains);
        candidate->layout_version.store(1, std::memory_order_release);
    }
    candidate->instance_ranks[registration.instance_id].insert(
        registration.dp_rank);
    candidate->instance_publishers[registration.instance_id].emplace(
        registration.dp_rank, registration.publisher_kind);
    AssignEngineSlot(*candidate, registration.instance_id,
                     registration.dp_rank);

    // Declare detached containers BEFORE acquiring locks so they destroy after
    // all mutexes are released.
    std::shared_ptr<ContextState> retired_state;
    std::unordered_map<ProjectedPrefix, BlockPresence> old_blocks;
    std::list<ProjectedPrefix> old_write_order;
    std::unordered_map<ProjectedPrefix, std::list<ProjectedPrefix>::iterator>
        old_order_pos;

    std::shared_ptr<ContextState> state;
    std::unique_lock<std::shared_mutex> state_lock;
    {
        std::unique_lock map_lock(context_map_mutex_);
        auto [it, inserted] =
            contexts_.try_emplace(registration.context, candidate);
        if (inserted) {
            return {.inserted = true, .created_context = true, .error = ""};
        }
        state = it->second;
        state_lock = std::unique_lock(state->mutex);
        if (!state->profile_confirmed_by_engine &&
            state->profile != registration.profile) {
            state->retired.store(true, std::memory_order_release);
            retired_state = std::move(it->second);
            it->second = std::move(candidate);
            state_lock.unlock();
            map_lock.unlock();
            return {.inserted = true, .created_context = true, .error = ""};
        }
    }

    if (state->profile != registration.profile) {
        return {.error =
                    "registration conflicts with the ContextKey hash profile"};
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

    std::set<std::string> effective_domains;
    if (!registration.readable_domains.empty()) {
        effective_domains = registration.readable_domains;
    } else if (normalized_source &&
               !normalized_source->readable_domains.empty()) {
        effective_domains = normalized_source->readable_domains;
    } else if (!requested_layout) {
        effective_domains = state->default_readable_domains;
    }

    if (state->hybrid == nullptr && requested_layout != nullptr) {
        // Late engine brings an explicit layout (e.g. SGLang /server_info) to
        // an existing Ordinary context: upgrade Ordinary -> Hybrid and register
        // all existing engine ranks.
        if (!effective_domains.empty()) {
            state->default_readable_domains = effective_domains;
        }
        SourceLayout src;
        if (normalized_source) {
            src = *normalized_source;
            if (src.readable_domains.empty()) {
                src.readable_domains = state->default_readable_domains;
            }
        } else {
            src.layout = requested_layout;
            src.source = IsSglangProfile(registration.profile)
                             ? LayoutSource::kSglang
                             : LayoutSource::kVllm;
            src.readable_domains = state->default_readable_domains;
            if (!requested_layout->hash_domains.empty()) {
                src.hash_domain = requested_layout->hash_domains.front();
            }
        }
        auto hybrid =
            std::make_shared<HybridIndex>(requested_layout, std::move(src));
        for (const auto& [inst, ranks] : state->instance_ranks) {
            for (int64_t rank : ranks) {
                hybrid->Register(inst, rank, state->default_readable_domains);
            }
        }
        if (auto error = hybrid->Register(registration.instance_id,
                                          registration.dp_rank,
                                          effective_domains);
            !error.empty()) {
            return {.error = std::move(error)};
        }
        state->hybrid = std::move(hybrid);
        old_blocks = std::move(state->blocks);
        old_write_order = std::move(state->write_order);
        old_order_pos = std::move(state->order_pos);
        state->blocks.clear();
        state->write_order.clear();
        state->order_pos.clear();
        state->sglang_probe_pending = false;
        state->layout_version.fetch_add(1, std::memory_order_release);
    } else if (state->hybrid != nullptr) {
        if (!MatchesLayout(state->hybrid, requested_layout)) {
            return {.error =
                        "registration conflicts with the ContextKey cache "
                        "layout"};
        }
        if (auto error = state->hybrid->Register(registration.instance_id,
                                                 registration.dp_rank,
                                                 effective_domains);
            !error.empty()) {
            return {.error = std::move(error)};
        }
    } else if (registration.sglang_probe_pending) {
        state->sglang_probe_pending = true;
    }

    state->profile_confirmed_by_engine = true;
    if (registration.extra_key_format) {
        state->extra_key_format = registration.extra_key_format;
    }
    if (registration.any_non_align_mamba) {
        state->any_non_align_mamba = true;
    }
    if (registration.observed_mamba_cache_mode.has_value() &&
        !registration.observed_mamba_cache_mode->empty()) {
        if (*registration.observed_mamba_cache_mode != "align") {
            state->any_non_align_mamba = true;
            state->observed_mamba_cache_mode =
                registration.observed_mamba_cache_mode;
        } else if (!state->any_non_align_mamba) {
            state->observed_mamba_cache_mode =
                registration.observed_mamba_cache_mode;
        }
    }
    if (state->any_non_align_mamba && state->hybrid != nullptr &&
        state->hybrid->Layout().unavailable_reason.empty() &&
        HasConfirmedMambaGroup(state->hybrid->Layout())) {
        FailCloseLocked(
            *state, registration.context,
            "unsupported vLLM mamba_cache_mode: " +
                state->observed_mamba_cache_mode.value_or("non-align"),
            &old_blocks, &old_write_order, &old_order_pos);
    }

    const bool inserted = state->instance_ranks[registration.instance_id]
                              .insert(registration.dp_rank)
                              .second;
    state->instance_publishers[registration.instance_id].emplace(
        registration.dp_rank, registration.publisher_kind);
    AssignEngineSlot(*state, registration.instance_id, registration.dp_rank);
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
    if (layout) {
        candidate->hybrid = std::make_shared<HybridIndex>(layout);
        candidate->layout_version.store(1, std::memory_order_release);
    }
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
    if (state->retired.load(std::memory_order_acquire))
        return "ContextKey is not registered";
    if (state->profile != profile)
        return "hash profile conflicts with registered context";
    if (!MatchesLayout(state->hybrid, layout))
        return "cache layout conflicts with registered context";
    return "";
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
    if (state->retired.load(std::memory_order_acquire)) {
        return "ContextKey is not registered";
    }
    if (state->profile != profile) {
        return "hash profile conflicts with the registered ContextKey profile";
    }
    if (!MatchesLayout(state->hybrid, layout))
        return "cache layout conflicts with registered context";
    return "";
}

bool PrefixCacheTable::GetContextLayoutSnapshot(
    const ContextKey& context, uint64_t* version, bool* is_hybrid,
    SourceLayout* layout, std::shared_ptr<ContextState>* out_state) const {
    auto state = LoadContextState(context);
    if (!state) return false;
    std::shared_lock lock(state->mutex);
    if (state->retired.load(std::memory_order_acquire)) return false;
    FillLayoutSnapshotLocked(*state, is_hybrid, layout, version);
    if (out_state) *out_state = state;
    return true;
}

std::string PrefixCacheTable::ObserveVllmGroups(
    const ContextKey& context, const HashProfile& profile,
    const std::vector<ObservedVllmGroup>& groups,
    bool require_metrics_for_mamba, SourceLayout* out_layout,
    uint64_t* out_version,
    const ExtractStoreGroupIdFn& extract_store_group_id) {
    if (auto error = ValidateContext(context); !error.empty()) return error;
    if (auto error = ValidateHashProfile(profile); !error.empty()) return error;
    auto state = LoadContextState(context);
    if (!state) return "ContextKey is not registered";

    // Declared before lock so moved-out ordinary tables destruct after unlock.
    std::unordered_map<ProjectedPrefix, BlockPresence> old_blocks;
    std::list<ProjectedPrefix> old_write_order;
    std::unordered_map<ProjectedPrefix, std::list<ProjectedPrefix>::iterator>
        old_order_pos;

    std::unique_lock lock(state->mutex);
    if (state->retired.load(std::memory_order_acquire)) {
        return "ContextKey is not registered";
    }
    if (state->profile != profile) {
        return "hash profile conflicts with registered context";
    }
    if (groups.empty()) {
        FillLayoutSnapshotLocked(*state, nullptr, out_layout, out_version);
        return "";
    }

    auto fail_close = [&](const std::string& reason) -> std::string {
        FailCloseLocked(*state, context, reason, &old_blocks, &old_write_order,
                        &old_order_pos);
        FillLayoutSnapshotLocked(*state, nullptr, out_layout, out_version);
        return "";
    };

    const bool was_hybrid = (state->hybrid != nullptr);
    if (was_hybrid) {
        if (!state->hybrid->Layout().unavailable_reason.empty() ||
            !state->hybrid->CurrentSourceLayout().dynamic_groups_allowed) {
            FillLayoutSnapshotLocked(*state, nullptr, out_layout, out_version);
            return "";
        }
    } else if (state->mooncake_streams.size() > 1) {
        return fail_close(
            "hybrid deployment requires one unambiguous Mooncake publisher per "
            "context");
    }

    CacheLayout next_layout;
    SourceLayout next_source;
    bool changed = false;
    if (was_hybrid) {
        next_layout = state->hybrid->Layout();
        next_source = state->hybrid->CurrentSourceLayout();
    } else {
        next_layout.id = context.model_name;
        next_layout.hash_unit_tokens = context.block_size;
        next_layout.alignment_tokens = context.block_size;
        next_layout.require_dense_group = true;
        ApplyHybridCapacity(next_layout, state->max_blocks);
        next_layout.hash_domains = {HashDomain::kRaw};

        next_source.source = LayoutSource::kVllm;
        next_source.storage_domain = "context-default";
        next_source.readable_domains = state->default_readable_domains;
        next_source.hash_domain = HashDomain::kRaw;
        next_source.dynamic_groups_allowed = true;

        if (HasOrdinaryDeviceBlocks(*state)) {
            CacheGroupLayout g0;
            g0.id = "0";
            g0.match = MatchPolicy::kDense;
            g0.block_tokens = context.block_size;
            g0.alignment_tokens = context.block_size;
            g0.required = true;
            g0.policy_confirmed = true;
            g0.parts = {"any"};
            next_layout.groups.push_back(std::move(g0));
            next_source.groups.emplace(0, 0);
        }
        changed = true;
    }

    for (const auto& obs : groups) {
        if (obs.group_idx < 0) {
            return fail_close("negative vLLM cache group_idx");
        }
        if (obs.block_size <= 0 || obs.block_size > kMaxBlockTokens ||
            obs.block_size % next_layout.hash_unit_tokens != 0) {
            return fail_close("invalid vLLM group block_size: " +
                              std::to_string(obs.block_size));
        }
        MatchPolicy policy = MatchPolicy::kDense;
        int64_t window_tokens = 0;
        std::string event_kind;
        if (!obs.spec_kind.has_value()) {
            if (obs.group_idx != 0) {
                return fail_close(
                    "non-zero group_idx requires kv_cache_spec_kind");
            }
            if (obs.sliding_window.has_value()) {
                return fail_close(
                    "sliding_window requires sliding_window "
                    "kv_cache_spec_kind");
            }
            policy = MatchPolicy::kDense;
        } else if (IsVllmFullAttentionKind(*obs.spec_kind)) {
            if (obs.sliding_window.has_value()) {
                return fail_close(
                    "dense attention group must not specify sliding_window");
            }
            policy = MatchPolicy::kDense;
            event_kind = *obs.spec_kind;
        } else if (*obs.spec_kind == "mamba") {
            if (obs.sliding_window.has_value()) {
                return fail_close(
                    "mamba group must not specify sliding_window");
            }
            if (state->any_non_align_mamba ||
                (state->observed_mamba_cache_mode.has_value() &&
                 *state->observed_mamba_cache_mode != "align")) {
                return fail_close(
                    "unsupported vLLM mamba_cache_mode: " +
                    state->observed_mamba_cache_mode.value_or("non-align"));
            }
            if (require_metrics_for_mamba &&
                !state->observed_mamba_cache_mode.has_value()) {
                return fail_close(
                    "vLLM /metrics mamba_cache_mode verification is required "
                    "for mamba groups");
            }
            if (!state->observed_mamba_cache_mode.has_value()) {
                LOG_FIRST_N(WARNING, 5)
                    << "Accepting vLLM mamba checkpoint group without /metrics "
                       "verification model="
                    << context.model_name << " tenant=" << context.tenant_id;
            }
            policy = MatchPolicy::kCheckpoint;
            event_kind = "mamba";
        } else if (IsVllmWindowKind(*obs.spec_kind)) {
            if (!obs.sliding_window.has_value() || *obs.sliding_window <= 0) {
                return fail_close(
                    "sliding_window group requires positive "
                    "kv_cache_spec_sliding_window");
            }
            policy = MatchPolicy::kWindow;
            window_tokens = *obs.sliding_window;
            event_kind = *obs.spec_kind;
        } else {
            return fail_close("unsupported kv_cache_spec_kind: " +
                              *obs.spec_kind);
        }

        auto it = next_source.groups.find(obs.group_idx);
        if (it == next_source.groups.end()) {
            CacheGroupLayout group;
            group.id = std::to_string(obs.group_idx);
            group.match = policy;
            group.block_tokens = obs.block_size;
            group.window_tokens = window_tokens;
            group.alignment_tokens = obs.block_size;
            group.required = true;
            group.policy_confirmed = true;
            group.parts = {"any"};
            group.event_kind = event_kind;
            const auto lcm =
                CheckedLcm(next_layout.alignment_tokens, group.alignment_tokens);
            if (!lcm.has_value()) {
                return fail_close("layout alignment_tokens overflow");
            }
            next_layout.alignment_tokens = *lcm;
            const size_t slot = next_layout.groups.size();
            next_layout.groups.push_back(std::move(group));
            next_source.groups.emplace(obs.group_idx, slot);
            changed = true;
        } else {
            auto& existing = next_layout.groups[it->second];
            if (!existing.policy_confirmed) {
                existing.match = policy;
                existing.window_tokens = window_tokens;
                existing.event_kind = event_kind;
                existing.policy_confirmed = true;
                if (policy == MatchPolicy::kDense &&
                    existing.block_tokens > obs.block_size) {
                    // Preserve a larger Store-observed dense span when a
                    // fine-grained GPU alias arrives first.
                } else {
                    existing.block_tokens = obs.block_size;
                }
                existing.alignment_tokens = existing.block_tokens;
                const auto lcm = CheckedLcm(next_layout.alignment_tokens,
                                            existing.alignment_tokens);
                if (!lcm.has_value()) {
                    return fail_close("layout alignment_tokens overflow");
                }
                next_layout.alignment_tokens = *lcm;
                changed = true;
            } else {
                if (existing.match != policy) {
                    return fail_close("conflicting match policy for group " +
                                      std::to_string(obs.group_idx));
                }
                if (existing.event_kind.empty() && !event_kind.empty()) {
                    existing.event_kind = event_kind;
                    changed = true;
                }
                if (policy == MatchPolicy::kWindow) {
                    if (existing.window_tokens != window_tokens) {
                        return fail_close(
                            "conflicting sliding_window for group " +
                            std::to_string(obs.group_idx));
                    }
                    if (obs.block_size != existing.block_tokens) {
                        return fail_close(
                            "conflicting block_size for window group " +
                            std::to_string(obs.group_idx));
                    }
                } else if (policy == MatchPolicy::kDense) {
                    if (obs.block_size > existing.block_tokens) {
                        existing.block_tokens = obs.block_size;
                        existing.alignment_tokens = obs.block_size;
                        const auto lcm = CheckedLcm(
                            next_layout.alignment_tokens,
                            existing.alignment_tokens);
                        if (!lcm.has_value()) {
                            return fail_close(
                                "layout alignment_tokens overflow");
                        }
                        next_layout.alignment_tokens = *lcm;
                        changed = true;
                    }
                } else {  // MatchPolicy::kCheckpoint
                    if (obs.block_size > existing.block_tokens) {
                        existing.block_tokens = obs.block_size;
                        existing.alignment_tokens = obs.block_size;
                        const auto lcm = CheckedLcm(
                            next_layout.alignment_tokens,
                            existing.alignment_tokens);
                        if (!lcm.has_value()) {
                            return fail_close(
                                "layout alignment_tokens overflow");
                        }
                        next_layout.alignment_tokens = *lcm;
                        changed = true;
                    }
                }
            }
        }
    }

    EnsureProvisionalGroupZeroIfNeeded(next_layout, next_source, &changed);

    auto final_layout = std::make_shared<const CacheLayout>(next_layout);
    next_source.layout = final_layout;
    if (auto err = ValidateCacheLayout(*final_layout); !err.empty()) {
        return fail_close("invalid dynamic cache layout: " + err);
    }

    std::string transition_log;
    if (!was_hybrid) {
        auto hybrid = std::make_shared<HybridIndex>(final_layout, next_source);
        for (const auto& [inst, ranks] : state->instance_ranks) {
            for (int64_t rank : ranks) {
                hybrid->Register(inst, rank, state->default_readable_domains);
            }
        }
        MigrateOrdinaryVllmBlocksLocked(*state, context, next_layout,
                                        next_source, hybrid,
                                        extract_store_group_id);
        state->hybrid = std::move(hybrid);
        old_blocks = std::move(state->blocks);
        old_write_order = std::move(state->write_order);
        old_order_pos = std::move(state->order_pos);
        state->blocks.clear();
        state->write_order.clear();
        state->order_pos.clear();
        state->sglang_probe_pending = false;
        state->layout_version.fetch_add(1, std::memory_order_release);
        const auto& active_layout = state->hybrid->Layout();
        transition_log =
            "Dynamically upgraded context Ordinary->Hybrid model=" +
            context.model_name + " tenant=" + context.tenant_id +
            " block_size=" + std::to_string(context.block_size) +
            " alignment_tokens=" +
            std::to_string(active_layout.alignment_tokens) +
            " can_serve=" + (active_layout.CanServeQueries() ? "true" : "false") +
            " groups=[" + FormatLayoutGroupsSummary(active_layout) + "]";
    } else if (changed) {
        state->hybrid->UpdateLayout(final_layout, std::move(next_source));
        state->layout_version.fetch_add(1, std::memory_order_release);
        transition_log =
            "Updated dynamic Hybrid layout model=" + context.model_name +
            " tenant=" + context.tenant_id +
            " block_size=" + std::to_string(context.block_size) +
            " alignment_tokens=" +
            std::to_string(final_layout->alignment_tokens) +
            " can_serve=" +
            (final_layout->CanServeQueries() ? "true" : "false") +
            " groups=[" + FormatLayoutGroupsSummary(*final_layout) + "]";
    }

    FillLayoutSnapshotLocked(*state, nullptr, out_layout, out_version);
    lock.unlock();
    if (!transition_log.empty()) {
        LOG(INFO) << transition_log;
    }
    return "";
}

std::string PrefixCacheTable::EnsureMooncakeContext(
    const ContextKey& context, const HashProfile& profile,
    const std::string& source_stream, bool* is_hybrid, SourceLayout* out_layout,
    uint64_t* out_version, bool allow_create_unconfirmed) {
    if (auto error = ValidateContext(context); !error.empty()) return error;
    if (auto error = ValidateHashProfile(profile); !error.empty()) return error;
    if (source_stream.empty()) return "source_stream is required";

    std::unordered_map<ProjectedPrefix, BlockPresence> old_blocks;
    std::list<ProjectedPrefix> old_write_order;
    std::unordered_map<ProjectedPrefix, std::list<ProjectedPrefix>::iterator>
        old_order_pos;

    std::shared_ptr<ContextState> state;
    std::unique_lock<std::shared_mutex> state_lock;
    {
        std::unique_lock map_lock(context_map_mutex_);
        auto it = contexts_.find(context);
        if (it == contexts_.end()) {
            if (!allow_create_unconfirmed) {
                return "ContextKey is not registered";
            }
            auto candidate =
                std::make_shared<ContextState>(profile, block_limit_);
            candidate->profile_confirmed_by_engine = false;
            candidate->mooncake_streams.insert(source_stream);
            contexts_.emplace(context, candidate);
            FillLayoutSnapshotLocked(*candidate, is_hybrid, out_layout,
                                     out_version);
            return "";
        }
        state = it->second;
        state_lock = std::unique_lock(state->mutex);
    }

    if (state->profile != profile) {
        return "hash profile conflicts with the registered ContextKey profile";
    }
    state->mooncake_streams.insert(source_stream);
    if (state->hybrid != nullptr && state->mooncake_streams.size() > 1 &&
        state->hybrid->Layout().unavailable_reason.empty()) {
        FailCloseLocked(
            *state, context,
            "hybrid deployment requires one unambiguous Mooncake publisher per "
            "context",
            &old_blocks, &old_write_order, &old_order_pos);
    }
    FillLayoutSnapshotLocked(*state, is_hybrid, out_layout, out_version);
    return "";
}

std::string PrefixCacheTable::EnsureProvisionalStoreGroup(
    const ContextKey& context, const HashProfile& profile,
    const std::string& source_stream, int64_t group_id,
    const std::optional<std::string>& schema_digest,
    const std::optional<int64_t>& block_tokens, SourceLayout* out_layout,
    uint64_t* out_version,
    const ExtractStoreGroupIdFn& extract_store_group_id,
    bool allow_create_unconfirmed) {
    if (auto error = ValidateContext(context); !error.empty()) return error;
    if (auto error = ValidateHashProfile(profile); !error.empty()) return error;
    if (source_stream.empty()) return "source_stream is required";
    if (group_id < 0) return "group_id must be non-negative";
    if (block_tokens.has_value() &&
        (*block_tokens <= 0 || *block_tokens > kMaxBlockTokens ||
         *block_tokens % context.block_size != 0)) {
        return "invalid Store group block_tokens";
    }

    std::unordered_map<ProjectedPrefix, BlockPresence> old_blocks;
    std::list<ProjectedPrefix> old_write_order;
    std::unordered_map<ProjectedPrefix, std::list<ProjectedPrefix>::iterator>
        old_order_pos;

    std::shared_ptr<ContextState> state;
    std::unique_lock<std::shared_mutex> state_lock;
    {
        std::unique_lock map_lock(context_map_mutex_);
        auto it = contexts_.find(context);
        if (it == contexts_.end()) {
            if (!allow_create_unconfirmed) {
                return "ContextKey is not registered";
            }
            auto candidate =
                std::make_shared<ContextState>(profile, block_limit_);
            candidate->profile_confirmed_by_engine = false;
            it = contexts_.emplace(context, std::move(candidate)).first;
        }
        state = it->second;
        state_lock = std::unique_lock(state->mutex);
    }

    if (state->profile != profile) {
        return "hash profile conflicts with the registered ContextKey profile";
    }
    state->mooncake_streams.insert(source_stream);
    if (schema_digest.has_value() && !schema_digest->empty()) {
        if (state->active_schema_digest.has_value() &&
            *state->active_schema_digest != *schema_digest) {
            return "hybrid_schema_digest conflicts with active context schema";
        }
        state->active_schema_digest = *schema_digest;
    }

    if (state->mooncake_streams.size() > 1) {
        if (!state->hybrid ||
            state->hybrid->Layout().unavailable_reason.empty()) {
            FailCloseLocked(
                *state, context,
                "hybrid deployment requires one unambiguous Mooncake publisher "
                "per context",
                &old_blocks, &old_write_order, &old_order_pos);
        }
        FillLayoutSnapshotLocked(*state, nullptr, out_layout, out_version);
        return "";
    }

    if (state->hybrid != nullptr) {
        if (!state->hybrid->Layout().unavailable_reason.empty() ||
            !state->hybrid->CurrentSourceLayout().dynamic_groups_allowed) {
            FillLayoutSnapshotLocked(*state, nullptr, out_layout, out_version);
            return "";
        }
        if (state->hybrid->CurrentSourceLayout().groups.contains(group_id)) {
            FillLayoutSnapshotLocked(*state, nullptr, out_layout, out_version);
            return "";
        }
        CacheLayout next_layout = state->hybrid->Layout();
        SourceLayout next_source = state->hybrid->CurrentSourceLayout();
        CacheGroupLayout prov;
        prov.id = std::to_string(group_id);
        prov.match = MatchPolicy::kDense;
        prov.block_tokens = block_tokens.value_or(next_layout.hash_unit_tokens);
        prov.alignment_tokens = prov.block_tokens;
        prov.required = true;
        prov.policy_confirmed = false;
        prov.parts = {"any"};
        const size_t slot = next_layout.groups.size();
        next_layout.groups.push_back(std::move(prov));
        next_source.groups.emplace(group_id, slot);
        EnsureProvisionalGroupZeroIfNeeded(next_layout, next_source, nullptr);
        auto final_layout = std::make_shared<const CacheLayout>(next_layout);
        next_source.layout = final_layout;
        state->hybrid->UpdateLayout(final_layout, std::move(next_source));
        state->layout_version.fetch_add(1, std::memory_order_release);
        FillLayoutSnapshotLocked(*state, nullptr, out_layout, out_version);
        return "";
    }

    // Upgrade Ordinary -> HybridProvisional triggered by Store group_id.
    CacheLayout next_layout;
    next_layout.id = context.model_name;
    next_layout.hash_unit_tokens = context.block_size;
    next_layout.alignment_tokens = context.block_size;
    next_layout.require_dense_group = true;
    ApplyHybridCapacity(next_layout, state->max_blocks);
    next_layout.hash_domains = {HashDomain::kRaw};

    SourceLayout next_source;
    next_source.source = LayoutSource::kVllm;
    next_source.storage_domain = "context-default";
    next_source.readable_domains = state->default_readable_domains;
    next_source.hash_domain = HashDomain::kRaw;
    next_source.dynamic_groups_allowed = true;

    if (HasOrdinaryDeviceBlocks(*state)) {
        CacheGroupLayout g0;
        g0.id = "0";
        g0.match = MatchPolicy::kDense;
        g0.block_tokens = context.block_size;
        g0.alignment_tokens = context.block_size;
        g0.required = true;
        g0.policy_confirmed = true;
        g0.parts = {"any"};
        next_layout.groups.push_back(std::move(g0));
        next_source.groups.emplace(0, 0);
    }

    if (!next_source.groups.contains(group_id)) {
        CacheGroupLayout prov;
        prov.id = std::to_string(group_id);
        prov.match = MatchPolicy::kDense;
        prov.block_tokens = block_tokens.value_or(context.block_size);
        prov.alignment_tokens = prov.block_tokens;
        prov.required = true;
        prov.policy_confirmed = false;
        prov.parts = {"any"};
        const size_t slot = next_layout.groups.size();
        next_layout.groups.push_back(std::move(prov));
        next_source.groups.emplace(group_id, slot);
    } else if (group_id == 0 && block_tokens.has_value() &&
               *block_tokens > next_layout.groups[0].block_tokens) {
        const auto lcm =
            CheckedLcm(next_layout.alignment_tokens, *block_tokens);
        if (!lcm.has_value()) {
            FailCloseLocked(*state, context, "layout alignment_tokens overflow",
                            &old_blocks, &old_write_order, &old_order_pos);
            FillLayoutSnapshotLocked(*state, nullptr, out_layout, out_version);
            return "";
        }
        next_layout.groups[0].block_tokens = *block_tokens;
        next_layout.groups[0].alignment_tokens = *block_tokens;
        next_layout.alignment_tokens = *lcm;
    }
    EnsureProvisionalGroupZeroIfNeeded(next_layout, next_source, nullptr);

    auto final_layout = std::make_shared<const CacheLayout>(next_layout);
    next_source.layout = final_layout;
    auto hybrid = std::make_shared<HybridIndex>(final_layout, next_source);
    for (const auto& [inst, ranks] : state->instance_ranks) {
        for (int64_t rank : ranks) {
            hybrid->Register(inst, rank, state->default_readable_domains);
        }
    }
    MigrateOrdinaryVllmBlocksLocked(*state, context, next_layout, next_source,
                                    hybrid, extract_store_group_id);
    state->hybrid = std::move(hybrid);
    old_blocks = std::move(state->blocks);
    old_write_order = std::move(state->write_order);
    old_order_pos = std::move(state->order_pos);
    state->blocks.clear();
    state->write_order.clear();
    state->order_pos.clear();
    state->sglang_probe_pending = false;
    state->layout_version.fetch_add(1, std::memory_order_release);
    FillLayoutSnapshotLocked(*state, nullptr, out_layout, out_version);
    return "";
}

std::string PrefixCacheTable::FailCloseContext(const ContextKey& context,
                                               const HashProfile& profile,
                                               const std::string& reason,
                                               uint64_t* out_version) {
    if (auto error = ValidateContext(context); !error.empty()) return error;
    if (auto error = ValidateHashProfile(profile); !error.empty()) return error;
    if (reason.empty()) return "fail-closed reason is required";
    auto state = LoadContextState(context);
    if (!state) return "ContextKey is not registered";

    std::unordered_map<ProjectedPrefix, BlockPresence> old_blocks;
    std::list<ProjectedPrefix> old_write_order;
    std::unordered_map<ProjectedPrefix, std::list<ProjectedPrefix>::iterator>
        old_order_pos;

    std::unique_lock lock(state->mutex);
    if (state->retired.load(std::memory_order_acquire)) {
        return "ContextKey is not registered";
    }
    if (state->profile != profile) {
        return "hash profile conflicts with registered context";
    }
    if (!state->hybrid || state->hybrid->Layout().unavailable_reason.empty()) {
        FailCloseLocked(*state, context, reason, &old_blocks, &old_write_order,
                        &old_order_pos);
    } else {
        state->sglang_probe_pending = false;
    }
    if (out_version) {
        *out_version = state->layout_version.load(std::memory_order_acquire);
    }
    return "";
}

std::string PrefixCacheTable::ApplySglangProbeResult(
    const ContextKey& context, const HashProfile& profile,
    const std::optional<SourceLayout>& source_layout,
    const std::optional<std::string>& fail_closed_reason,
    bool probe_exhausted_fallback,
    const ParseSglangStoredObjectFn& parse_sglang_object) {
    if (auto error = ValidateContext(context); !error.empty()) return error;
    if (auto error = ValidateHashProfile(profile); !error.empty()) return error;
    auto state = LoadContextState(context);
    if (!state) return "ContextKey is not registered";

    std::unordered_map<ProjectedPrefix, BlockPresence> old_blocks;
    std::list<ProjectedPrefix> old_write_order;
    std::unordered_map<ProjectedPrefix, std::list<ProjectedPrefix>::iterator>
        old_order_pos;

    std::unique_lock lock(state->mutex);
    if (state->retired.load(std::memory_order_acquire)) {
        return "ContextKey is not registered";
    }
    if (state->profile != profile) {
        return "hash profile conflicts with registered context";
    }

    if (fail_closed_reason.has_value() && !fail_closed_reason->empty()) {
        if (!state->hybrid ||
            state->hybrid->Layout().unavailable_reason.empty()) {
            FailCloseLocked(*state, context, *fail_closed_reason, &old_blocks,
                            &old_write_order, &old_order_pos);
        } else {
            state->sglang_probe_pending = false;
        }
        return "";
    }

    if (source_layout.has_value() && source_layout->layout != nullptr) {
        SourceLayout next_source = NormalizeSourceLayoutForCapacity(
            *source_layout, state->max_blocks);
        next_source.dynamic_groups_allowed = false;
        if (next_source.storage_domain.empty()) {
            next_source.storage_domain = "context-default";
        }
        if (next_source.readable_domains.empty()) {
            next_source.readable_domains.insert(next_source.storage_domain);
        }
        if (auto err = ValidateCacheLayout(*next_source.layout); !err.empty()) {
            FailCloseLocked(*state, context,
                            "invalid SGLang /server_info layout: " + err,
                            &old_blocks, &old_write_order, &old_order_pos);
            return "";
        }
        if (auto err = ValidateLayoutProfile(*next_source.layout, profile);
            !err.empty()) {
            FailCloseLocked(*state, context,
                            "SGLang /server_info profile conflict: " + err,
                            &old_blocks, &old_write_order, &old_order_pos);
            return "";
        }
        if (state->hybrid == nullptr) {
            state->default_readable_domains = next_source.readable_domains;
            auto hybrid =
                std::make_shared<HybridIndex>(next_source.layout, next_source);
            for (const auto& [inst, ranks] : state->instance_ranks) {
                for (int64_t rank : ranks) {
                    hybrid->Register(inst, rank,
                                     state->default_readable_domains);
                }
            }
            MigrateOrdinarySglangBlocksLocked(*state, context, next_source,
                                              hybrid, parse_sglang_object);
            state->hybrid = std::move(hybrid);
            old_blocks = std::move(state->blocks);
            old_write_order = std::move(state->write_order);
            old_order_pos = std::move(state->order_pos);
            state->blocks.clear();
            state->write_order.clear();
            state->order_pos.clear();
            state->sglang_probe_pending = false;
            state->layout_version.fetch_add(1, std::memory_order_release);
            return "";
        }
        if (!state->hybrid->Layout().unavailable_reason.empty()) {
            state->sglang_probe_pending = false;
            return "";
        }
        if (state->hybrid->Layout() != *next_source.layout) {
            FailCloseLocked(
                *state, context,
                "conflicting SGLang /server_info layouts across engines",
                &old_blocks, &old_write_order, &old_order_pos);
            return "";
        }
        if (state->default_readable_domains != next_source.readable_domains) {
            state->default_readable_domains = next_source.readable_domains;
            state->hybrid->UpdateAllReaderDomains(
                state->default_readable_domains);
            state->hybrid->UpdateLayout(next_source.layout,
                                        std::move(next_source));
            state->layout_version.fetch_add(1, std::memory_order_release);
        }
        state->sglang_probe_pending = false;
        return "";
    }

    // Ordinary SGLang model (S2) or probe-exhausted fallback: clear pending
    // gate without allocating hybrid.
    (void)probe_exhausted_fallback;
    state->sglang_probe_pending = false;
    return "";
}

std::string PrefixCacheTable::ApplyVllmProbeResult(
    const ContextKey& context,
    std::optional<VllmExtraKeyFormat> extra_key_format,
    std::optional<std::string> mamba_cache_mode, bool any_non_align_mamba) {
    if (auto error = ValidateContext(context); !error.empty()) return error;
    auto state = LoadContextState(context);
    if (!state) return "ContextKey is not registered";

    std::unordered_map<ProjectedPrefix, BlockPresence> old_blocks;
    std::list<ProjectedPrefix> old_write_order;
    std::unordered_map<ProjectedPrefix, std::list<ProjectedPrefix>::iterator>
        old_order_pos;

    std::unique_lock lock(state->mutex);
    if (state->retired.load(std::memory_order_acquire)) {
        return "ContextKey is not registered";
    }
    if (extra_key_format.has_value()) {
        if (state->extra_key_format.has_value() &&
            *state->extra_key_format != *extra_key_format) {
            const std::string reason =
                "conflicting vLLM extra_key_format across engines in context";
            if (!state->hybrid ||
                state->hybrid->Layout().unavailable_reason.empty()) {
                FailCloseLocked(*state, context, reason, &old_blocks,
                                &old_write_order, &old_order_pos);
            }
            return reason;
        }
        state->extra_key_format = *extra_key_format;
    }
    if (any_non_align_mamba) {
        state->any_non_align_mamba = true;
    }
    if (mamba_cache_mode.has_value() && !mamba_cache_mode->empty()) {
        if (*mamba_cache_mode != "align") {
            state->any_non_align_mamba = true;
            state->observed_mamba_cache_mode = *mamba_cache_mode;
        } else if (!state->any_non_align_mamba) {
            state->observed_mamba_cache_mode = *mamba_cache_mode;
        }
    }
    if (state->any_non_align_mamba && state->hybrid != nullptr &&
        state->hybrid->Layout().unavailable_reason.empty() &&
        HasConfirmedMambaGroup(state->hybrid->Layout())) {
        FailCloseLocked(
            *state, context,
            "unsupported vLLM mamba_cache_mode: " +
                state->observed_mamba_cache_mode.value_or("non-align"),
            &old_blocks, &old_write_order, &old_order_pos);
    }
    return "";
}

void PrefixCacheTable::UnregisterMooncakeStream(
    const ContextKey& context, const std::string& source_stream) {
    auto state = LoadContextState(context);
    if (!state) return;
    std::unique_lock lock(state->mutex);
    if (state->retired.load(std::memory_order_acquire)) return;
    state->mooncake_streams.erase(source_stream);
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
    if (state->retired.load(std::memory_order_acquire)) {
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
        it->second->retired.store(true, std::memory_order_release);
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
    if (state->retired.load(std::memory_order_acquire)) {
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
    if (state->retired.load(std::memory_order_acquire)) {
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
    if (state->retired.load(std::memory_order_acquire)) {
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
    if (state->retired.load(std::memory_order_acquire)) {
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
    if (state->retired.load(std::memory_order_acquire)) {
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
    if (state->retired.load(std::memory_order_acquire)) {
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
    std::unique_lock lock(state->mutex);
    if (state->retired.load(std::memory_order_acquire))
        return "ContextKey is not registered";
    if (!state->hybrid) return "special-KV context is not registered";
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
    if (state->retired.load(std::memory_order_acquire)) return "";
    if (!state->hybrid) return "special-KV context is not registered";
    if (!state->hybrid->Layout().unavailable_reason.empty()) return "";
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
    if (state->retired.load(std::memory_order_acquire)) return "";
    if (!state->hybrid) return "special-KV context is not registered";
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

    // Inspect hybrid/filter/format/emptiness strictly under state->mutex.
    const bool needs_extra_key_format =
        DependsOnExtraKeyFormat(state->profile, context, cache_salt);
    auto extra_key_format = VllmExtraKeyFormat::kUntagged;
    bool blocks_empty = false;
    size_t lookahead = 0;
    std::set<size_t> other_lookaheads;
    {
        std::shared_lock select_lock(state->mutex);
        if (state->hybrid != nullptr) [[unlikely]] {
            auto hybrid = state->hybrid;
            select_lock.unlock();
            return hybrid->Query(*state, context, token_ids, cache_salt,
                                 instance_filter);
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
        if (state->sglang_probe_pending) [[unlikely]] {
            return BuildAllZeroHitResults(*state, instance_filter);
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

        // Never move cache_salt: a concurrent Ordinary->Hybrid upgrade may
        // forward the exact salt to HybridIndex::Query below.
        std::string chain_error;
        auto chain = strategy_ptr->CreateChain(context, token_ids, cache_salt,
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
            if (state->hybrid != nullptr) [[unlikely]] {
                auto hybrid = state->hybrid;
                state_lock.unlock();
                return hybrid->Query(*state, context, token_ids, cache_salt,
                                     instance_filter);
            }
            if (state->sglang_probe_pending) [[unlikely]] {
                return BuildZeroHitResults(*state, selection);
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
            if (state->hybrid != nullptr) [[unlikely]] {
                auto hybrid = state->hybrid;
                probe_lock.unlock();
                return hybrid->Query(*state, context, token_ids, cache_salt,
                                     instance_filter);
            }
            if (state->sglang_probe_pending) [[unlikely]] {
                return BuildZeroHitResults(*state, selection);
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
