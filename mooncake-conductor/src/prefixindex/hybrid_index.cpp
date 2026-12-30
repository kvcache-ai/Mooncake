#include "conductor/prefixindex/hybrid_index.h"

#include <glog/logging.h>

#include <algorithm>
#include <array>
#include <limits>
#include <shared_mutex>
#include <string_view>
#include <unordered_map>
#include <utility>

#include "conductor/prefixindex/hash_strategy.h"
#include "conductor/prefixindex/prefix_indexer.h"

namespace mooncake::conductor::prefixindex {

HybridIndex::HybridIndex(std::shared_ptr<const CacheLayout> layout,
                         SourceLayout source_layout)
    : layout_(std::move(layout)), source_layout_(std::move(source_layout)) {
    if (!source_layout_.layout) {
        source_layout_.layout = layout_;
    }
}

void HybridIndex::UpdateLayout(std::shared_ptr<const CacheLayout> layout,
                               SourceLayout source_layout) {
    layout_ = std::move(layout);
    source_layout_ = std::move(source_layout);
    if (!source_layout_.layout) {
        source_layout_.layout = layout_;
    }
}

void HybridIndex::UpdateAllReaderDomains(const std::set<std::string>& domains) {
    for (auto& [unused_reader, reader_domains] : readers_) {
        (void)unused_reader;
        reader_domains = domains;
    }
}

void HybridIndex::ClearAll() {
    blocks_.clear();
    write_order_.clear();
    records_ = 0;
}

std::string HybridIndex::Register(const std::string& instance, int64_t rank,
                                  const std::set<std::string>& domains) {
    const auto key = std::make_pair(instance, rank);
    auto [it, inserted] = readers_.emplace(key, domains);
    if (!inserted && it->second != domains)
        return "conflicting shared-cache reader domains";
    return "";
}

HybridIndex::ReplicaKey HybridIndex::KeyFor(const GroupMutation& mutation) {
    auto owner = mutation.owner;
    if (auto* shared = std::get_if<SharedObjectOwner>(&owner))
        shared->object_id.clear();
    return {mutation.tier, std::move(owner), mutation.storage_domain,
            mutation.replica};
}

std::string HybridIndex::Validate(const GroupMutation& mutation) const {
    if (!layout_->unavailable_reason.empty())
        return "cache layout is unavailable: " + layout_->unavailable_reason;
    if (std::find(layout_->hash_domains.begin(), layout_->hash_domains.end(),
                  mutation.hash_domain) == layout_->hash_domains.end())
        return "undeclared hash domain";
    if (mutation.group >= layout_->groups.size()) return "unknown group slot";
    if (mutation.part &&
        *mutation.part >= layout_->groups[mutation.group].parts.size())
        return "unknown part slot";
    if (mutation.replica.empty()) return "replica must not be empty";
    if (const auto* engine = std::get_if<EngineOwner>(&mutation.owner)) {
        if (engine->source_stream.empty() || engine->instance_id.empty() ||
            engine->dp_rank < 0)
            return "invalid engine owner";
        if (!readers_.contains({engine->instance_id, engine->dp_rank}))
            return "engine owner is not registered";
        if (mutation.tier != StorageTier::kDevice &&
            mutation.tier != StorageTier::kCpuLocal &&
            mutation.tier != StorageTier::kDisk)
            return "invalid engine tier";
    } else {
        const auto& shared = std::get<SharedObjectOwner>(mutation.owner);
        if (shared.source_stream.empty() || shared.backend_id.empty() ||
            shared.object_id.empty() || mutation.storage_domain.empty())
            return "invalid shared object owner/domain";
        if (mutation.tier != StorageTier::kCpuShare &&
            mutation.tier != StorageTier::kDisk)
            return "invalid shared tier";
        if (!mutation.part)
            return "shared objects must identify their physical part";
    }
    return "";
}

void HybridIndex::Erase(DomainPrefix prefix) {
    auto it = blocks_.find(prefix);
    if (it == blocks_.end()) return;
    records_ -= it->second.records;
    write_order_.erase(it->second.order);
    blocks_.erase(it);
}

void HybridIndex::Store(const GroupMutation& mutation) {
    if (mutation.group >= layout_->groups.size()) return;
    const auto key = KeyFor(mutation);
    const auto* shared = std::get_if<SharedObjectOwner>(&mutation.owner);
    const std::string object = shared ? shared->object_id : "engine";
    const size_t expected_parts = layout_->groups[mutation.group].parts.size();
    for (auto hash : mutation.prefixes) {
        const DomainPrefix domain_hash{mutation.hash_domain, hash};
        auto [entry, inserted] = blocks_.try_emplace(domain_hash);
        auto& prefix = entry->second;
        if (inserted) {
            prefix.groups.resize(layout_->groups.size());
            write_order_.push_front(domain_hash);
            prefix.order = write_order_.begin();
        } else {
            if (prefix.groups.size() <= mutation.group) {
                prefix.groups.resize(layout_->groups.size());
            }
            write_order_.splice(write_order_.begin(), write_order_,
                                prefix.order);
        }
        auto& replica = prefix.groups[mutation.group][key];
        if (replica.parts.size() < expected_parts) {
            replica.parts.resize(expected_parts);
        }
        const size_t first = mutation.part.value_or(0);
        const size_t end = mutation.part
                               ? std::min(first + 1, replica.parts.size())
                               : replica.parts.size();
        for (size_t part = first; part < end; ++part) {
            auto& objects = replica.parts[part];
            const bool was_empty = objects.empty();
            if (objects.insert(object).second) {
                ++records_;
                ++prefix.records;
                replica.present_parts += was_empty;
            }
        }
    }
    if (layout_->max_blocks > 0 && blocks_.size() > layout_->max_blocks) {
        const size_t target =
            static_cast<size_t>(layout_->max_blocks * kEvictTargetRatio);
        while (blocks_.size() > target && !write_order_.empty()) {
            Erase(write_order_.back());
        }
        LOG_EVERY_N(WARNING, 100)
            << "Hybrid prefix index hit logical block limit; oldest prefixes "
               "dropped. limit="
            << layout_->max_blocks << " now=" << blocks_.size()
            << " records=" << records_;
    }
    if (layout_->max_records > 0 && records_ > layout_->max_records) {
        while (records_ > layout_->max_records && !write_order_.empty()) {
            Erase(write_order_.back());
        }
        LOG_EVERY_N(WARNING, 100)
            << "Hybrid prefix index hit physical record safety cap; oldest "
               "prefixes dropped. max_records="
            << layout_->max_records << " now_blocks=" << blocks_.size()
            << " now_records=" << records_;
    }
}

void HybridIndex::Remove(const GroupMutation& mutation) {
    const auto key = KeyFor(mutation);
    const auto* shared = std::get_if<SharedObjectOwner>(&mutation.owner);
    const std::string object = shared ? shared->object_id : "engine";
    for (auto hash : mutation.prefixes) {
        const DomainPrefix domain_hash{mutation.hash_domain, hash};
        auto entry = blocks_.find(domain_hash);
        if (entry == blocks_.end()) continue;
        auto& prefix = entry->second;
        if (mutation.group >= prefix.groups.size()) continue;
        auto& group = prefix.groups[mutation.group];
        auto copy = group.find(key);
        if (copy == group.end()) continue;
        auto& replica = copy->second;
        const size_t first = mutation.part.value_or(0);
        const size_t end = mutation.part
                               ? std::min(first + 1, replica.parts.size())
                               : replica.parts.size();
        for (size_t part = first; part < end; ++part) {
            auto& objects = replica.parts[part];
            if (objects.erase(object)) {
                --records_;
                --prefix.records;
                replica.present_parts -= objects.empty();
            }
        }
        if (replica.present_parts == 0) group.erase(copy);
        if (prefix.records == 0) Erase(domain_hash);
    }
}

template <typename Predicate>
void HybridIndex::EraseIf(Predicate matches) {
    for (auto entry = blocks_.begin(); entry != blocks_.end();) {
        auto& prefix = entry->second;
        for (auto& group : prefix.groups) {
            for (auto copy = group.begin(); copy != group.end();) {
                if (!matches(copy->first)) {
                    ++copy;
                    continue;
                }
                size_t removed = 0;
                for (const auto& part : copy->second.parts)
                    removed += part.size();
                records_ -= removed;
                prefix.records -= removed;
                copy = group.erase(copy);
            }
        }
        if (prefix.records == 0) {
            write_order_.erase(prefix.order);
            entry = blocks_.erase(entry);
        } else
            ++entry;
    }
}

void HybridIndex::Clear(const std::string& source,
                        const std::optional<std::string>& backend,
                        std::optional<StorageTier> tier) {
    EraseIf([&](const ReplicaKey& key) {
        const bool source_matches = std::visit(
            [&](const auto& owner) { return owner.source_stream == source; },
            key.owner);
        const auto* shared = std::get_if<SharedObjectOwner>(&key.owner);
        return source_matches && (!tier || key.tier == *tier) &&
               (!backend || (shared && shared->backend_id == *backend));
    });
}

void HybridIndex::Unregister(const std::string& instance, int64_t rank) {
    readers_.erase({instance, rank});
    // Shared objects outlive engine registrations. Remove only this rank's
    // engine contributions, including all of its source streams and groups.
    EraseIf([&](const ReplicaKey& key) {
        const auto* owner = std::get_if<EngineOwner>(&key.owner);
        return owner && owner->instance_id == instance &&
               owner->dp_rank == rank;
    });
}

uint8_t HybridIndex::Presence(ProjectedPrefix hash, HashDomain domain,
                              size_t group, const std::string& instance,
                              int64_t rank,
                              const std::set<std::string>& domains,
                              size_t expected_parts) const {
    const auto block = blocks_.find({domain, hash});
    if (block == blocks_.end()) return 0;
    if (group >= block->second.groups.size()) return 0;
    uint8_t mask = 0;
    for (const auto& [key, replica] : block->second.groups[group]) {
        if (replica.present_parts != expected_parts ||
            replica.parts.size() != expected_parts)
            continue;
        if (const auto* owner = std::get_if<EngineOwner>(&key.owner)) {
            if (owner->instance_id != instance || owner->dp_rank != rank)
                continue;
        } else if (!domains.contains(key.storage_domain))
            continue;
        // The four bits represent cumulative permitted-medium sets.
        const auto level = static_cast<unsigned>(key.tier);
        mask |= static_cast<uint8_t>((0x0fU << level) & 0x0fU);
    }
    return mask;
}

std::map<std::string, CacheHitResult> HybridIndex::Query(
    const ContextState& state, const ContextKey& context,
    std::span<const int32_t> token_ids, const std::optional<std::string>& salt,
    const std::optional<std::string>& filter) const {
    std::map<std::string, CacheHitResult> results;
    std::shared_lock layout_lock(state.mutex);
    auto layout = layout_;
    // Requires the state lock. A complete required group cannot be present
    // in an empty index, so cold queries need no token hashing at all.
    const auto zero_results = [&]() {
        results.clear();
        for (const auto& [instance, ranks] : state.instance_ranks) {
            if (filter && *filter != instance) continue;
            auto& result = results[instance];
            for (auto rank : ranks) {
                result.rank_matches.emplace(rank, RankCacheHitResult{});
                result.dp.emplace(rank, 0);
            }
        }
        return results;
    };
    if (filter ? !state.instance_ranks.contains(*filter)
               : state.instance_ranks.empty()) {
        return results;
    }
    if (state.sglang_probe_pending || !layout->CanServeQueries() ||
        blocks_.empty()) {
        return zero_results();
    }
    const bool needs_extra_key_format =
        DependsOnExtraKeyFormat(state.profile, context, salt);
    auto extra_key_format =
        needs_extra_key_format
            ? state.extra_key_format.value_or(VllmExtraKeyFormat::kUntagged)
            : VllmExtraKeyFormat::kUntagged;
    layout_lock.unlock();

    const bool bigram = state.profile.strategy == "sglang_bigram";
    const size_t logical_tokens =
        bigram && !token_ids.empty() ? token_ids.size() - 1 : token_ids.size();

    auto hashes_compatible = [](const CacheLayout& a, const CacheLayout& b) {
        return a.hash_unit_tokens == b.hash_unit_tokens &&
               a.hash_domains == b.hash_domains &&
               a.sglang_extra_key == b.sglang_extra_key;
    };

    constexpr int kMaxLayoutRetries = 3;
    for (int attempt = 0; attempt < kMaxLayoutRetries; ++attempt) {
        ContextKey hash_context = context;
        hash_context.block_size = layout->hash_unit_tokens;
        // Only complete hash units are accepted for hybrid recovery. The
        // ordinary SGLang path keeps its existing partial-page semantics.
        const size_t count =
            logical_tokens / static_cast<size_t>(layout->hash_unit_tokens);

        std::unique_ptr<HashChain> raw_chain;
        if (layout->hash_domains == std::vector<HashDomain>{HashDomain::kRaw}) {
            std::string error;
            std::unique_ptr<HashStrategy> fallback_strategy;
            const HashStrategy* strategy_ptr = SelectRawHashStrategy(
                state, extra_key_format, &fallback_strategy, &error);
            if (strategy_ptr)
                raw_chain = strategy_ptr->CreateChain(hash_context, token_ids,
                                                      salt, &error);
            if (!raw_chain || raw_chain->BlockCount() < count) return {};
            const auto dense = std::find_if(
                layout->groups.begin(), layout->groups.end(),
                [](const auto& group) {
                    return group.required && group.match == MatchPolicy::kDense;
                });
            if (dense != layout->groups.end()) {
                const size_t dense_slot =
                    static_cast<size_t>(dense - layout->groups.begin());
                const int64_t dense_block_tokens = dense->block_tokens;
                const size_t first =
                    static_cast<size_t>(dense_block_tokens /
                                        layout->hash_unit_tokens) -
                    1;
                // Dense recovery always needs its first physical block, even if
                // checkpoint/window groups have later entries. Hash outside the
                // lock; the complete scan rechecks presence under its shared
                // lock.
                const auto* hash =
                    first < count ? raw_chain->At(first, &error) : nullptr;
                std::shared_lock probe_lock(state.mutex);
                if (needs_extra_key_format) {
                    const auto current_format = state.extra_key_format.value_or(
                        VllmExtraKeyFormat::kUntagged);
                    if (current_format != extra_key_format) {
                        extra_key_format = current_format;
                        layout = layout_;
                        if (state.sglang_probe_pending ||
                            !layout->CanServeQueries() || blocks_.empty()) {
                            return zero_results();
                        }
                        continue;
                    }
                }
                bool skip_probe = false;
                if (layout_ != layout) {
                    if (state.sglang_probe_pending ||
                        !layout_->CanServeQueries() || blocks_.empty()) {
                        return zero_results();
                    }
                    if (!hashes_compatible(*layout_, *layout)) {
                        layout = layout_;
                        continue;
                    }
                    layout = layout_;
                    if (dense_slot >= layout->groups.size() ||
                        !layout->groups[dense_slot].required ||
                        layout->groups[dense_slot].match !=
                            MatchPolicy::kDense ||
                        layout->groups[dense_slot].block_tokens !=
                            dense_block_tokens) {
                        skip_probe = true;
                    }
                } else if (state.sglang_probe_pending ||
                           !layout->CanServeQueries() || blocks_.empty()) {
                    return zero_results();
                }
                if (!skip_probe) {
                    if (first >= count) return zero_results();
                    if (!hash) return {};
                    if (!blocks_.contains(
                            {HashDomain::kRaw, hash->projected})) {
                        return zero_results();
                    }
                    const size_t expected_parts =
                        layout->groups[dense_slot].parts.size();
                    bool any = false;
                    for (const auto& [instance, ranks] : state.instance_ranks) {
                        if (filter && *filter != instance) continue;
                        for (auto rank : ranks) {
                            const auto reader = readers_.find({instance, rank});
                            if (reader != readers_.end() &&
                                Presence(hash->projected, HashDomain::kRaw,
                                         dense_slot, instance, rank,
                                         reader->second, expected_parts) != 0) {
                                any = true;
                                break;
                            }
                        }
                        if (any) break;
                    }
                    if (!any) return zero_results();
                }
            }
        }
        std::map<HashDomain, std::vector<HashBlock>> hashes;
        for (auto domain : layout->hash_domains) {
            if (domain == HashDomain::kRaw && raw_chain) {
                auto& chain = hashes[domain];
                chain.reserve(count);
                for (size_t i = 0; i < count; ++i) {
                    std::string error;
                    const auto* hash = raw_chain->At(i, &error);
                    if (!hash) return {};
                    chain.push_back(*hash);
                }
            } else {
                std::string error;
                auto strategy = CreateHashStrategy(
                    state.profile, &error, domain, layout->sglang_extra_key,
                    extra_key_format);
                if (strategy)
                    error = strategy->Compute(hash_context, token_ids, salt,
                                              &hashes[domain]);
                if (!strategy || !error.empty()) {
                    LOG(ERROR) << "Special-KV query hash failed: " << error;
                    return {};
                }
            }
            if (hashes[domain].size() < count) return {};
        }

        std::shared_lock lock(state.mutex);
        if (needs_extra_key_format) {
            const auto current_format =
                state.extra_key_format.value_or(VllmExtraKeyFormat::kUntagged);
            if (current_format != extra_key_format) {
                extra_key_format = current_format;
                layout = layout_;
                if (state.sglang_probe_pending || !layout->CanServeQueries() ||
                    blocks_.empty()) {
                    return zero_results();
                }
                continue;
            }
        }
        if (layout_ != layout) {
            if (state.sglang_probe_pending || !layout_->CanServeQueries() ||
                blocks_.empty()) {
                return zero_results();
            }
            if (!hashes_compatible(*layout_, *layout)) {
                layout = layout_;
                continue;
            }
            layout = layout_;
        } else if (state.sglang_probe_pending || !layout->CanServeQueries() ||
                   blocks_.empty()) {
            return zero_results();
        }

        struct Candidate {
            const std::string* instance;
            int64_t rank;
            CacheHitResult* result;
        };
        std::vector<Candidate> candidates;
        std::unordered_map<std::string_view, std::vector<size_t>>
            domain_readers;
        for (const auto& [instance, ranks] : state.instance_ranks) {
            if (filter && *filter != instance) continue;
            auto result_it =
                results.emplace_hint(results.end(), instance, CacheHitResult{});
            for (auto rank : ranks) {
                const auto reader = readers_.find({instance, rank});
                if (reader == readers_.end()) continue;
                const size_t idx = candidates.size();
                candidates.push_back({&instance, rank, &result_it->second});
                for (const auto& dom : reader->second) {
                    domain_readers[dom].push_back(idx);
                }
            }
        }
        const size_t candidate_count = candidates.size();
        if (candidate_count == 0) {
            return results;
        }

        constexpr size_t kDirectLookupThreshold = 4;
        const bool use_lookup_map = candidate_count > kDirectLookupThreshold;
        std::unordered_map<std::string_view,
                           std::unordered_map<int64_t, size_t>>
            engine_lookup;
        if (use_lookup_map) {
            engine_lookup.reserve(results.size());
            for (size_t c = 0; c < candidate_count; ++c) {
                engine_lookup[*candidates[c].instance].emplace(
                    candidates[c].rank, c);
            }
        }
        auto find_candidate = [&](const EngineOwner& owner) -> size_t {
            if (!use_lookup_map) {
                for (size_t c = 0; c < candidate_count; ++c) {
                    if (candidates[c].rank == owner.dp_rank &&
                        *candidates[c].instance == owner.instance_id) {
                        return c;
                    }
                }
                return candidate_count;
            }
            auto inst_it = engine_lookup.find(owner.instance_id);
            if (inst_it == engine_lookup.end()) return candidate_count;
            auto rank_it = inst_it->second.find(owner.dp_rank);
            return rank_it == inst_it->second.end() ? candidate_count
                                                    : rank_it->second;
        };

        // Stream block-by-block across all candidates using O(candidate_count)
        // scratch memory instead of an O(count * candidate_count) matrix.
        // Order required groups as kDense -> kWindow -> kCheckpoint so dense
        // exhaustion terminates the block loop immediately and dead rows skip
        // stateless checkpoint lookups.
        struct GroupEval {
            size_t slot = 0;
            size_t expected_parts = 1;
            MatchPolicy match = MatchPolicy::kDense;
            size_t stride = 1;
            int64_t alignment_tokens = 1;
            size_t window_blocks = 0;
            std::vector<uint8_t> dense;
            std::vector<std::array<size_t, 4>> runs;
        };
        std::vector<GroupEval> eval_groups;
        eval_groups.reserve(layout->groups.size());
        auto append_groups = [&](MatchPolicy target) {
            for (size_t slot = 0; slot < layout->groups.size(); ++slot) {
                const auto& group = layout->groups[slot];
                if (!group.required || group.match != target) continue;
                GroupEval eval;
                eval.slot = slot;
                eval.expected_parts = group.parts.size();
                eval.match = group.match;
                eval.stride = static_cast<size_t>(group.block_tokens /
                                                  layout->hash_unit_tokens);
                eval.alignment_tokens = group.alignment_tokens;
                if (group.match == MatchPolicy::kDense) {
                    eval.dense.assign(candidate_count, 0x0f);
                } else if (group.match == MatchPolicy::kWindow) {
                    eval.window_blocks =
                        group.trailing_blocks > 0
                            ? static_cast<size_t>(group.trailing_blocks)
                            : static_cast<size_t>(RequiredWindowTrailingBlocks(
                                  group.window_tokens, group.block_tokens));
                    eval.runs.resize(candidate_count);
                }
                eval_groups.push_back(std::move(eval));
            }
        };
        append_groups(MatchPolicy::kDense);
        append_groups(MatchPolicy::kWindow);
        append_groups(MatchPolicy::kCheckpoint);

        std::vector<uint8_t> joint_row(candidate_count);
        std::vector<uint8_t> available(candidate_count);
        std::vector<std::array<int64_t, 4>> longest(candidate_count);

        auto fill_available = [&](size_t i, size_t slot,
                                  size_t expected_parts) {
            std::fill(available.begin(), available.end(), uint8_t{0});
            for (const auto& [domain, chain] : hashes) {
                const auto block = blocks_.find({domain, chain[i].projected});
                if (block == blocks_.end()) continue;
                if (slot >= block->second.groups.size()) continue;
                for (const auto& [key, replica] : block->second.groups[slot]) {
                    if (replica.present_parts != expected_parts ||
                        replica.parts.size() != expected_parts)
                        continue;
                    const uint8_t tier_mask = static_cast<uint8_t>(
                        (0x0fU << static_cast<unsigned>(key.tier)) & 0x0fU);
                    if (const auto* owner =
                            std::get_if<EngineOwner>(&key.owner)) {
                        const size_t c = find_candidate(*owner);
                        if (c != candidate_count) {
                            available[c] |= tier_mask;
                        }
                    } else if (auto readers_it =
                                   domain_readers.find(key.storage_domain);
                               readers_it != domain_readers.end()) {
                        for (size_t c : readers_it->second) {
                            available[c] |= tier_mask;
                        }
                    }
                }
            }
        };

        for (size_t i = 0; i < count; ++i) {
            const int64_t boundary =
                static_cast<int64_t>(i + 1) * layout->hash_unit_tokens;
            const bool layout_aligned =
                (boundary % layout->alignment_tokens == 0);
            std::fill(joint_row.begin(), joint_row.end(), uint8_t{0x0f});
            bool row_alive = true;
            bool dense_exhausted = false;

            for (auto& g : eval_groups) {
                const bool aligned = (boundary % g.alignment_tokens == 0);
                if (g.match == MatchPolicy::kDense) {
                    if ((i + 1) % g.stride != 0) {
                        if (row_alive) {
                            std::fill(joint_row.begin(), joint_row.end(),
                                      uint8_t{0});
                            row_alive = false;
                        }
                        continue;
                    }
                    fill_available(i, g.slot, g.expected_parts);
                    bool any_dense = false;
                    bool any_row = false;
                    for (size_t c = 0; c < candidate_count; ++c) {
                        g.dense[c] &= available[c];
                        any_dense |= (g.dense[c] != 0);
                        const uint8_t next =
                            aligned ? static_cast<uint8_t>(joint_row[c] &
                                                           g.dense[c])
                                    : uint8_t{0};
                        joint_row[c] = next;
                        any_row |= (next != 0);
                    }
                    row_alive = any_row;
                    if (!any_dense) {
                        dense_exhausted = true;
                        break;
                    }
                } else if (g.match == MatchPolicy::kWindow) {
                    if ((i + 1) % g.stride != 0) {
                        if (row_alive) {
                            std::fill(joint_row.begin(), joint_row.end(),
                                      uint8_t{0});
                            row_alive = false;
                        }
                        continue;
                    }
                    fill_available(i, g.slot, g.expected_parts);
                    const size_t required =
                        std::min(std::max<size_t>(1, g.window_blocks),
                                 (i + 1) / g.stride);
                    bool any_row = false;
                    for (size_t c = 0; c < candidate_count; ++c) {
                        uint8_t valid = 0;
                        auto& run = g.runs[c];
                        const uint8_t avail = available[c];
                        for (size_t level = 0; level < run.size(); ++level) {
                            run[level] =
                                (avail & (1U << level)) ? run[level] + 1 : 0;
                            if (run[level] >= required) {
                                valid |= static_cast<uint8_t>(1U << level);
                            }
                        }
                        const uint8_t next =
                            aligned ? static_cast<uint8_t>(joint_row[c] & valid)
                                    : uint8_t{0};
                        joint_row[c] = next;
                        any_row |= (next != 0);
                    }
                    row_alive = any_row;
                } else {  // MatchPolicy::kCheckpoint
                    if (!layout_aligned || !aligned || !row_alive) {
                        if (row_alive) {
                            std::fill(joint_row.begin(), joint_row.end(),
                                      uint8_t{0});
                            row_alive = false;
                        }
                        continue;
                    }
                    fill_available(i, g.slot, g.expected_parts);
                    bool any_row = false;
                    for (size_t c = 0; c < candidate_count; ++c) {
                        const uint8_t next =
                            static_cast<uint8_t>(joint_row[c] & available[c]);
                        joint_row[c] = next;
                        any_row |= (next != 0);
                    }
                    row_alive = any_row;
                }
            }
            if (dense_exhausted) {
                break;
            }
            if (!row_alive || !layout_aligned) {
                continue;
            }
            for (size_t c = 0; c < candidate_count; ++c) {
                const uint8_t mask = joint_row[c];
                if (mask == 0) continue;
                auto& best = longest[c];
                if (mask & 0x01U) best[0] = boundary;
                if (mask & 0x02U) best[1] = boundary;
                if (mask & 0x04U) best[2] = boundary;
                if (mask & 0x08U) best[3] = boundary;
            }
        }

        for (size_t c = 0; c < candidate_count; ++c) {
            const auto& best = longest[c];
            RankCacheHitResult matched{best[0], best[1], best[2], best[3]};
            auto& result = *candidates[c].result;
            result.rank_matches.emplace(candidates[c].rank, matched);
            result.dp.emplace(candidates[c].rank, matched.device);
            result.device = std::max(result.device, matched.device);
            result.cpu_local = std::max(result.cpu_local, matched.cpu_local);
            result.cpu_share = std::max(result.cpu_share, matched.cpu_share);
            result.disk = std::max(result.disk, matched.disk);
            result.longest_match_tokens = result.disk;
        }
        return results;
    }
    LOG_EVERY_N(WARNING, 100)
        << "Hybrid query exhausted layout/extra_key_format retries for model="
        << context.model_name;
    return results;
}

}  // namespace mooncake::conductor::prefixindex
