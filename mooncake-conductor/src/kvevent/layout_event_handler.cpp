#include "conductor/kvevent/event_manager.h"

#include <glog/logging.h>

#include <string>
#include <string_view>

#include "ascii_string.h"
#include "conductor/kvevent/object_key_parser.h"
#include "conductor/prefixindex/hybrid_index.h"
#include "conductor/prefixindex/layout_parser.h"

namespace mooncake::conductor::kvevent {
namespace {

using prefixindex::GroupMutation;
using prefixindex::LayoutSource;
using prefixindex::MatchPolicy;
using prefixindex::StorageTier;

prefixindex::ContextKey Context(const common::ServiceConfig& service) {
    return {service.tenant_id, service.model_name, service.lora_name,
            service.block_size};
}

prefixindex::EngineOwner Owner(const common::ServiceConfig& service) {
    return {service.endpoint, service.instance_id, service.dp_rank};
}

std::optional<StorageTier> EngineTier(
    const std::optional<std::string>& medium,
    const prefixindex::SourceLayout& binding) {
    const auto name = AsciiToLower(medium.value_or(""));
    if (name == "gpu" ||
        (name.empty() && binding.source == LayoutSource::kSglang))
        return StorageTier::kDevice;
    if (binding.source == LayoutSource::kSglang) {
        if (name == "cpu" || name == "cpu_pinned")
            return StorageTier::kCpuLocal;
        if (name == "disk") return StorageTier::kDisk;
    }
    return std::nullopt;
}

std::optional<StorageTier> ObjectTier(
    const std::optional<std::string>& medium) {
    const auto name = AsciiToLower(medium.value_or(""));
    if (name == "cpu" || name == "cpu_pinned") return StorageTier::kCpuShare;
    if (name == "disk") return StorageTier::kDisk;
    return std::nullopt;
}

std::string ResolveGroup(const prefixindex::SourceLayout& binding,
                         std::optional<int64_t> id, size_t* slot) {
    const auto group = binding.groups.find(id.value_or(0));
    if (group == binding.groups.end())
        return "event group is not present in the deployment mapping";
    *slot = group->second;
    return "";
}

int HexDigit(char ch) {
    if (ch >= '0' && ch <= '9') return ch - '0';
    if (ch >= 'a' && ch <= 'f') return ch - 'a' + 10;
    if (ch >= 'A' && ch <= 'F') return ch - 'A' + 10;
    return -1;
}

std::string NormalizeHexDigest(std::string_view encoded, std::string* out) {
    if (encoded.starts_with("0x") || encoded.starts_with("0X")) {
        encoded.remove_prefix(2);
    }
    if (encoded.size() < 16 || encoded.size() % 2 != 0) {
        return "connector_block_hash must be even-length hex with at least "
               "eight bytes";
    }
    out->clear();
    out->reserve(encoded.size());
    for (char ch : encoded) {
        const int nibble = HexDigit(ch);
        if (nibble < 0) {
            return "connector_block_hash contains a non-hex character";
        }
        out->push_back(
            static_cast<char>(nibble < 10 ? '0' + nibble : 'a' + nibble - 10));
    }
    return "";
}

std::string ObjectMutation(const common::ServiceConfig& service,
                           const prefixindex::ContextKey& context,
                           const prefixindex::SourceLayout& binding,
                           const zmq::MooncakeEventFields& fields,
                           const zmq::MooncakeObjectFields& object,
                           GroupMutation* mutation) {
    if (fields.backend_id.empty() || !object.object_key ||
        object.object_key->empty())
        return "backend_id and object_key are required";
    if (fields.tenant_id != context.tenant_id ||
        (fields.model_name && *fields.model_name != context.model_name) ||
        (fields.lora_name && *fields.lora_name != context.lora_name) ||
        (fields.block_size && *fields.block_size != context.block_size))
        return "object context conflicts with registered layout";

    const std::string storage_domain = binding.storage_domain.empty()
                                           ? "context-default"
                                           : binding.storage_domain;

    // SGLang hybrid L3 layouts match exact (namespace_prefix, component_suffix)
    // produced by ParseSglangObjectKey, avoiding ends_with collisions such as
    // "" vs "_0_swa" or "_k" vs "_0_k".
    if (binding.source == LayoutSource::kSglang) {
        ParsedSglangObjectKey parsed;
        if (std::string error =
                ParseSglangObjectKey(*object.object_key, &parsed);
            !error.empty()) {
            return error;
        }
        if (object.connector_block_hash.has_value()) {
            std::string normalized;
            if (std::string error = NormalizeHexDigest(
                    *object.connector_block_hash, &normalized);
                !error.empty()) {
                return error;
            }
            if (normalized != parsed.full_hash) {
                return "connector_block_hash conflicts with SGLang object_key";
            }
        }
        if (!object.seq_hashes.empty() &&
            (object.seq_hashes.size() != 1 ||
             object.seq_hashes.front() != parsed.prefix.value)) {
            return "object hash conflicts with seq_hashes";
        }
        const prefixindex::ObjectPartRule* selected = nullptr;
        for (const auto& rule : binding.objects) {
            if (rule.key_prefix == parsed.namespace_prefix &&
                rule.key_suffix == parsed.component_suffix) {
                if (selected != nullptr) {
                    return "object key matches multiple layout rules";
                }
                selected = &rule;
            }
        }
        if (selected == nullptr) {
            return "object key does not match the deployment layout";
        }
        mutation->context = context;
        mutation->prefixes = {parsed.prefix};
        mutation->group = selected->group;
        mutation->part = selected->part;
        mutation->owner = prefixindex::SharedObjectOwner{
            service.endpoint, fields.backend_id, *object.object_key};
        mutation->storage_domain = storage_domain;
        mutation->replica = selected->replica;
        mutation->hash_domain = binding.hash_domain;
        return "";
    }

    const std::string_view key = *object.object_key;
    const prefixindex::ObjectPartRule* selected = nullptr;
    for (const auto& rule : binding.objects) {
        if (key.size() <= rule.key_prefix.size() + rule.key_suffix.size() ||
            !key.starts_with(rule.key_prefix) ||
            !key.ends_with(rule.key_suffix))
            continue;
        if (selected) return "object key matches multiple layout rules";
        selected = &rule;
    }
    if (!selected) return "object key does not match the deployment layout";
    const auto hash = key.substr(
        selected->key_prefix.size(),
        key.size() - selected->key_prefix.size() - selected->key_suffix.size());
    // Rules isolate the exact hash field. Rank/group/schema strings remain in
    // the fixed prefix/suffix, so they cannot be mistaken for a cache hash.
    if (hash.size() != 64 && hash.size() != 16)
        return "object hash must be a 64- or 16-character hex digest";
    uint64_t projected = 0;
    const size_t start =
        service.hash_profile.strategy == "vllm_v1" ? hash.size() - 16 : 0;
    for (size_t i = 0; i < hash.size(); ++i) {
        const int digit = HexDigit(hash[i]);
        if (digit < 0) return "object hash contains non-hex characters";
        if (i >= start && i < start + 16)
            projected = (projected << 4) | static_cast<uint64_t>(digit);
    }
    if (!object.seq_hashes.empty() && (object.seq_hashes.size() != 1 ||
                                       object.seq_hashes.front() != projected))
        return "object hash conflicts with seq_hashes";
    mutation->context = context;
    mutation->prefixes = {{projected}};
    mutation->group = selected->group;
    mutation->part = selected->part;
    mutation->owner = prefixindex::SharedObjectOwner{
        service.endpoint, fields.backend_id, *object.object_key};
    mutation->storage_domain = storage_domain;
    mutation->replica = selected->replica;
    mutation->hash_domain = binding.hash_domain;
    return "";
}

}  // namespace

std::string KVEventHandler::HandleGroupedVllmStored(
    const zmq::VllmStoredEvent& event) {
    if (!local_layout_.layout ||
        !local_layout_.layout->unavailable_reason.empty()) {
        return "";
    }
    const auto tier = EngineTier(event.medium, local_layout_);
    // Connector CPU announcements do not prove Store residency. Raw Mooncake
    // objects supply the authoritative Store/Remove lifecycle instead.
    if (!tier) return "";
    size_t slot = 0;
    if (auto error = ResolveGroup(local_layout_, event.group_idx, &slot);
        !error.empty())
        return error;
    const auto& group = local_layout_.layout->groups[slot];
    if (auto error = prefixindex::ValidateVllmGroupedStoredAssertions(
            event, service_, *local_layout_.layout, group, *tier);
        !error.empty())
        return error;
    // Grouped queries cannot recompute these hashes, so they would never match.
    if (event.hash_lookahead_tokens > 0) {
        LOG_EVERY_N(WARNING, 1000)
            << "Ignoring vLLM lookahead block hashes, which are not supported "
               "with a cache layout. model="
            << service_.model_name << " instance=" << service_.instance_id;
        return "";
    }
    GroupMutation mutation{.context = Context(service_),
                           .group = slot,
                           .tier = *tier,
                           .owner = Owner(service_),
                           .hash_domain = local_layout_.hash_domain};
    if (auto error =
            NormalizeExternalHashes(event.block_hashes, &mutation.prefixes);
        !error.empty())
        return error;
    return manager_->GetIndexer()->StoreGrouped(mutation);
}

std::string KVEventHandler::HandleGroupedVllmRemoved(
    const zmq::VllmRemovedEvent& event) {
    if (!local_layout_.layout ||
        !local_layout_.layout->unavailable_reason.empty()) {
        return "";
    }
    const auto tier = EngineTier(event.medium, local_layout_);
    if (!tier) return "";
    if (event.group_idx.has_value() && *event.group_idx < 0) {
        return "group_idx must be non-negative";
    }
    // BlockRemoved for an unseen group is a safe no-op and never creates a
    // group slot.
    const auto group_it = local_layout_.groups.find(event.group_idx.value_or(0));
    if (group_it == local_layout_.groups.end()) {
        return "";
    }
    GroupMutation mutation{.context = Context(service_),
                           .group = group_it->second,
                           .tier = *tier,
                           .owner = Owner(service_),
                           .hash_domain = local_layout_.hash_domain};
    if (auto error =
            NormalizeExternalHashes(event.block_hashes, &mutation.prefixes);
        !error.empty())
        return error;
    return manager_->GetIndexer()->RemoveGrouped(mutation);
}

std::string KVEventHandler::HandleGroupedSglangStored(
    const zmq::SglangStoredEvent& event) {
    if (!local_layout_.layout ||
        !local_layout_.layout->unavailable_reason.empty()) {
        return "";
    }
    // Verified SGLang /server_info hybrid layouts operate in L3-only mode
    // (empty engine group map) so L1/L2 events cannot synthesize cross-tier
    // hits with L3 auxiliary pools.
    if (local_layout_.source == LayoutSource::kSglang &&
        local_layout_.groups.empty()) {
        return "";
    }
    const auto tier = EngineTier(event.medium, local_layout_);
    if (!tier) return "unsupported SGLang medium";
    size_t slot = 0;
    if (auto error = ResolveGroup(local_layout_, 0, &slot); !error.empty())
        return error;
    const auto& group = local_layout_.layout->groups[slot];
    if (group.match != MatchPolicy::kDense)
        return "native SGLang pages do not certify independent "
               "checkpoint/window components";
    if (event.block_size <= 0 || event.block_size > group.block_tokens)
        return "unsupported SGLang page geometry";
    if (event.lora_name.value_or("") != service_.lora_name ||
        (event.lora_id && (*event.lora_id <= 0 || !event.lora_name ||
                           !local_layout_.layout->sglang_extra_key)))
        return "unsupported SGLang LoRA identity";
    GroupMutation mutation{.context = Context(service_),
                           .group = slot,
                           .tier = *tier,
                           .owner = Owner(service_),
                           .hash_domain = local_layout_.hash_domain};
    for (auto hash : event.block_hashes) mutation.prefixes.push_back({hash});
    return manager_->GetIndexer()->StoreGrouped(mutation);
}

std::string KVEventHandler::HandleGroupedSglangRemoved(
    const zmq::SglangRemovedEvent& event) {
    if (!local_layout_.layout ||
        !local_layout_.layout->unavailable_reason.empty()) {
        return "";
    }
    if (local_layout_.source == LayoutSource::kSglang &&
        local_layout_.groups.empty()) {
        return "";
    }
    const auto tier = EngineTier(event.medium, local_layout_);
    if (!tier) return "unsupported SGLang medium";
    size_t slot = 0;
    if (auto error = ResolveGroup(local_layout_, 0, &slot); !error.empty())
        return error;
    if (local_layout_.layout->groups[slot].match != MatchPolicy::kDense)
        return "unobservable SGLang component";
    GroupMutation mutation{.context = Context(service_),
                           .group = slot,
                           .tier = *tier,
                           .owner = Owner(service_),
                           .hash_domain = local_layout_.hash_domain};
    for (auto hash : event.block_hashes) mutation.prefixes.push_back({hash});
    return manager_->GetIndexer()->RemoveGrouped(mutation);
}

std::string KVEventHandler::HandleGroupedMooncakeStoredForContext(
    const prefixindex::ContextKey& context,
    const prefixindex::SourceLayout& layout,
    const zmq::MooncakeStoredEvent& event) {
    if (!layout.layout || !layout.layout->unavailable_reason.empty()) {
        return "";
    }
    const auto tier = ObjectTier(event.fields.medium);
    if (!tier) return "unsupported shared storage medium";
    GroupMutation mutation;
    if (auto error = ObjectMutation(service_, context, layout, event.fields,
                                    event.object, &mutation);
        !error.empty())
        return error;
    mutation.tier = *tier;
    return manager_->GetIndexer()->StoreGrouped(mutation);
}

std::string KVEventHandler::HandleGroupedMooncakeRemovedForContext(
    const prefixindex::ContextKey& context,
    const prefixindex::SourceLayout& layout,
    const zmq::MooncakeRemovedEvent& event) {
    if (!layout.layout || !layout.layout->unavailable_reason.empty()) {
        return "";
    }
    GroupMutation mutation;
    if (auto error = ObjectMutation(service_, context, layout, event.fields,
                                    event.object, &mutation);
        !error.empty())
        return error;
    if (event.fields.medium) {
        const auto tier = ObjectTier(event.fields.medium);
        if (!tier) return "unsupported shared storage medium";
        mutation.tier = *tier;
        return manager_->GetIndexer()->RemoveGrouped(mutation);
    }
    for (auto tier : {StorageTier::kCpuShare, StorageTier::kDisk}) {
        mutation.tier = tier;
        if (auto error = manager_->GetIndexer()->RemoveGrouped(mutation);
            !error.empty())
            return error;
    }
    return "";
}

std::string KVEventHandler::HandleGroupedMooncakeStored(
    const zmq::MooncakeStoredEvent& event) {
    return HandleGroupedMooncakeStoredForContext(Context(service_),
                                                 local_layout_, event);
}

std::string KVEventHandler::HandleGroupedMooncakeRemoved(
    const zmq::MooncakeRemovedEvent& event) {
    return HandleGroupedMooncakeRemovedForContext(Context(service_),
                                                  local_layout_, event);
}

}  // namespace mooncake::conductor::kvevent
