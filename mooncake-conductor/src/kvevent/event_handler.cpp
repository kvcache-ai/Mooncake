#include "conductor/kvevent/event_manager.h"

#include <glog/logging.h>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include "ascii_string.h"
#include "conductor/kvevent/object_key_parser.h"
#include "conductor/prefixindex/hybrid_index.h"
#include "conductor/prefixindex/layout_parser.h"
#include "integer_parser.h"

namespace mooncake::conductor::kvevent {

namespace {

prefixindex::ContextKey ContextFromService(
    const common::ServiceConfig& service) {
    return {.tenant_id = service.tenant_id,
            .model_name = service.model_name,
            .lora_name = service.lora_name,
            .block_size = service.block_size};
}

prefixindex::HashProfile ProfileFromService(
    const common::ServiceConfig& service) {
    return service.hash_profile;
}

prefixindex::EngineOwner EngineOwnerFromService(
    const common::ServiceConfig& service) {
    return {.source_stream = service.endpoint,
            .instance_id = service.instance_id,
            .dp_rank = service.dp_rank};
}

std::optional<prefixindex::StorageTier> SharedTier(
    const std::optional<std::string>& medium) {
    const std::string normalized = AsciiToLower(medium.value_or(""));
    if (normalized == "cpu" || normalized == "cpu_pinned") {
        return prefixindex::StorageTier::kCpuShare;
    }
    if (normalized == "disk") {
        return prefixindex::StorageTier::kDisk;
    }
    return std::nullopt;
}

std::optional<prefixindex::StorageTier> VllmTier(
    const std::optional<std::string>& medium) {
    const std::string normalized = AsciiToLower(medium.value_or(""));
    if (normalized == "gpu") {
        return prefixindex::StorageTier::kDevice;
    }
    if (normalized == "cpu") {
        return prefixindex::StorageTier::kCpuLocal;
    }
    return std::nullopt;
}

bool IsSglangDeviceMedium(const std::optional<std::string>& medium) {
    // SGLang's base radix caches omit medium for their engine-local cache.
    // The upstream wire name remains GPU on both GPU and NPU platforms.
    // Explicit CPU_PINNED and DISK values identify HiCache tiers instead.
    return !medium.has_value() || AsciiToLower(*medium) == "gpu";
}

std::optional<prefixindex::StorageTier> SglangLocalTier(
    const std::optional<std::string>& medium) {
    const std::string normalized = AsciiToLower(medium.value_or(""));
    if (normalized == "cpu" || normalized == "cpu_pinned") {
        return prefixindex::StorageTier::kCpuLocal;
    }
    if (normalized == "disk") {
        return prefixindex::StorageTier::kDisk;
    }
    return std::nullopt;
}

std::string OriginalMedium(const std::optional<std::string>& medium) {
    return medium.value_or("");
}

std::string ParseNonNegativeGroupId(
    const std::optional<std::string>& encoded_group,
    std::optional<int64_t>* out) {
    out->reset();
    if (!encoded_group.has_value() || encoded_group->empty()) {
        return "";
    }
    // Default options reject surrounding whitespace and a leading plus, and
    // require the whole value to be consumed.
    const auto group = TryParseInteger<int64_t>(*encoded_group);
    if (!group.has_value() || *group < 0) {
        return "group_id must be a non-negative decimal integer or nil";
    }
    *out = *group;
    return "";
}

std::string NormalizeExternalHash(const zmq::ExternalHash& external_hash,
                                  prefixindex::ProjectedPrefix* output) {
    if (const auto* integer = std::get_if<uint64_t>(&external_hash)) {
        output->value = *integer;
        return "";
    }
    const auto& bytes = std::get<std::vector<uint8_t>>(external_hash);
    if (bytes.size() < 8) {
        return "binary hash must contain at least eight bytes";
    }
    uint64_t projected = 0;
    for (size_t index = bytes.size() - 8; index < bytes.size(); ++index) {
        projected = (projected << 8) | bytes[index];
    }
    output->value = projected;
    return "";
}

}  // namespace

std::string NormalizeExternalHashes(
    const std::vector<zmq::ExternalHash>& external_hashes,
    std::vector<prefixindex::ProjectedPrefix>* output) {
    std::vector<prefixindex::ProjectedPrefix> normalized;
    normalized.reserve(external_hashes.size());
    for (size_t index = 0; index < external_hashes.size(); ++index) {
        prefixindex::ProjectedPrefix prefix;
        if (std::string error =
                NormalizeExternalHash(external_hashes[index], &prefix);
            !error.empty()) {
            return "block_hashes[" + std::to_string(index) + "]: " + error;
        }
        normalized.push_back(prefix);
    }
    *output = std::move(normalized);
    return "";
}

namespace {

int HexNibble(char character) {
    if (character >= '0' && character <= '9') {
        return character - '0';
    }
    if (character >= 'a' && character <= 'f') {
        return character - 'a' + 10;
    }
    if (character >= 'A' && character <= 'F') {
        return character - 'A' + 10;
    }
    return -1;
}

struct ConnectorHash {
    prefixindex::ProjectedPrefix prefix;
    std::string normalized_hex;
};

std::string DecodeConnectorHash(std::string_view encoded,
                                ConnectorHash* output) {
    if (encoded.starts_with("0x") || encoded.starts_with("0X")) {
        encoded.remove_prefix(2);
    }
    if (encoded.size() < 16 || encoded.size() % 2 != 0) {
        return "connector_block_hash must be even-length hex with at least "
               "eight bytes";
    }
    std::string normalized;
    normalized.reserve(encoded.size());
    for (char character : encoded) {
        const int nibble = HexNibble(character);
        if (nibble < 0) {
            return "connector_block_hash contains a non-hex character";
        }
        normalized.push_back(
            static_cast<char>(nibble < 10 ? '0' + nibble : 'a' + nibble - 10));
    }
    uint64_t projected = 0;
    for (size_t index = normalized.size() - 16; index < normalized.size();
         ++index) {
        projected = (projected << 4) |
                    static_cast<uint64_t>(HexNibble(normalized[index]));
    }
    output->prefix.value = projected;
    output->normalized_hex = std::move(normalized);
    return "";
}

std::string ValidateSeqHashes(const std::vector<uint64_t>& seq_hashes,
                              prefixindex::ProjectedPrefix prefix) {
    if (seq_hashes.empty()) {
        return "";
    }
    if (seq_hashes.size() != 1 || seq_hashes.front() != prefix.value) {
        return "seq_hashes conflicts with connector_block_hash low64";
    }
    return "";
}

prefixindex::ContextKey MooncakeContext(
    const zmq::MooncakeEventFields& fields) {
    return {.tenant_id = fields.tenant_id,
            .model_name = fields.model_name.value_or(""),
            .lora_name = fields.lora_name.value_or(""),
            .block_size = fields.block_size.value_or(0)};
}

std::string ValidateMooncakeContext(const zmq::MooncakeEventFields& fields,
                                    prefixindex::ContextKey* context) {
    *context = MooncakeContext(fields);
    if (context->tenant_id.empty()) {
        return "tenant_id is required";
    }
    if (context->model_name.empty()) {
        return "model_name is required";
    }
    if (context->block_size <= 0) {
        return "block_size must be positive";
    }
    return "";
}

template <typename Event>
size_t HashCount(const Event& event) {
    return event.block_hashes.size();
}

std::optional<int64_t> ExtractStoreGroupId(const std::string& object_id) {
    ParsedVllmObjectKey parsed;
    if (!ParseVllmObjectKey(object_id, &parsed).empty()) {
        return std::nullopt;
    }
    return parsed.group_id;
}

// Pre-scan filter for vLLM GPU BlockStored events before dynamic group
// discovery: drops non-GPU events, placeholders (block_size <= 0), negative
// group_idx, and invalid/mismatched LoRA events so they never pollute context
// topology.
bool ShouldObserveVllmEvent(const zmq::VllmStoredEvent& event,
                            const common::ServiceConfig& service) {
    if (AsciiToLower(event.medium.value_or("")) != "gpu") {
        return false;
    }
    if (event.block_size <= 0) {
        return false;
    }
    if (event.group_idx.has_value() && *event.group_idx < 0) {
        return false;
    }
    const std::string lora_name = event.lora_name.value_or("");
    if (lora_name != service.lora_name) {
        return false;
    }
    if (event.lora_id.has_value() &&
        (*event.lora_id <= 0 || lora_name.empty())) {
        return false;
    }
    return true;
}

bool NeedsVllmObservation(const prefixindex::ObservedVllmGroup& obs,
                          bool is_hybrid,
                          const prefixindex::SourceLayout& layout) {
    if (!is_hybrid) {
        return obs.group_idx != 0 ||
               (obs.spec_kind.has_value() &&
                !prefixindex::IsVllmFullAttentionKind(*obs.spec_kind)) ||
               obs.sliding_window.has_value();
    }
    if (!layout.dynamic_groups_allowed || !layout.layout ||
        !layout.layout->unavailable_reason.empty()) {
        return false;
    }
    if (obs.block_size <= 0 || obs.block_size > prefixindex::kMaxBlockTokens ||
        obs.block_size % layout.layout->hash_unit_tokens != 0) {
        return true;
    }
    const auto group_it = layout.groups.find(obs.group_idx);
    if (group_it == layout.groups.end()) {
        return true;
    }
    const auto& grp = layout.layout->groups[group_it->second];
    if (!grp.policy_confirmed) {
        return true;
    }
    if (obs.block_size > grp.block_tokens) {
        return true;
    }
    if (grp.match == prefixindex::MatchPolicy::kWindow &&
        obs.block_size != grp.block_tokens) {
        return true;
    }
    if (obs.spec_kind.has_value()) {
        if (grp.event_kind.empty()) {
            return true;
        }
        if (prefixindex::IsVllmFullAttentionKind(*obs.spec_kind)) {
            return grp.match != prefixindex::MatchPolicy::kDense ||
                   obs.sliding_window.has_value();
        }
        if (*obs.spec_kind == "mamba") {
            return grp.match != prefixindex::MatchPolicy::kCheckpoint ||
                   obs.sliding_window.has_value();
        }
        if (prefixindex::IsVllmWindowKind(*obs.spec_kind)) {
            return grp.match != prefixindex::MatchPolicy::kWindow ||
                   !obs.sliding_window.has_value() ||
                   *obs.sliding_window != grp.window_tokens;
        }
        // Unknown kv_cache_spec_kind must fail-close the context.
        return true;
    }
    if (obs.group_idx != 0 || obs.sliding_window.has_value()) {
        return true;
    }
    return false;
}

bool MatchesOptionalEventContext(const prefixindex::ContextKey& ctx,
                                 const zmq::MooncakeEventFields& fields) {
    if (ctx.tenant_id != fields.tenant_id) return false;
    if (fields.model_name.has_value() && ctx.model_name != *fields.model_name) {
        return false;
    }
    if (fields.lora_name.has_value() && ctx.lora_name != *fields.lora_name) {
        return false;
    }
    if (fields.block_size.has_value() && ctx.block_size != *fields.block_size) {
        return false;
    }
    return true;
}

constexpr std::string_view kGroupedMutationRequired =
    "special-KV context requires a grouped mutation";

}  // namespace

KVEventHandler::KVEventHandler(EventManager* manager, common::ServiceConfig svc,
                               prefixindex::SourceLayout layout)
    : manager_(manager),
      service_(std::move(svc)),
      local_is_hybrid_(layout.layout != nullptr),
      local_layout_(std::move(layout)),
      explicit_layout_(local_is_hybrid_) {}

void KVEventHandler::SyncEngineContextLayout() {
    if (explicit_layout_) {
        if (auto state = cached_state_.lock()) {
            if (!state->retired.load(std::memory_order_acquire) &&
                state->layout_version.load(std::memory_order_acquire) ==
                    local_layout_version_) {
                return;
            }
        }
        uint64_t version = 0;
        bool is_hybrid = false;
        prefixindex::SourceLayout snapshot;
        std::shared_ptr<prefixindex::ContextState> state_ptr;
        if (manager_->GetIndexer()->GetContextLayoutSnapshot(
                ContextFromService(service_), &version, &is_hybrid, &snapshot,
                &state_ptr)) {
            cached_state_ = state_ptr;
            local_layout_version_ = version;
            if (is_hybrid && snapshot.layout &&
                (!snapshot.layout->unavailable_reason.empty() ||
                 local_layout_.dynamic_groups_allowed)) {
                local_layout_ = std::move(snapshot);
                local_is_hybrid_ = true;
            }
        }
        return;
    }

    // Fast path: 2 acquire loads and zero mutex acquisitions in steady state.
    if (auto state = cached_state_.lock()) {
        if (!state->retired.load(std::memory_order_acquire)) {
            if (state->layout_version.load(std::memory_order_acquire) ==
                local_layout_version_) {
                return;
            }
        } else {
            cached_state_.reset();
            local_layout_version_ = 0;
        }
    }

    uint64_t version = 0;
    bool is_hybrid = false;
    prefixindex::SourceLayout snapshot;
    std::shared_ptr<prefixindex::ContextState> state_ptr;
    if (manager_->GetIndexer()->GetContextLayoutSnapshot(
            ContextFromService(service_), &version, &is_hybrid, &snapshot,
            &state_ptr)) {
        cached_state_ = state_ptr;
        local_layout_version_ = version;
        local_is_hybrid_ = is_hybrid;
        local_layout_ = is_hybrid ? std::move(snapshot)
                                  : prefixindex::SourceLayout{};
    } else {
        cached_state_.reset();
        local_layout_version_ = 0;
        local_is_hybrid_ = false;
        local_layout_ = {};
    }
}

bool KVEventHandler::ObserveSingleVllmStored(
    const zmq::VllmStoredEvent& event) {
    if (!ShouldObserveVllmEvent(event, service_)) {
        return true;
    }
    const prefixindex::ObservedVllmGroup obs{
        .group_idx = event.group_idx.value_or(0),
        .spec_kind = event.kv_cache_spec_kind,
        .block_size = event.block_size,
        .sliding_window = event.kv_cache_spec_sliding_window,
    };
    if (!NeedsVllmObservation(obs, local_is_hybrid_, local_layout_)) {
        return true;
    }
    prefixindex::SourceLayout updated_layout;
    uint64_t updated_version = 0;
    const std::string err = manager_->GetIndexer()->ObserveVllmGroups(
        ContextFromService(service_), ProfileFromService(service_), {obs},
        manager_->RuntimeOptions().require_vllm_metrics_for_mamba,
        &updated_layout, &updated_version, ExtractStoreGroupId);
    if (!err.empty()) {
        LOG(WARNING) << "vLLM group observation failed endpoint="
                     << service_.endpoint << " error=" << err;
        return false;
    }
    if (updated_layout.layout != nullptr) {
        local_layout_ = std::move(updated_layout);
        local_is_hybrid_ = true;
        local_layout_version_ = updated_version;
        if (cached_state_.expired()) {
            uint64_t unused_ver = 0;
            bool unused_hybrid = false;
            prefixindex::SourceLayout unused_layout;
            std::shared_ptr<prefixindex::ContextState> state_ptr;
            if (manager_->GetIndexer()->GetContextLayoutSnapshot(
                    ContextFromService(service_), &unused_ver, &unused_hybrid,
                    &unused_layout, &state_ptr)) {
                cached_state_ = state_ptr;
            }
        }
    }
    return true;
}

void KVEventHandler::PurgePoolBindingsForContextLocked(
    const prefixindex::ContextKey& context) {
    for (auto it = pool_bindings_.begin(); it != pool_bindings_.end();) {
        if (it->second.context == context) {
            it = pool_bindings_.erase(it);
        } else {
            ++it;
        }
    }
}

void KVEventHandler::RecordHybridContextRouteLocked(
    const prefixindex::ContextKey& context, const std::string& physical_model,
    const std::string& namespace_prefix) {
    all_touched_contexts_.insert(context);
    touched_hybrid_contexts_.insert(context);
    hybrid_remove_routes_[{context.tenant_id, ""}].insert(context);
    if (!context.model_name.empty()) {
        hybrid_remove_routes_[{context.tenant_id, context.model_name}].insert(
            context);
    }
    if (!physical_model.empty()) {
        hybrid_remove_routes_[{context.tenant_id, physical_model}].insert(
            context);
    }
    if (!namespace_prefix.empty()) {
        hybrid_remove_routes_[{context.tenant_id, namespace_prefix}].insert(
            context);
    }
}

bool KVEventHandler::BeginDispatch() {
    std::lock_guard lock(lifecycle_mu_);
    if (!available_) {
        return false;
    }
    ++in_flight_;
    return true;
}

void KVEventHandler::EndDispatch() {
    {
        std::lock_guard lock(lifecycle_mu_);
        --in_flight_;
    }
    lifecycle_cv_.notify_all();
}

void KVEventHandler::MarkUnavailable() {
    std::lock_guard lock(lifecycle_mu_);
    available_ = false;
}

void KVEventHandler::WaitForIdle() {
    std::unique_lock lock(lifecycle_mu_);
    lifecycle_cv_.wait(lock, [this] { return in_flight_ == 0; });
}

std::string KVEventHandler::HandleBatch(const zmq::DecodedBatch& batch,
                                        const zmq::MessageMetadata& metadata) {
    if (!BeginDispatch()) {
        return "subscription unavailable";
    }
    DispatchLease lease(this);
    if (manager_->IsStopped()) {
        return "manager stopped";
    }
    if (metadata.publisher_kind != service_.publisher_kind) {
        return "message publisher kind conflicts with trusted registration";
    }
    if (metadata.endpoint != service_.endpoint) {
        return "message endpoint conflicts with trusted registration";
    }
    if (service_.publisher_kind == common::PublisherKind::kVllm) {
        const auto* vllm_batch = std::get_if<zmq::VllmEventBatch>(&batch);
        if (vllm_batch == nullptr) {
            return "registered vLLM source received a Mooncake batch";
        }
        return HandleVllmBatch(*vllm_batch, metadata);
    }
    if (service_.publisher_kind == common::PublisherKind::kSglang) {
        if (const auto* sglang_batch =
                std::get_if<zmq::SglangEventBatch>(&batch);
            sglang_batch != nullptr) {
            return HandleSglangBatch(*sglang_batch, metadata);
        }
        return "registered SGLang source received an unsupported batch";
    }
    const auto* mooncake_batch = std::get_if<zmq::MooncakeEventBatch>(&batch);
    if (mooncake_batch == nullptr) {
        return "registered Mooncake source received a vLLM batch";
    }
    return HandleMooncakeBatch(*mooncake_batch, metadata);
}

void KVEventHandler::OnSourceStale(const std::string& cache_pool_key,
                                   const zmq::MessageMetadata& metadata,
                                   const std::string& reason) {
    // ZMQClient::MarkStale() already reported why the source went stale, so
    // only the retraction this handler performs is logged here.
    // InvalidateEndpoint() stops admitting callbacks before it retracts the
    // index entries, and it runs on the source's own event loop between
    // dispatches, so no batch of ours is in flight while the index is mutated.
    if (std::string error = InvalidateEndpoint(); !error.empty()) {
        LOG(ERROR) << "Failed to retract stale source service_key="
                   << cache_pool_key << " endpoint=" << service_.endpoint
                   << " error=" << error;
    } else {
        LOG(WARNING) << "Retracted stale source service_key=" << cache_pool_key
                     << " endpoint=" << service_.endpoint
                     << " last_sequence=" << metadata.sequence
                     << " reason=" << reason;
    }
}

std::string KVEventHandler::HandleVllmBatch(
    const zmq::VllmEventBatch& batch, const zmq::MessageMetadata& metadata) {
    if (batch.data_parallel_rank.has_value() &&
        *batch.data_parallel_rank != service_.dp_rank) {
        LOG(WARNING) << "Rejected vLLM batch DP assertion endpoint="
                     << service_.endpoint << " publisher_kind="
                     << common::PublisherKindName(metadata.publisher_kind)
                     << " instance=" << service_.instance_id
                     << " expected_dp=" << service_.dp_rank
                     << " actual_dp=" << *batch.data_parallel_rank
                     << " topic=" << metadata.topic
                     << " seq=" << metadata.sequence;
        return "batch data_parallel_rank conflicts with trusted registration";
    }

    SyncEngineContextLayout();
    if (local_is_hybrid_ && local_layout_.layout &&
        !local_layout_.layout->unavailable_reason.empty()) {
        return "";
    }

    // Lock-free batch pre-scan for dynamic group discovery / lazy slot
    // expansion. Locked layouts (dynamic_groups_allowed == false) skip this.
    if (!local_is_hybrid_ || local_layout_.dynamic_groups_allowed) {
        std::vector<prefixindex::ObservedVllmGroup> observed;
        bool needs_observe = false;
        for (const auto& decoded : batch.events) {
            if (!decoded.ok()) continue;
            const auto* stored =
                std::get_if<zmq::VllmStoredEvent>(&*decoded.event);
            if (stored == nullptr || !ShouldObserveVllmEvent(*stored, service_))
                continue;
            prefixindex::ObservedVllmGroup obs{
                .group_idx = stored->group_idx.value_or(0),
                .spec_kind = stored->kv_cache_spec_kind,
                .block_size = stored->block_size,
                .sliding_window = stored->kv_cache_spec_sliding_window,
            };
            if (NeedsVllmObservation(obs, local_is_hybrid_, local_layout_)) {
                needs_observe = true;
            }
            observed.push_back(std::move(obs));
        }
        if (needs_observe) {
            prefixindex::SourceLayout updated_layout;
            uint64_t updated_version = 0;
            const std::string obs_err =
                manager_->GetIndexer()->ObserveVllmGroups(
                    ContextFromService(service_), ProfileFromService(service_),
                    observed,
                    manager_->RuntimeOptions().require_vllm_metrics_for_mamba,
                    &updated_layout, &updated_version, ExtractStoreGroupId);
            if (!obs_err.empty()) {
                // Never return non-empty here: ZMQClient treats a non-empty
                // HandleBatch return as a fatal transport error and calls
                // MarkStale().
                LOG(WARNING) << "vLLM batch pre-scan observation failed "
                                "endpoint="
                             << service_.endpoint << " error=" << obs_err;
                return "";
            }
            if (updated_layout.layout != nullptr) {
                local_layout_ = std::move(updated_layout);
                local_is_hybrid_ = true;
                local_layout_version_ = updated_version;
                if (cached_state_.expired()) {
                    uint64_t unused_ver = 0;
                    bool unused_hybrid = false;
                    prefixindex::SourceLayout unused_layout;
                    std::shared_ptr<prefixindex::ContextState> state_ptr;
                    if (manager_->GetIndexer()->GetContextLayoutSnapshot(
                            ContextFromService(service_), &unused_ver,
                            &unused_hybrid, &unused_layout, &state_ptr)) {
                        cached_state_ = state_ptr;
                    }
                }
            }
            if (local_is_hybrid_ && local_layout_.layout &&
                !local_layout_.layout->unavailable_reason.empty()) {
                // Context fail-closed: return "" so ZMQClient stays healthy.
                return "";
            }
        }
    }

    for (size_t index = 0; index < batch.events.size(); ++index) {
        const auto& decoded = batch.events[index];
        if (!decoded.ok()) {
            LOG(WARNING) << "Rejected vLLM event endpoint=" << service_.endpoint
                         << " publisher_kind="
                         << common::PublisherKindName(metadata.publisher_kind)
                         << " instance=" << service_.instance_id
                         << " dp_rank=" << service_.dp_rank
                         << " topic=" << metadata.topic
                         << " seq=" << metadata.sequence
                         << " event_index=" << index
                         << " error=" << decoded.error;
            continue;
        }
        std::string error = std::visit(
            [&](const auto& event) -> std::string {
                using Event = std::decay_t<decltype(event)>;
                if constexpr (std::is_same_v<Event, zmq::VllmStoredEvent>) {
                    return HandleVllmStored(event, metadata);
                } else if constexpr (std::is_same_v<Event,
                                                    zmq::VllmRemovedEvent>) {
                    return HandleVllmRemoved(event, metadata);
                } else {
                    return HandleVllmCleared(metadata);
                }
            },
            *decoded.event);
        if (!error.empty()) {
            LOG(WARNING) << "Rejected vLLM event endpoint=" << service_.endpoint
                         << " publisher_kind="
                         << common::PublisherKindName(metadata.publisher_kind)
                         << " instance=" << service_.instance_id
                         << " dp_rank=" << service_.dp_rank
                         << " topic=" << metadata.topic
                         << " seq=" << metadata.sequence
                         << " event_index=" << index << " error=" << error;
        }
    }
    return "";
}

std::string KVEventHandler::HandleSglangBatch(
    const zmq::SglangEventBatch& batch, const zmq::MessageMetadata& metadata) {
    if (batch.data_parallel_rank.has_value() &&
        *batch.data_parallel_rank != service_.dp_rank) {
        return "batch data_parallel_rank conflicts with trusted registration";
    }
    SyncEngineContextLayout();
    if (local_is_hybrid_ && local_layout_.layout &&
        !local_layout_.layout->unavailable_reason.empty()) {
        return "";
    }
    for (size_t index = 0; index < batch.events.size(); ++index) {
        const auto& decoded = batch.events[index];
        if (!decoded.ok()) {
            LOG(WARNING) << "Rejected SGLang event endpoint="
                         << service_.endpoint << " event_index=" << index
                         << " error=" << decoded.error;
            continue;
        }
        std::string error = std::visit(
            [&](const auto& event) -> std::string {
                using Event = std::decay_t<decltype(event)>;
                if constexpr (std::is_same_v<Event, zmq::SglangStoredEvent>) {
                    return HandleSglangStored(event, metadata);
                } else if constexpr (std::is_same_v<Event,
                                                    zmq::SglangRemovedEvent>) {
                    return HandleSglangRemoved(event, metadata);
                } else {
                    return HandleSglangCleared(metadata);
                }
            },
            *decoded.event);
        if (!error.empty()) {
            LOG(WARNING) << "Rejected SGLang event endpoint="
                         << service_.endpoint << " event_index=" << index
                         << " error=" << error;
        }
    }
    return "";
}

std::string KVEventHandler::HandleSglangStored(
    const zmq::SglangStoredEvent& event, const zmq::MessageMetadata& metadata) {
    (void)metadata;
    if (local_is_hybrid_) return HandleGroupedSglangStored(event);
    if (event.block_size <= 0 || event.block_size > service_.block_size) {
        return "block_size must be in the range [1, " +
               std::to_string(service_.block_size) + "], got " +
               std::to_string(event.block_size);
    }
    if (event.lora_id.has_value()) {
        return "lora_id cannot be validated against trusted registration";
    }
    std::vector<prefixindex::ProjectedPrefix> prefixes;
    prefixes.reserve(event.block_hashes.size());
    for (uint64_t hash : event.block_hashes) {
        prefixes.push_back({.value = hash});
    }
    if (prefixes.empty()) {
        return "SGLang stored event has no block hashes";
    }

    prefixindex::StorageTier tier = prefixindex::StorageTier::kDevice;
    if (!IsSglangDeviceMedium(event.medium)) {
        const auto local_tier = SglangLocalTier(event.medium);
        if (!local_tier.has_value()) {
            return "unsupported SGLang storage medium: " +
                   OriginalMedium(event.medium);
        }
        tier = *local_tier;
    }

    std::string error = manager_->GetIndexer()->StoreEngine({
        .context = ContextFromService(service_),
        .prefixes = std::move(prefixes),
        .owner = EngineOwnerFromService(service_),
        .effective_block_size = service_.block_size,
        .cache_group = service_.cache_group,
        .tier = tier,
    });
    if (error == kGroupedMutationRequired) {
        SyncEngineContextLayout();
        if (local_is_hybrid_) {
            return HandleGroupedSglangStored(event);
        }
    }
    return error;
}

std::string KVEventHandler::HandleSglangRemoved(
    const zmq::SglangRemovedEvent& event,
    const zmq::MessageMetadata& metadata) {
    (void)metadata;
    if (local_is_hybrid_) return HandleGroupedSglangRemoved(event);
    std::vector<prefixindex::ProjectedPrefix> prefixes;
    prefixes.reserve(event.block_hashes.size());
    for (uint64_t hash : event.block_hashes) {
        prefixes.push_back({.value = hash});
    }
    if (prefixes.empty()) {
        return "";
    }
    prefixindex::StorageTier tier = prefixindex::StorageTier::kDevice;
    if (!IsSglangDeviceMedium(event.medium)) {
        const auto local_tier = SglangLocalTier(event.medium);
        if (!local_tier.has_value()) {
            return "unsupported SGLang storage medium: " +
                   OriginalMedium(event.medium);
        }
        tier = *local_tier;
    }
    std::string error = manager_->GetIndexer()->RemoveEngine({
        .context = ContextFromService(service_),
        .prefixes = std::move(prefixes),
        .owner = EngineOwnerFromService(service_),
        .effective_block_size = service_.block_size,
        .cache_group = service_.cache_group,
        .tier = tier,
    });
    if (error == kGroupedMutationRequired) {
        SyncEngineContextLayout();
        if (local_is_hybrid_) {
            return HandleGroupedSglangRemoved(event);
        }
    }
    return error;
}

std::string KVEventHandler::HandleSglangCleared(
    const zmq::MessageMetadata& metadata) {
    (void)metadata;
    return manager_->GetIndexer()->ClearEngine(
        {.context = ContextFromService(service_),
         .owner = EngineOwnerFromService(service_),
         .effective_block_size = service_.block_size,
         .cache_group = service_.cache_group,
         .tier = std::nullopt});
}

std::string KVEventHandler::HandleSglangMooncakeStored(
    const zmq::MooncakeStoredEvent& event,
    const zmq::MessageMetadata& metadata) {
    (void)metadata;
    const auto tier = SharedTier(event.fields.medium);
    if (!tier.has_value()) {
        return "";
    }
    if (event.fields.backend_id.empty() ||
        !event.object.object_key.has_value() ||
        event.object.object_key->empty()) {
        return "backend_id and object_key are required";
    }
    prefixindex::ContextKey context;
    if (std::string error = ValidateMooncakeContext(event.fields, &context);
        !error.empty()) {
        return error;
    }
    if (context.model_name != service_.model_name ||
        context.lora_name != service_.lora_name ||
        context.block_size != service_.block_size ||
        context.tenant_id != service_.tenant_id) {
        return "SGLang Mooncake event context conflicts with registration";
    }

    ParsedSglangObjectKey parsed;
    if (std::string error =
            ParseSglangObjectKey(*event.object.object_key, &parsed);
        !error.empty()) {
        return error;
    }
    if (event.object.connector_block_hash.has_value()) {
        ConnectorHash asserted_hash;
        if (std::string error = DecodeConnectorHash(
                *event.object.connector_block_hash, &asserted_hash);
            !error.empty()) {
            return error;
        }
        if (asserted_hash.normalized_hex != parsed.full_hash) {
            return "connector_block_hash conflicts with SGLang object_key";
        }
    }
    if (!event.object.seq_hashes.empty() &&
        (event.object.seq_hashes.size() != 1 ||
         event.object.seq_hashes.front() != parsed.prefix.value)) {
        return "seq_hashes conflicts with SGLang object_key";
    }

    const bool allow_create_unconfirmed =
        (context == ContextFromService(service_));
    bool is_hybrid = false;
    prefixindex::SourceLayout layout;
    uint64_t version = 0;
    if (std::string error = manager_->GetIndexer()->EnsureMooncakeContext(
            context, ProfileFromService(service_), service_.endpoint,
            &is_hybrid, &layout, &version, allow_create_unconfirmed);
        !error.empty()) {
        return "SGLang Mooncake profile binding rejected: " + error;
    }
    {
        std::lock_guard lock(bindings_mu_);
        all_touched_contexts_.insert(context);
    }

    auto store_sglang_hybrid = [&]() -> std::string {
        {
            std::lock_guard lock(bindings_mu_);
            PurgePoolBindingsForContextLocked(context);
            RecordHybridContextRouteLocked(context, "",
                                           parsed.namespace_prefix);
        }
        if (!layout.layout || !layout.layout->unavailable_reason.empty()) {
            return "";
        }
        return HandleGroupedMooncakeStoredForContext(context, layout, event);
    };

    if (is_hybrid) {
        return store_sglang_hybrid();
    }

    // Ordinary SGLang runtime suffix guard: non-ordinary L3 suffixes (e.g.,
    // _0_swa, _0_mamba, _0_temporal) without a verified /server_info layout
    // fail-close the context and purge ordinary pool bindings.
    if (!IsOrdinarySglangKvSuffix(parsed.component_suffix)) {
        bool probe_pending = false;
        uint64_t snap_ver = 0;
        bool snap_hybrid = false;
        prefixindex::SourceLayout snap_layout;
        std::shared_ptr<prefixindex::ContextState> state_ptr;
        if (manager_->GetIndexer()->GetContextLayoutSnapshot(
                context, &snap_ver, &snap_hybrid, &snap_layout, &state_ptr)) {
            if (snap_hybrid) {
                layout = std::move(snap_layout);
                return store_sglang_hybrid();
            }
            if (state_ptr) {
                std::shared_lock lock(state_ptr->mutex);
                probe_pending = state_ptr->sglang_probe_pending;
            }
        }
        if (probe_pending) {
            VLOG(1) << "Skipping non-ordinary SGLang L3 object while "
                       "/server_info probe is pending suffix="
                    << parsed.component_suffix;
            return "";
        }
        manager_->GetIndexer()->FailCloseContext(
            context, ProfileFromService(service_),
            "observed SGLang hybrid L3 suffix (" + parsed.component_suffix +
                ") without verified /server_info layout; configure "
                "engine_http_base_url");
        {
            std::lock_guard lock(bindings_mu_);
            PurgePoolBindingsForContextLocked(context);
            RecordHybridContextRouteLocked(context, "",
                                           parsed.namespace_prefix);
        }
        return "";
    }

    const prefixindex::SharedObjectOwner owner{
        .source_stream = service_.endpoint,
        .backend_id = event.fields.backend_id,
        .object_id = parsed.logical_key,
    };
    const PoolObjectKey key{service_.endpoint, event.fields.backend_id,
                            event.fields.tenant_id, parsed.logical_key, *tier};
    PoolObjectBinding binding{context,
                              parsed.prefix,
                              parsed.full_hash,
                              owner,
                              event.fields.tenant_id,
                              event.object.group_id.value_or(""),
                              {parsed.component_suffix}};
    {
        std::lock_guard lock(bindings_mu_);
        auto existing = pool_bindings_.find(key);
        if (existing != pool_bindings_.end() &&
            (existing->second.context != binding.context ||
             existing->second.prefix != binding.prefix ||
             existing->second.connector_block_hash !=
                 binding.connector_block_hash ||
             existing->second.owner != binding.owner ||
             existing->second.group_id != binding.group_id)) {
            return "conflicting active SGLang logical-hash binding";
        }
    }
    // Capacity eviction drops index entries but retains bindings. Refresh the
    // idempotent logical owner on every announcement to restore lost presence.
    std::string store_error = manager_->GetIndexer()->StoreShared(
        {.context = context,
         .prefixes = {parsed.prefix},
         .tier = *tier,
         .owner = owner,
         .effective_block_size = context.block_size,
         .cache_group = std::nullopt});
    if (store_error == kGroupedMutationRequired) {
        if (manager_->GetIndexer()->GetContextLayoutSnapshot(
                context, &version, &is_hybrid, &layout) &&
            is_hybrid) {
            return store_sglang_hybrid();
        }
    }
    if (!store_error.empty()) {
        return store_error;
    }
    {
        std::lock_guard lock(bindings_mu_);
        auto existing = pool_bindings_.find(key);
        if (existing == pool_bindings_.end()) {
            pool_bindings_.emplace(key, std::move(binding));
        } else {
            existing->second.physical_components.insert(
                parsed.component_suffix);
        }
    }
    return "";
}

std::string KVEventHandler::HandleSglangMooncakeRemoved(
    const zmq::MooncakeRemovedEvent& event,
    const zmq::MessageMetadata& metadata) {
    (void)metadata;
    if (event.fields.backend_id.empty() ||
        !event.object.object_key.has_value() ||
        event.object.object_key->empty()) {
        return "backend_id and object_key are required";
    }
    std::vector<prefixindex::StorageTier> tiers;
    if (event.fields.medium.has_value()) {
        const auto tier = SharedTier(event.fields.medium);
        if (!tier.has_value()) {
            return "";
        }
        tiers.push_back(*tier);
    } else {
        tiers = {prefixindex::StorageTier::kCpuShare,
                 prefixindex::StorageTier::kDisk};
    }
    ParsedSglangObjectKey parsed;
    if (std::string error =
            ParseSglangObjectKey(*event.object.object_key, &parsed);
        !error.empty()) {
        return error;
    }

    // Phase 1: check ordinary pool_bindings_ entries.
    bool removed_ordinary = false;
    bool saw_upgraded = false;
    for (const auto tier : tiers) {
        const PoolObjectKey key{service_.endpoint, event.fields.backend_id,
                                event.fields.tenant_id, parsed.logical_key,
                                tier};
        std::optional<prefixindex::SharedMutation> mutation;
        bool partial_component = false;
        prefixindex::ContextKey binding_context;
        {
            std::lock_guard lock(bindings_mu_);
            auto binding = pool_bindings_.find(key);
            if (binding == pool_bindings_.end()) {
                continue;
            }
            if (event.fields.model_name.has_value() &&
                *event.fields.model_name !=
                    binding->second.context.model_name) {
                return "model_name conflicts with stored SGLang object binding";
            }
            const bool lora_conflict =
                event.fields.lora_name.has_value()
                    ? (*event.fields.lora_name !=
                       binding->second.context.lora_name)
                    : (event.fields.model_name.has_value() &&
                       !binding->second.context.lora_name.empty());
            if (lora_conflict ||
                (event.fields.block_size.has_value() &&
                 *event.fields.block_size !=
                     binding->second.context.block_size)) {
                return "event context conflicts with stored SGLang object "
                       "binding";
            }
            if (event.object.group_id.has_value() &&
                *event.object.group_id != binding->second.group_id) {
                return "group_id conflicts with stored SGLang object binding";
            }
            if (!event.object.seq_hashes.empty() &&
                (event.object.seq_hashes.size() != 1 ||
                 event.object.seq_hashes.front() !=
                     binding->second.prefix.value)) {
                return "seq_hashes conflicts with stored SGLang object binding";
            }
            if (event.object.connector_block_hash.has_value()) {
                ConnectorHash asserted_hash;
                if (std::string error = DecodeConnectorHash(
                        *event.object.connector_block_hash, &asserted_hash);
                    !error.empty()) {
                    return error;
                }
                if (asserted_hash.normalized_hex !=
                    binding->second.connector_block_hash) {
                    return "connector_block_hash conflicts with stored SGLang "
                           "object binding";
                }
            }
            auto component = binding->second.physical_components.find(
                parsed.component_suffix);
            if (component == binding->second.physical_components.end()) {
                continue;
            }
            binding_context = binding->second.context;
            if (binding->second.physical_components.size() > 1) {
                partial_component = true;
            } else {
                mutation = prefixindex::SharedMutation{
                    .context = binding->second.context,
                    .prefixes = {binding->second.prefix},
                    .tier = tier,
                    .owner = binding->second.owner,
                    .effective_block_size = binding->second.context.block_size,
                    .cache_group = std::nullopt};
            }
        }

        if (partial_component) {
            // Check whether the context upgraded to Hybrid while multiple
            // components were tracked in pool_bindings_. If so, purge stale
            // ordinary bindings and fall through to Phase 2 (RemoveGrouped) so
            // migrated L3 parts are not left as ghost hits.
            uint64_t snap_ver = 0;
            bool snap_hybrid = false;
            prefixindex::SourceLayout snap_layout;
            if (manager_->GetIndexer()->GetContextLayoutSnapshot(
                    binding_context, &snap_ver, &snap_hybrid, &snap_layout) &&
                snap_hybrid) {
                std::lock_guard lock(bindings_mu_);
                PurgePoolBindingsForContextLocked(binding_context);
                RecordHybridContextRouteLocked(binding_context, "",
                                               parsed.namespace_prefix);
                saw_upgraded = true;
            } else {
                std::lock_guard lock(bindings_mu_);
                if (auto binding = pool_bindings_.find(key);
                    binding != pool_bindings_.end()) {
                    binding->second.physical_components.erase(
                        parsed.component_suffix);
                }
                removed_ordinary = true;
            }
            continue;
        }

        if (mutation.has_value()) {
            const std::string err =
                manager_->GetIndexer()->RemoveShared(*mutation);
            if (err == kGroupedMutationRequired) {
                std::lock_guard lock(bindings_mu_);
                PurgePoolBindingsForContextLocked(binding_context);
                RecordHybridContextRouteLocked(binding_context, "",
                                               parsed.namespace_prefix);
                saw_upgraded = true;
            } else if (!err.empty()) {
                return err;
            } else {
                std::lock_guard lock(bindings_mu_);
                pool_bindings_.erase(key);
                removed_ordinary = true;
            }
        }
    }
    if (removed_ordinary && !saw_upgraded) {
        return "";
    }

    // Phase 2: route to any matching Hybrid SGLang context (handles both full
    // and minimal MooncakeRemovedEvent without model_name/block_size/medium).
    std::unordered_set<prefixindex::ContextKey> candidates;
    if (event.fields.model_name.has_value() &&
        !event.fields.model_name->empty() &&
        event.fields.block_size.has_value() && *event.fields.block_size > 0) {
        candidates.insert(MooncakeContext(event.fields));
    } else {
        std::lock_guard lock(bindings_mu_);
        auto add_route = [&](const std::string& key_token) {
            auto it =
                hybrid_remove_routes_.find({event.fields.tenant_id, key_token});
            if (it == hybrid_remove_routes_.end()) return;
            for (const auto& ctx : it->second) {
                if (MatchesOptionalEventContext(ctx, event.fields)) {
                    candidates.insert(ctx);
                }
            }
        };
        if (!parsed.namespace_prefix.empty()) {
            add_route(parsed.namespace_prefix);
        }
        if (candidates.empty()) {
            add_route("");
        }
        if (candidates.empty()) {
            for (const auto& ctx : touched_hybrid_contexts_) {
                if (MatchesOptionalEventContext(ctx, event.fields)) {
                    candidates.insert(ctx);
                }
            }
        }
        const auto default_ctx = ContextFromService(service_);
        if (MatchesOptionalEventContext(default_ctx, event.fields)) {
            candidates.insert(default_ctx);
        }
    }

    for (const auto& ctx : candidates) {
        uint64_t ver = 0;
        bool is_hybrid = false;
        prefixindex::SourceLayout layout;
        if (!manager_->GetIndexer()->GetContextLayoutSnapshot(
                ctx, &ver, &is_hybrid, &layout) ||
            !is_hybrid || !layout.layout ||
            !layout.layout->unavailable_reason.empty()) {
            continue;
        }
        const std::string err =
            HandleGroupedMooncakeRemovedForContext(ctx, layout, event);
        if (!err.empty() &&
            err != "object key does not match the deployment layout" &&
            err != "object context conflicts with registered layout") {
            return err;
        }
    }
    return "";
}

std::string KVEventHandler::HandleMooncakeBatch(
    const zmq::MooncakeEventBatch& batch,
    const zmq::MessageMetadata& metadata) {
    for (size_t index = 0; index < batch.events.size(); ++index) {
        const auto& decoded = batch.events[index];
        if (!decoded.ok()) {
            LOG(WARNING) << "Rejected Mooncake event endpoint="
                         << service_.endpoint << " publisher_kind="
                         << common::PublisherKindName(metadata.publisher_kind)
                         << " instance=" << service_.instance_id << " batch_dp="
                         << (batch.data_parallel_rank.has_value()
                                 ? std::to_string(*batch.data_parallel_rank)
                                 : "nil")
                         << " topic=" << metadata.topic
                         << " seq=" << metadata.sequence
                         << " event_index=" << index
                         << " error=" << decoded.error;
            continue;
        }
        std::string error = std::visit(
            [&](const auto& event) -> std::string {
                using Event = std::decay_t<decltype(event)>;
                if constexpr (std::is_same_v<Event, zmq::MooncakeStoredEvent>) {
                    return HandleMooncakeStored(event, metadata);
                } else if constexpr (std::is_same_v<
                                         Event, zmq::MooncakeRemovedEvent>) {
                    return HandleMooncakeRemoved(event, metadata);
                } else {
                    return HandleMooncakeCleared(event, metadata);
                }
            },
            *decoded.event);
        if (!error.empty()) {
            const int64_t event_dp = std::visit(
                [](const auto& event) {
                    return event.fields.data_parallel_rank;
                },
                *decoded.event);
            LOG(WARNING) << "Rejected Mooncake event endpoint="
                         << service_.endpoint << " publisher_kind="
                         << common::PublisherKindName(metadata.publisher_kind)
                         << " instance=" << service_.instance_id
                         << " topic=" << metadata.topic
                         << " seq=" << metadata.sequence
                         << " event_dp=" << event_dp << " event_index=" << index
                         << " error=" << error;
        }
    }
    return "";
}

std::string KVEventHandler::HandleVllmStored(
    const zmq::VllmStoredEvent& event, const zmq::MessageMetadata& metadata) {
    if (local_is_hybrid_) return HandleGroupedVllmStored(event);
    if (std::string error =
            prefixindex::ValidateVllmStoredAssertions(event, service_);
        !error.empty()) {
        return error;
    }
    const auto tier = VllmTier(event.medium);
    if (!tier.has_value()) {
        VLOG(1) << "Ignoring vLLM unsupported-medium event endpoint="
                << service_.endpoint << " publisher_kind="
                << common::PublisherKindName(metadata.publisher_kind)
                << " instance=" << service_.instance_id
                << " dp_rank=" << service_.dp_rank
                << " event_type=BlockStored medium="
                << OriginalMedium(event.medium)
                << " hash_count=" << HashCount(event)
                << " topic=" << metadata.topic << " seq=" << metadata.sequence;
        return "";
    }
    std::vector<prefixindex::ProjectedPrefix> prefixes;
    if (std::string error =
            NormalizeExternalHashes(event.block_hashes, &prefixes);
        !error.empty()) {
        return error;
    }
    std::string error = manager_->GetIndexer()->StoreEngine({
        .context = ContextFromService(service_),
        .prefixes = std::move(prefixes),
        .owner = EngineOwnerFromService(service_),
        .effective_block_size = service_.block_size,
        .cache_group = service_.cache_group,
        .tier = *tier,
        .hash_lookahead_tokens = event.hash_lookahead_tokens,
    });
    if (error == kGroupedMutationRequired) {
        // Another engine or Store stream upgraded this context concurrently.
        SyncEngineContextLayout();
        if (local_is_hybrid_) {
            if (local_layout_.layout &&
                !local_layout_.layout->unavailable_reason.empty()) {
                return "";
            }
            if (local_layout_.dynamic_groups_allowed) {
                ObserveSingleVllmStored(event);
                if (local_layout_.layout &&
                    !local_layout_.layout->unavailable_reason.empty()) {
                    return "";
                }
            }
            return HandleGroupedVllmStored(event);
        }
    }
    return error;
}

std::string KVEventHandler::HandleVllmRemoved(
    const zmq::VllmRemovedEvent& event, const zmq::MessageMetadata& metadata) {
    if (local_is_hybrid_) return HandleGroupedVllmRemoved(event);
    // BlockRemoved for group_idx != 0 in Ordinary mode is a safe no-op and
    // must never trigger dynamic group creation.
    if (event.group_idx.has_value() && *event.group_idx != 0) {
        return "";
    }
    const auto tier = VllmTier(event.medium);
    if (!tier.has_value()) {
        VLOG(1) << "Ignoring vLLM unsupported-medium event endpoint="
                << service_.endpoint << " publisher_kind="
                << common::PublisherKindName(metadata.publisher_kind)
                << " instance=" << service_.instance_id
                << " dp_rank=" << service_.dp_rank
                << " event_type=BlockRemoved medium="
                << OriginalMedium(event.medium)
                << " hash_count=" << HashCount(event)
                << " topic=" << metadata.topic << " seq=" << metadata.sequence;
        return "";
    }
    std::vector<prefixindex::ProjectedPrefix> prefixes;
    if (std::string error =
            NormalizeExternalHashes(event.block_hashes, &prefixes);
        !error.empty()) {
        return error;
    }
    std::string error = manager_->GetIndexer()->RemoveEngine({
        .context = ContextFromService(service_),
        .prefixes = std::move(prefixes),
        .owner = EngineOwnerFromService(service_),
        .effective_block_size = service_.block_size,
        .cache_group = service_.cache_group,
        .tier = *tier,
    });
    if (error == kGroupedMutationRequired) {
        SyncEngineContextLayout();
        if (local_is_hybrid_) {
            return HandleGroupedVllmRemoved(event);
        }
    }
    return error;
}

std::string KVEventHandler::HandleVllmCleared(
    const zmq::MessageMetadata& metadata) {
    VLOG(1) << "Clearing vLLM engine owner endpoint=" << service_.endpoint
            << " publisher_kind="
            << common::PublisherKindName(metadata.publisher_kind)
            << " instance=" << service_.instance_id
            << " dp_rank=" << service_.dp_rank << " topic=" << metadata.topic
            << " seq=" << metadata.sequence;
    return manager_->GetIndexer()->ClearEngine({
        .context = ContextFromService(service_),
        .owner = EngineOwnerFromService(service_),
        .effective_block_size = service_.block_size,
        .cache_group = service_.cache_group,
        .tier = std::nullopt,
    });
}

std::string KVEventHandler::HandleMooncakeStored(
    const zmq::MooncakeStoredEvent& event,
    const zmq::MessageMetadata& metadata) {
    if (explicit_layout_) {
        return HandleGroupedMooncakeStored(event);
    }
    if (service_.hash_profile.strategy == "sglang" ||
        service_.hash_profile.strategy == "sglang_bigram") {
        return HandleSglangMooncakeStored(event, metadata);
    }
    if (service_.hash_profile.strategy != "vllm_v1") {
        return "unsupported Mooncake object-key strategy";
    }
    const auto tier = SharedTier(event.fields.medium);
    if (!tier.has_value()) {
        LOG(WARNING) << "Ignoring Mooncake unsupported-medium event endpoint="
                     << service_.endpoint << " publisher_kind="
                     << common::PublisherKindName(metadata.publisher_kind)
                     << " instance=" << service_.instance_id
                     << " event_type=stored medium="
                     << OriginalMedium(event.fields.medium)
                     << " seq_hash_count=" << event.object.seq_hashes.size()
                     << " backend=" << event.fields.backend_id
                     << " event_dp=" << event.fields.data_parallel_rank
                     << " topic=" << metadata.topic
                     << " seq=" << metadata.sequence;
        return "";
    }
    if (event.fields.backend_id.empty()) {
        return "backend_id is required";
    }
    if (!event.object.object_key.has_value() ||
        event.object.object_key->empty()) {
        return "object_key is required";
    }

    prefixindex::ContextKey context;
    if (std::string error = ValidateMooncakeContext(event.fields, &context);
        !error.empty()) {
        return error;
    }

    std::optional<int64_t> field_group_id;
    if (std::string error =
            ParseNonNegativeGroupId(event.object.group_id, &field_group_id);
        !error.empty()) {
        return error;
    }

    // ParseVllmObjectKey is mandatory when connector_block_hash is absent, and
    // opportunistic when connector_block_hash is present (cross-checking
    // structured keys while falling back to DecodeConnectorHash for opaque
    // object keys).
    ParsedVllmObjectKey parsed;
    const std::string parse_error =
        ParseVllmObjectKey(*event.object.object_key, &parsed);
    const bool key_parsed = parse_error.empty();

    ConnectorHash hash;
    if (event.object.connector_block_hash.has_value()) {
        if (std::string error =
                DecodeConnectorHash(*event.object.connector_block_hash, &hash);
            !error.empty()) {
            return error;
        }
        if (key_parsed) {
            if (parsed.cache_role.has_value() && *parsed.cache_role != "kv") {
                return "";
            }
            if (hash.normalized_hex != parsed.full_hash) {
                return "connector_block_hash conflicts with vLLM object_key";
            }
        }
    } else {
        if (!key_parsed) {
            return "connector_block_hash is absent and object_key parsing " +
                   parse_error;
        }
        if (parsed.cache_role.has_value() && *parsed.cache_role != "kv") {
            return "";
        }
        hash.prefix = parsed.prefix;
        hash.normalized_hex = parsed.full_hash;
    }

    if (key_parsed && parsed.block_tokens.has_value() &&
        (*parsed.block_tokens <= 0 ||
         *parsed.block_tokens > prefixindex::kMaxBlockTokens ||
         *parsed.block_tokens % context.block_size != 0)) {
        return "object_key block_tokens conflicts with context block_size";
    }
    if (key_parsed && parsed.group_id.has_value() &&
        field_group_id.has_value() && *field_group_id != *parsed.group_id) {
        return "object group_id conflicts with object_key group";
    }
    if (std::string error =
            ValidateSeqHashes(event.object.seq_hashes, hash.prefix);
        !error.empty()) {
        return error;
    }

    const std::optional<int64_t> effective_group_id =
        field_group_id.has_value()
            ? field_group_id
            : (key_parsed ? parsed.group_id : std::nullopt);
    const bool is_hybrid_v1_key =
        key_parsed && parsed.format == VllmKeyFormat::kMooncakeHybridV1;
    const std::optional<std::string> schema_digest =
        key_parsed ? parsed.hybrid_schema_digest : std::nullopt;
    const std::optional<int64_t> key_block_tokens =
        key_parsed ? parsed.block_tokens : std::nullopt;

    const bool allow_create_unconfirmed =
        (context == ContextFromService(service_));
    bool is_hybrid = false;
    prefixindex::SourceLayout layout;
    uint64_t version = 0;
    if (std::string error = manager_->GetIndexer()->EnsureMooncakeContext(
            context, ProfileFromService(service_), service_.endpoint,
            &is_hybrid, &layout, &version, allow_create_unconfirmed);
        !error.empty()) {
        return "Mooncake profile binding rejected: " + error;
    }
    {
        std::lock_guard lock(bindings_mu_);
        all_touched_contexts_.insert(context);
    }

    auto store_vllm_hybrid = [&]() -> std::string {
        if (!effective_group_id.has_value()) {
            return "hybrid Mooncake event requires explicit group_id";
        }
        if (std::string error =
                manager_->GetIndexer()->EnsureProvisionalStoreGroup(
                    context, ProfileFromService(service_), service_.endpoint,
                    *effective_group_id, schema_digest, key_block_tokens,
                    &layout, &version, ExtractStoreGroupId,
                    allow_create_unconfirmed);
            !error.empty()) {
            return error;
        }
        {
            std::lock_guard lock(bindings_mu_);
            PurgePoolBindingsForContextLocked(context);
            RecordHybridContextRouteLocked(
                context, key_parsed ? parsed.physical_model : "",
                key_parsed ? parsed.namespace_prefix : "");
        }
        if (!layout.layout || !layout.layout->unavailable_reason.empty()) {
            return "";
        }
        if (!layout.objects.empty()) {
            return HandleGroupedMooncakeStoredForContext(context, layout,
                                                         event);
        }
        const auto group_it = layout.groups.find(*effective_group_id);
        if (group_it == layout.groups.end()) {
            return "event group is not present in the layout mapping";
        }
        prefixindex::GroupMutation mutation{
            .context = context,
            .prefixes = {hash.prefix},
            .group = group_it->second,
            .part = 0,
            .tier = *tier,
            .owner =
                prefixindex::SharedObjectOwner{
                    .source_stream = service_.endpoint,
                    .backend_id = event.fields.backend_id,
                    .object_id = *event.object.object_key,
                },
            .storage_domain = layout.storage_domain.empty()
                                  ? "context-default"
                                  : layout.storage_domain,
            .replica = "default",
            .hash_domain = layout.hash_domain,
        };
        return manager_->GetIndexer()->StoreGrouped(mutation);
    };

    const bool needs_hybrid =
        is_hybrid || is_hybrid_v1_key ||
        (effective_group_id.has_value() && *effective_group_id != 0);
    if (needs_hybrid) {
        return store_vllm_hybrid();
    }

    const prefixindex::SharedObjectOwner owner{
        .source_stream = service_.endpoint,
        .backend_id = event.fields.backend_id,
        .object_id = *event.object.object_key,
    };
    const PoolObjectKey key{
        .source_endpoint = service_.endpoint,
        .backend_id = event.fields.backend_id,
        .tenant_id = event.fields.tenant_id,
        .object_key = *event.object.object_key,
        .tier = *tier,
    };
    const PoolObjectBinding binding{
        .context = context,
        .prefix = hash.prefix,
        .connector_block_hash = hash.normalized_hex,
        .owner = owner,
        .tenant_id = event.fields.tenant_id,
        .group_id = event.object.group_id.value_or(""),
    };

    {
        std::lock_guard lock(bindings_mu_);
        auto existing = pool_bindings_.find(key);
        if (existing != pool_bindings_.end() &&
            (existing->second.context != binding.context ||
             existing->second.prefix != binding.prefix ||
             existing->second.connector_block_hash !=
                 binding.connector_block_hash ||
             existing->second.owner != binding.owner ||
             existing->second.tenant_id != binding.tenant_id)) {
            return "conflicting active binding for Mooncake object/tier";
        }
    }

    prefixindex::SharedMutation mutation{
        .context = context,
        .prefixes = {hash.prefix},
        .tier = *tier,
        .owner = owner,
        .effective_block_size = context.block_size,
        .cache_group = std::nullopt,
    };
    std::string store_error = manager_->GetIndexer()->StoreShared(mutation);
    if (store_error == kGroupedMutationRequired) {
        return store_vllm_hybrid();
    }
    if (!store_error.empty()) {
        return store_error;
    }
    {
        std::lock_guard lock(bindings_mu_);
        pool_bindings_.try_emplace(key, binding);
    }
    return "";
}

std::string KVEventHandler::HandleMooncakeRemoved(
    const zmq::MooncakeRemovedEvent& event,
    const zmq::MessageMetadata& metadata) {
    if (explicit_layout_) return HandleGroupedMooncakeRemoved(event);
    if (service_.hash_profile.strategy == "sglang" ||
        service_.hash_profile.strategy == "sglang_bigram") {
        return HandleSglangMooncakeRemoved(event, metadata);
    }
    if (service_.hash_profile.strategy != "vllm_v1") {
        return "unsupported Mooncake object-key strategy";
    }
    if (event.fields.backend_id.empty()) {
        return "backend_id is required";
    }
    if (!event.object.object_key.has_value() ||
        event.object.object_key->empty()) {
        return "object_key is required";
    }
    std::vector<prefixindex::StorageTier> tiers;
    if (event.fields.medium.has_value()) {
        const auto tier = SharedTier(event.fields.medium);
        if (!tier.has_value()) {
            LOG(WARNING)
                << "Ignoring Mooncake unsupported-medium event endpoint="
                << service_.endpoint << " publisher_kind="
                << common::PublisherKindName(metadata.publisher_kind)
                << " instance=" << service_.instance_id
                << " event_type=removed medium="
                << OriginalMedium(event.fields.medium)
                << " seq_hash_count=" << event.object.seq_hashes.size()
                << " backend=" << event.fields.backend_id
                << " event_dp=" << event.fields.data_parallel_rank
                << " topic=" << metadata.topic << " seq=" << metadata.sequence;
            return "";
        }
        tiers.push_back(*tier);
    } else {
        // Minimal MooncakeRemovedEvent omits medium: idempotently remove from
        // both shared tiers.
        tiers = {prefixindex::StorageTier::kCpuShare,
                 prefixindex::StorageTier::kDisk};
    }

    std::optional<int64_t> field_group_id;
    if (std::string error =
            ParseNonNegativeGroupId(event.object.group_id, &field_group_id);
        !error.empty()) {
        return error;
    }

    ParsedVllmObjectKey parsed;
    const std::string parse_error =
        ParseVllmObjectKey(*event.object.object_key, &parsed);
    const bool key_parsed = parse_error.empty();
    if (key_parsed && parsed.cache_role.has_value() &&
        *parsed.cache_role != "kv") {
        return "";
    }

    // Phase 1: remove any ordinary pool_bindings_ entries.
    bool removed_ordinary = false;
    bool saw_upgraded = false;
    for (const auto tier : tiers) {
        const PoolObjectKey key{
            .source_endpoint = service_.endpoint,
            .backend_id = event.fields.backend_id,
            .tenant_id = event.fields.tenant_id,
            .object_key = *event.object.object_key,
            .tier = tier,
        };
        std::optional<prefixindex::SharedMutation> mutation;
        prefixindex::ContextKey binding_context;
        {
            std::lock_guard lock(bindings_mu_);
            auto binding = pool_bindings_.find(key);
            if (binding == pool_bindings_.end()) {
                continue;
            }
            if (event.fields.tenant_id != binding->second.tenant_id) {
                return "tenant_id conflicts with stored object binding";
            }
            if (event.fields.model_name.has_value() &&
                *event.fields.model_name !=
                    binding->second.context.model_name) {
                return "model_name conflicts with stored object binding";
            }
            const bool lora_conflict =
                event.fields.lora_name.has_value()
                    ? (*event.fields.lora_name !=
                       binding->second.context.lora_name)
                    : (event.fields.model_name.has_value() &&
                       !binding->second.context.lora_name.empty());
            if (lora_conflict) {
                return "lora_name conflicts with stored object binding";
            }
            if (event.fields.block_size.has_value() &&
                *event.fields.block_size !=
                    binding->second.context.block_size) {
                return "block_size conflicts with stored object binding";
            }
            if (event.object.connector_block_hash.has_value()) {
                ConnectorHash asserted_hash;
                if (std::string error = DecodeConnectorHash(
                        *event.object.connector_block_hash, &asserted_hash);
                    !error.empty()) {
                    return error;
                }
                if (asserted_hash.normalized_hex !=
                        binding->second.connector_block_hash ||
                    asserted_hash.prefix != binding->second.prefix) {
                    return "connector_block_hash conflicts with stored object "
                           "binding";
                }
            }
            if (!event.object.seq_hashes.empty() &&
                (event.object.seq_hashes.size() != 1 ||
                 event.object.seq_hashes.front() !=
                     binding->second.prefix.value)) {
                return "seq_hashes conflicts with stored object binding";
            }
            binding_context = binding->second.context;
            mutation = prefixindex::SharedMutation{
                .context = binding->second.context,
                .prefixes = {binding->second.prefix},
                .tier = tier,
                .owner = binding->second.owner,
                .effective_block_size = binding->second.context.block_size,
                .cache_group = std::nullopt,
            };
        }

        if (mutation.has_value()) {
            const std::string err =
                manager_->GetIndexer()->RemoveShared(*mutation);
            if (err == kGroupedMutationRequired) {
                std::lock_guard lock(bindings_mu_);
                PurgePoolBindingsForContextLocked(binding_context);
                RecordHybridContextRouteLocked(
                    binding_context, key_parsed ? parsed.physical_model : "",
                    key_parsed ? parsed.namespace_prefix : "");
                saw_upgraded = true;
            } else if (!err.empty()) {
                return err;
            } else {
                std::lock_guard lock(bindings_mu_);
                pool_bindings_.erase(key);
                removed_ordinary = true;
            }
        }
    }
    if (removed_ordinary && !saw_upgraded) {
        return "";
    }

    // Phase 2: O(contexts) reverse routing for Hybrid contexts (supports both
    // full and minimal MooncakeRemovedEvent).
    std::unordered_set<prefixindex::ContextKey> candidates;
    if (event.fields.model_name.has_value() &&
        !event.fields.model_name->empty() &&
        event.fields.block_size.has_value() && *event.fields.block_size > 0) {
        candidates.insert(MooncakeContext(event.fields));
    } else {
        std::lock_guard lock(bindings_mu_);
        auto add_route = [&](const std::string& key_token) {
            auto it =
                hybrid_remove_routes_.find({event.fields.tenant_id, key_token});
            if (it == hybrid_remove_routes_.end()) return;
            for (const auto& ctx : it->second) {
                if (MatchesOptionalEventContext(ctx, event.fields)) {
                    candidates.insert(ctx);
                }
            }
        };
        if (key_parsed && !parsed.physical_model.empty()) {
            add_route(parsed.physical_model);
        }
        if (candidates.empty() && key_parsed &&
            !parsed.namespace_prefix.empty()) {
            add_route(parsed.namespace_prefix);
        }
        if (candidates.empty()) {
            add_route("");
        }
        if (candidates.empty()) {
            for (const auto& ctx : touched_hybrid_contexts_) {
                if (MatchesOptionalEventContext(ctx, event.fields)) {
                    candidates.insert(ctx);
                }
            }
        }
        const auto default_ctx = ContextFromService(service_);
        if (MatchesOptionalEventContext(default_ctx, event.fields)) {
            candidates.insert(default_ctx);
        }
    }

    std::vector<std::pair<prefixindex::ContextKey, prefixindex::SourceLayout>>
        hybrid_targets;
    for (const auto& ctx : candidates) {
        uint64_t ver = 0;
        bool is_hybrid = false;
        prefixindex::SourceLayout layout;
        if (manager_->GetIndexer()->GetContextLayoutSnapshot(
                ctx, &ver, &is_hybrid, &layout) &&
            is_hybrid && layout.layout &&
            layout.layout->unavailable_reason.empty()) {
            hybrid_targets.emplace_back(ctx, std::move(layout));
        }
    }
    if (hybrid_targets.empty()) {
        return "";
    }

    if (key_parsed && parsed.group_id.has_value() &&
        field_group_id.has_value() && *field_group_id != *parsed.group_id) {
        return "object group_id conflicts with object_key group";
    }
    const std::optional<int64_t> effective_group_id =
        field_group_id.has_value()
            ? field_group_id
            : (key_parsed ? parsed.group_id : std::nullopt);

    std::optional<ConnectorHash> hash;
    if (event.object.connector_block_hash.has_value()) {
        ConnectorHash decoded;
        if (std::string error = DecodeConnectorHash(
                *event.object.connector_block_hash, &decoded);
            !error.empty()) {
            return error;
        }
        if (key_parsed && decoded.normalized_hex != parsed.full_hash) {
            return "connector_block_hash conflicts with vLLM object_key";
        }
        hash = std::move(decoded);
    } else if (key_parsed) {
        hash = ConnectorHash{.prefix = parsed.prefix,
                             .normalized_hex = parsed.full_hash};
    }
    if (hash.has_value()) {
        if (std::string error =
                ValidateSeqHashes(event.object.seq_hashes, hash->prefix);
            !error.empty()) {
            return error;
        }
    }

    for (const auto& [ctx, layout] : hybrid_targets) {
        if (!layout.objects.empty()) {
            const std::string err =
                HandleGroupedMooncakeRemovedForContext(ctx, layout, event);
            if (!err.empty() &&
                err != "object key does not match the deployment layout" &&
                err != "object context conflicts with registered layout") {
                return err;
            }
            continue;
        }
        if (!hash.has_value()) {
            return "connector_block_hash is absent and object_key parsing " +
                   parse_error;
        }
        const std::string storage_domain = layout.storage_domain.empty()
                                               ? "context-default"
                                               : layout.storage_domain;
        auto remove_slot = [&](size_t slot) -> std::string {
            prefixindex::GroupMutation mutation{
                .context = ctx,
                .prefixes = {hash->prefix},
                .group = slot,
                .part = 0,
                .owner =
                    prefixindex::SharedObjectOwner{
                        .source_stream = service_.endpoint,
                        .backend_id = event.fields.backend_id,
                        .object_id = *event.object.object_key,
                    },
                .storage_domain = storage_domain,
                .replica = "default",
                .hash_domain = layout.hash_domain,
            };
            for (const auto tier : tiers) {
                mutation.tier = tier;
                const std::string err =
                    manager_->GetIndexer()->RemoveGrouped(mutation);
                if (!err.empty() &&
                    err != "special-KV context is not registered") {
                    return err;
                }
            }
            return "";
        };

        if (effective_group_id.has_value()) {
            const auto group_it = layout.groups.find(*effective_group_id);
            if (group_it == layout.groups.end()) {
                continue;
            }
            if (std::string err = remove_slot(group_it->second); !err.empty()) {
                return err;
            }
        } else {
            for (const auto& [unused_gid, slot] : layout.groups) {
                (void)unused_gid;
                if (std::string err = remove_slot(slot); !err.empty()) {
                    return err;
                }
            }
        }
    }
    return "";
}

std::string KVEventHandler::HandleMooncakeCleared(
    const zmq::MooncakeClearedEvent& event,
    const zmq::MessageMetadata& metadata) {
    if (event.fields.backend_id.empty()) {
        return "backend_id is required";
    }
    if (event.fields.tenant_id.empty()) {
        return "tenant_id is required";
    }
    VLOG(1) << "Clearing Mooncake bindings endpoint=" << service_.endpoint
            << " publisher_kind="
            << common::PublisherKindName(metadata.publisher_kind)
            << " backend=" << event.fields.backend_id
            << " tenant=" << event.fields.tenant_id
            << " topic=" << metadata.topic << " seq=" << metadata.sequence;
    return ClearMooncakeBindings(event.fields.backend_id,
                                 event.fields.tenant_id);
}

std::string KVEventHandler::ClearMooncakeBindings(
    const std::optional<std::string>& backend_id,
    const std::optional<std::string>& tenant_id) {
    const bool full_invalidate = !backend_id.has_value() && !tenant_id.has_value();
    if (explicit_layout_) {
        if (tenant_id && *tenant_id != service_.tenant_id) {
            return "clear tenant conflicts with registration";
        }
        std::string err = manager_->GetIndexer()->ClearGroupedSource(
            ContextFromService(service_), service_.endpoint, backend_id);
        if (err.empty() && full_invalidate) {
            manager_->GetIndexer()->UnregisterMooncakeStream(
                ContextFromService(service_), service_.endpoint);
        }
        return err;
    }

    std::vector<std::pair<PoolObjectKey, PoolObjectBinding>> ordinary_entries;
    std::unordered_set<prefixindex::ContextKey> hybrid_contexts;
    std::unordered_set<prefixindex::ContextKey> unregister_contexts;
    {
        std::lock_guard lock(bindings_mu_);
        for (const auto& [key, binding] : pool_bindings_) {
            if ((backend_id.has_value() && key.backend_id != *backend_id) ||
                (tenant_id.has_value() && binding.tenant_id != *tenant_id)) {
                continue;
            }
            ordinary_entries.emplace_back(key, binding);
        }
        for (const auto& ctx : touched_hybrid_contexts_) {
            if (!tenant_id.has_value() || ctx.tenant_id == *tenant_id) {
                hybrid_contexts.insert(ctx);
            }
        }
        if (full_invalidate) {
            unregister_contexts = all_touched_contexts_;
            for (const auto& ctx : touched_hybrid_contexts_) {
                unregister_contexts.insert(ctx);
            }
            unregister_contexts.insert(ContextFromService(service_));
        }
    }

    std::vector<PoolObjectKey> erased_keys;
    erased_keys.reserve(ordinary_entries.size());
    for (const auto& [key, binding] : ordinary_entries) {
        prefixindex::SharedMutation mutation{
            .context = binding.context,
            .prefixes = {binding.prefix},
            .tier = key.tier,
            .owner = binding.owner,
            .effective_block_size = binding.context.block_size,
            .cache_group = std::nullopt,
        };
        const std::string err = manager_->GetIndexer()->RemoveShared(mutation);
        if (err == kGroupedMutationRequired) {
            erased_keys.push_back(key);
            hybrid_contexts.insert(binding.context);
        } else if (!err.empty()) {
            if (!erased_keys.empty()) {
                std::lock_guard lock(bindings_mu_);
                for (const auto& done_key : erased_keys) {
                    pool_bindings_.erase(done_key);
                }
            }
            return err;
        } else {
            erased_keys.push_back(key);
        }
    }

    if (!erased_keys.empty()) {
        std::lock_guard lock(bindings_mu_);
        for (const auto& done_key : erased_keys) {
            pool_bindings_.erase(done_key);
        }
    }

    for (const auto& ctx : hybrid_contexts) {
        const std::string err = manager_->GetIndexer()->ClearGroupedSource(
            ctx, service_.endpoint, backend_id);
        if (!err.empty() && err != "special-KV context is not registered") {
            return err;
        }
    }

    if (full_invalidate) {
        for (const auto& ctx : unregister_contexts) {
            manager_->GetIndexer()->UnregisterMooncakeStream(ctx,
                                                             service_.endpoint);
        }
        std::lock_guard lock(bindings_mu_);
        touched_hybrid_contexts_.clear();
        hybrid_remove_routes_.clear();
        all_touched_contexts_.clear();
    }
    return "";
}

std::string KVEventHandler::InvalidateEndpoint() {
    MarkUnavailable();
    if (service_.publisher_kind == common::PublisherKind::kVllm ||
        service_.publisher_kind == common::PublisherKind::kSglang) {
        return manager_->GetIndexer()->ClearEngine({
            .context = ContextFromService(service_),
            .owner = EngineOwnerFromService(service_),
            .effective_block_size = service_.block_size,
            .cache_group = service_.cache_group,
            .tier = std::nullopt,
        });
    }
    return ClearMooncakeBindings(std::nullopt, std::nullopt);
}

}  // namespace mooncake::conductor::kvevent
