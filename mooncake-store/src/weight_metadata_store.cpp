#include "weight_metadata_store.h"
#include "tenant_id.h"

#include <algorithm>
#include <charconv>
#include <limits>
#include <memory>
#include <sstream>
#include <set>
#include <string_view>
#include <unordered_set>

#include <openssl/evp.h>

namespace mooncake {
namespace {

constexpr uint32_t kMaxListLimit = 1000;
constexpr uint64_t kMaxLeaseTtlMs = 24ULL * 60 * 60 * 1000;
constexpr char kPageTokenSeparator = '\x1f';

bool MatchesIdempotentRetryGeneration(uint64_t current, uint64_t expected) {
    return current == expected ||
           (expected != std::numeric_limits<uint64_t>::max() &&
            current == expected + 1);
}

WeightOperationMutation MakeNoOpOperationMutation(
    const WeightRevisionIdentity& identity,
    const WeightRevisionMetadata& metadata,
    const WeightResidencyOperation& operation) {
    return WeightOperationMutation{
        .metadata =
            WeightMetadataMutation{
                .identity = identity,
                .previous = metadata,
                .next = metadata,
                .no_op = true,
            },
        .previous = operation,
        .next = operation,
        .no_op = true,
    };
}

bool SameManifest(const WeightRevisionMetadata& metadata,
                  const WeightManifestReference& manifest) {
    return metadata.manifest == manifest;
}

bool IsBaseLeaseFenced(const WeightLineageMetadata& lineage,
                       const WeightRevisionIdentity& identity) {
    if (!lineage.latest_claim.has_value() ||
        lineage.latest_claim->base_identity != identity) {
        return false;
    }
    const auto phase = lineage.latest_claim->phase;
    if (lineage.latest_claim->mode == WeightUpsertMode::DELETE_FIRST) {
        return !IsTerminalWeightUpsertPhase(phase) ||
               phase == WeightUpsertPhase::COMPLETED;
    }
    return phase == WeightUpsertPhase::RETIRING_BASE ||
           phase == WeightUpsertPhase::COMPLETED;
}

std::string Sha256Hex(const std::vector<std::string_view>& chunks) {
    using Context = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
    Context context(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    if (!context ||
        EVP_DigestInit_ex(context.get(), EVP_sha256(), nullptr) != 1) {
        return {};
    }
    for (const auto chunk : chunks) {
        if (EVP_DigestUpdate(context.get(), chunk.data(), chunk.size()) != 1) {
            return {};
        }
    }
    unsigned char digest[EVP_MAX_MD_SIZE];
    unsigned int digest_size = 0;
    if (EVP_DigestFinal_ex(context.get(), digest, &digest_size) != 1 ||
        digest_size != 32) {
        return {};
    }
    static constexpr char kHex[] = "0123456789abcdef";
    std::string encoded(digest_size * 2, '0');
    for (unsigned int i = 0; i < digest_size; ++i) {
        encoded[2 * i] = kHex[digest[i] >> 4];
        encoded[2 * i + 1] = kHex[digest[i] & 0x0f];
    }
    return encoded;
}

void AppendLengthPrefixed(std::vector<std::string>* storage,
                          std::vector<std::string_view>* chunks,
                          std::string_view value) {
    storage->push_back(std::to_string(value.size()));
    chunks->push_back(storage->back());
    chunks->push_back(":");
    chunks->push_back(value);
    chunks->push_back("\n");
}

std::string ComputeWeightIdentitySha256(
    const WeightRevisionIdentity& identity) {
    if (!ValidateWeightRevisionIdentity(identity).ok()) {
        return {};
    }
    std::vector<std::string> lengths;
    lengths.reserve(5);
    std::vector<std::string_view> chunks;
    chunks.reserve(20);
    AppendLengthPrefixed(&lengths, &chunks, identity.tenant_id);
    AppendLengthPrefixed(&lengths, &chunks, identity.name_space);
    AppendLengthPrefixed(&lengths, &chunks, identity.resource_id);
    AppendLengthPrefixed(&lengths, &chunks, identity.revision);
    const auto generation = std::to_string(identity.weight_generation);
    AppendLengthPrefixed(&lengths, &chunks, generation);
    return Sha256Hex(chunks);
}

std::string ComputeWeightLineageSha256(const WeightLineageIdentity& identity) {
    if (!ValidateWeightLineageIdentity(identity).ok()) {
        return {};
    }
    std::vector<std::string> lengths;
    lengths.reserve(4);
    std::vector<std::string_view> chunks;
    chunks.reserve(16);
    AppendLengthPrefixed(&lengths, &chunks, identity.tenant_id);
    AppendLengthPrefixed(&lengths, &chunks, identity.name_space);
    AppendLengthPrefixed(&lengths, &chunks, identity.resource_id);
    AppendLengthPrefixed(&lengths, &chunks, identity.revision);
    return Sha256Hex(chunks);
}

}  // namespace

std::string ComputeWeightPayloadKeysSha256(
    const std::vector<std::string>& payload_keys) {
    auto sorted_keys = payload_keys;
    std::sort(sorted_keys.begin(), sorted_keys.end());
    std::vector<std::string> lengths;
    lengths.reserve(sorted_keys.size());
    std::vector<std::string_view> chunks;
    chunks.reserve(sorted_keys.size() * 4);
    for (const auto& key : sorted_keys) {
        AppendLengthPrefixed(&lengths, &chunks, key);
    }
    return Sha256Hex(chunks);
}

std::string ComputeWeightAffinityMappingSha256(
    const std::vector<WeightAffinityMappingEntry>& entries) {
    auto sorted = entries;
    std::sort(sorted.begin(), sorted.end(),
              [](const auto& left, const auto& right) {
                  return left.key < right.key;
              });
    std::vector<std::string> storage;
    storage.reserve(sorted.size() * 4);
    std::vector<std::string_view> chunks{"weight-affinity-mapping-v1\n"};
    chunks.reserve(1 + sorted.size() * 12);
    for (size_t index = 0; index < sorted.size(); ++index) {
        const auto& entry = sorted[index];
        if (entry.key.empty() || entry.affinity_id.empty() || entry.size == 0 ||
            (index > 0 && sorted[index - 1].key == entry.key)) {
            return {};
        }
        AppendLengthPrefixed(&storage, &chunks, entry.key);
        storage.push_back(std::to_string(entry.size));
        const std::string_view size = storage.back();
        AppendLengthPrefixed(&storage, &chunks, size);
        AppendLengthPrefixed(&storage, &chunks, entry.affinity_id);
    }
    return Sha256Hex(chunks);
}

std::string MakeWeightPayloadGroupId(const WeightRevisionIdentity& identity) {
    const auto digest = ComputeWeightIdentitySha256(identity);
    return digest.empty() ? std::string() : "weight:" + digest;
}

std::string MakeWeightRevisionMetadataKey(
    const WeightRevisionIdentity& identity) {
    const auto digest = ComputeWeightIdentitySha256(identity);
    return digest.empty() ? std::string() : "weight-revision:" + digest;
}

std::string MakeWeightLineageMetadataKey(
    const WeightLineageIdentity& identity) {
    const auto digest = ComputeWeightLineageSha256(identity);
    return digest.empty() ? std::string() : "weight-lineage:" + digest;
}

std::string MakeWeightLeaseMetadataKey(uint64_t lease_id) {
    return lease_id == 0 ? std::string()
                         : "weight-lease:" + std::to_string(lease_id);
}

WeightMetadataStore::Result<WeightMetadataMutation>
WeightMetadataStore::PrepareBeginImport(const BeginWeightImportRequest& request,
                                        uint64_t now_ms,
                                        bool allow_deleted_restart,
                                        bool allow_lineage_managed) const {
    if (!ValidateWeightRevisionIdentity(request.identity).ok() ||
        !IsValidWeightComponent(request.payload_group_id) ||
        request.payload_group_id !=
            MakeWeightPayloadGroupId(request.identity) ||
        request.expected_payload_count == 0 ||
        request.expected_logical_bytes == 0 ||
        (request.policy.has_value() &&
         !ValidateWeightStoragePolicy(*request.policy).ok()) ||
        !ValidateWeightAffinitySummary(request.affinity_summary).ok()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    if (request.policy.value_or(WeightStoragePolicy{}).preferred_residency ==
            WeightResidencyState::MIXED &&
        request.affinity_summary.affinity_count < 2) {
        return tl::make_unexpected(WeightManagementError::POLICY_UNSATISFIABLE);
    }
    if (!IsValidWeightPayloadLayout(
            request.payload_layout, request.expected_payload_count,
            request.expected_logical_bytes, request.affinity_summary)) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    std::lock_guard lock(mutex_);
    if (!allow_lineage_managed) {
        const auto lineage =
            lineages_.find(ToWeightLineageIdentity(request.identity));
        if (lineage != lineages_.end()) {
            if (request.identity.weight_generation <=
                lineage->second.committed_weight_generation) {
                return tl::make_unexpected(
                    WeightManagementError::STALE_GENERATION);
            }
            const auto& claim = lineage->second.latest_claim;
            if (claim && !IsTerminalWeightUpsertPhase(claim->phase)) {
                return tl::make_unexpected(WeightManagementError::BUSY);
            }
        }
    }
    const auto group = group_index_.find(request.payload_group_id);
    if (group != group_index_.end() && group->second != request.identity) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }

    const auto current = revisions_.find(request.identity);
    std::optional<WeightRevisionMetadata> previous;
    uint64_t metadata_generation = 1;
    if (current != revisions_.end()) {
        if ((current->second.availability ==
                 WeightAvailabilityState::IMPORTING ||
             current->second.availability == WeightAvailabilityState::READY) &&
            MatchesWeightImport(current->second, request)) {
            return WeightMetadataMutation{
                .identity = request.identity,
                .previous = current->second,
                .next = current->second,
                .no_op = true,
            };
        }
        if (!allow_deleted_restart ||
            current->second.availability != WeightAvailabilityState::DELETED ||
            !current->second.manifest.manifest_key.empty() ||
            !MatchesWeightImport(current->second, request)) {
            return tl::make_unexpected(WeightManagementError::CONFLICT);
        }
        if (!CanAdvanceWeightMetadataGeneration(
                current->second.metadata_generation)) {
            return tl::make_unexpected(
                WeightManagementError::GENERATION_EXHAUSTED);
        }
        previous = current->second;
        metadata_generation = current->second.metadata_generation + 1;
    }

    WeightRevisionMetadata metadata{
        .identity = request.identity,
        .manifest =
            WeightManifestReference{
                .manifest_key = {},
                .manifest_sha256 = {},
                .payload_group_id = request.payload_group_id,
                .payload_keys_sha256 = {},
                .payload_count = request.expected_payload_count,
                .logical_bytes = request.expected_logical_bytes,
            },
        .policy = request.policy.value_or(WeightStoragePolicy{}),
        .availability = WeightAvailabilityState::IMPORTING,
        .residency = WeightResidencyState::UNKNOWN,
        .operation_id = std::nullopt,
        .affinity_count = request.affinity_summary.affinity_count,
        .affinity_digest = request.affinity_summary.affinity_digest,
        .observed_hot_ratio = 0.0,
        .metadata_generation = metadata_generation,
        .created_at_ms = previous ? previous->created_at_ms : now_ms,
        .updated_at_ms =
            previous ? std::max(previous->updated_at_ms, now_ms) : now_ms,
        .last_accessed_at_ms =
            previous ? std::max(previous->last_accessed_at_ms, now_ms) : now_ms,
        .import_layout = request.payload_layout,
        .committed_cold_replicas = {},
    };
    return WeightMetadataMutation{
        .kind = WeightMetadataMutationKind::UPSERT,
        .identity = request.identity,
        .previous = std::move(previous),
        .next = std::move(metadata),
        .no_op = false,
    };
}

WeightMetadataStore::Result<WeightMetadataMutation>
WeightMetadataStore::PrepareCommitImport(
    const CommitWeightImportRequest& request, uint64_t now_ms,
    std::optional<WeightResidencyObservation> observation) {
    if (!ValidateWeightRevisionIdentity(request.identity).ok() ||
        !ValidateWeightManifestReference(request.manifest).ok() ||
        request.manifest.payload_group_id !=
            MakeWeightPayloadGroupId(request.identity) ||
        request.manifest.manifest_key !=
            MakeWeightManifestKey(request.identity) ||
        request.expected_metadata_generation == 0) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }

    std::lock_guard lock(mutex_);
    const auto current = revisions_.find(request.identity);
    if (current == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    if (current->second.availability == WeightAvailabilityState::READY) {
        if (!SameManifest(current->second, request.manifest)) {
            return tl::make_unexpected(WeightManagementError::CONFLICT);
        }
        if (!MatchesIdempotentRetryGeneration(
                current->second.metadata_generation,
                request.expected_metadata_generation)) {
            return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
        }
        return WeightMetadataMutation{
            .identity = request.identity,
            .previous = current->second,
            .next = current->second,
            .no_op = true,
        };
    }
    if (current->second.metadata_generation !=
        request.expected_metadata_generation) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    if (current->second.availability != WeightAvailabilityState::IMPORTING) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if (observation &&
        (!IsWeightResidencyTarget(observation->residency) ||
         !std::isfinite(observation->hot_ratio) ||
         (observation->residency == WeightResidencyState::HOT &&
          observation->hot_ratio != 1.0) ||
         (observation->residency == WeightResidencyState::COLD &&
          observation->hot_ratio != 0.0) ||
         (observation->residency == WeightResidencyState::MIXED &&
          (observation->hot_ratio <= 0.0 || observation->hot_ratio >= 1.0)) ||
         (observation->preferred_placement_satisfied &&
          observation->residency !=
              current->second.policy.preferred_residency))) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    if (current->second.manifest.payload_group_id !=
            request.manifest.payload_group_id ||
        current->second.manifest.payload_count !=
            request.manifest.payload_count ||
        current->second.manifest.logical_bytes !=
            request.manifest.logical_bytes) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if (!CanAdvanceWeightMetadataGeneration(
            current->second.metadata_generation)) {
        return tl::make_unexpected(WeightManagementError::GENERATION_EXHAUSTED);
    }

    auto next = current->second;
    next.manifest = request.manifest;
    next.availability = WeightAvailabilityState::READY;
    next.import_layout.clear();
    next.residency =
        observation ? observation->residency : WeightResidencyState::HOT;
    next.observed_hot_ratio = observation ? observation->hot_ratio : 1.0;
    ++next.metadata_generation;
    next.updated_at_ms = std::max(next.updated_at_ms, now_ms);
    next.last_accessed_at_ms = std::max(next.last_accessed_at_ms, now_ms);
    std::optional<WeightResidencyOperation> operation;
    const bool needs_convergence =
        observation
            ? !observation->preferred_placement_satisfied
            : next.policy.preferred_residency != WeightResidencyState::HOT;
    if (needs_convergence) {
        if (next_operation_id_ == 0 ||
            next_operation_id_ == std::numeric_limits<uint64_t>::max()) {
            return tl::make_unexpected(
                WeightManagementError::GENERATION_EXHAUSTED);
        }
        const uint64_t operation_id = next_operation_id_++;
        next.operation_id = operation_id;
        operation = WeightResidencyOperation{
            .operation_id = operation_id,
            .identity = request.identity,
            .kind = WeightOperationKind::MIGRATING,
            .target_residency = next.policy.preferred_residency,
            .target_hot_ratio =
                next.policy.preferred_residency == WeightResidencyState::MIXED
                    ? std::optional<double>(next.policy.mixed_hot_ratio)
                    : std::nullopt,
            .fenced_metadata_generation = next.metadata_generation,
            .started_at_ms = now_ms,
            .updated_at_ms = now_ms,
            .processed_units = 0,
            .total_units = next.affinity_count,
            .processed_bytes = 0,
            .total_bytes = next.manifest.logical_bytes,
        };
    }
    return WeightMetadataMutation{
        .identity = request.identity,
        .previous = current->second,
        .next = std::move(next),
        .operation = std::move(operation),
    };
}

WeightMetadataStore::Result<WeightMetadataMutation>
WeightMetadataStore::PrepareAbortImport(const AbortWeightImportRequest& request,
                                        uint64_t now_ms) const {
    if (!ValidateWeightRevisionIdentity(request.identity).ok() ||
        request.expected_metadata_generation == 0) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }

    std::lock_guard lock(mutex_);
    const auto current = revisions_.find(request.identity);
    if (current == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    if (current->second.availability == WeightAvailabilityState::DELETING) {
        if (!MatchesIdempotentRetryGeneration(
                current->second.metadata_generation,
                request.expected_metadata_generation)) {
            return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
        }
        return WeightMetadataMutation{
            .identity = request.identity,
            .previous = current->second,
            .next = current->second,
            .no_op = true,
        };
    }
    if (current->second.metadata_generation !=
        request.expected_metadata_generation) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    if (current->second.availability != WeightAvailabilityState::IMPORTING) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if (!CanAdvanceWeightMetadataGeneration(
            current->second.metadata_generation)) {
        return tl::make_unexpected(WeightManagementError::GENERATION_EXHAUSTED);
    }

    auto next = current->second;
    next.availability = WeightAvailabilityState::DELETING;
    ++next.metadata_generation;
    next.updated_at_ms = std::max(next.updated_at_ms, now_ms);
    return WeightMetadataMutation{
        .identity = request.identity,
        .previous = current->second,
        .next = std::move(next),
    };
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WeightMetadataStore::Publish(const WeightMetadataMutation& mutation) {
    std::lock_guard lock(mutex_);
    const auto current = revisions_.find(mutation.identity);
    if (current != revisions_.end() && mutation.next.has_value() &&
        current->second.availability != WeightAvailabilityState::DELETING &&
        mutation.next->availability == WeightAvailabilityState::DELETING) {
        std::optional<uint64_t> nearest;
        if (CountActiveLeasesLocked(
                current->second, mutation.next->updated_at_ms, &nearest) != 0) {
            return tl::make_unexpected(WeightManagementError::BUSY);
        }
    }
    if (mutation.previous.has_value()) {
        if (current == revisions_.end() ||
            current->second != *mutation.previous) {
            return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
        }
    } else if (current != revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }

    if (mutation.no_op) {
        return current->second;
    }
    if (mutation.kind == WeightMetadataMutationKind::ERASE ||
        !mutation.next.has_value()) {
        if (current == revisions_.end()) {
            return tl::make_unexpected(WeightManagementError::NOT_FOUND);
        }
        auto removed = current->second;
        group_index_.erase(removed.manifest.payload_group_id);
        revisions_.erase(current);
        return removed;
    }

    const auto& next = *mutation.next;
    if (!ValidateWeightRevisionMetadata(next).ok()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    const auto group = group_index_.find(next.manifest.payload_group_id);
    if (group != group_index_.end() && group->second != next.identity) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if (next.operation_id.has_value()) {
        if (!mutation.operation.has_value() ||
            mutation.operation->operation_id != *next.operation_id ||
            mutation.operation->identity != next.identity ||
            mutation.operation->kind != WeightOperationKind::MIGRATING ||
            mutation.operation->fenced_metadata_generation !=
                next.metadata_generation ||
            operations_.contains(*next.operation_id)) {
            return tl::make_unexpected(WeightManagementError::CONFLICT);
        }
    } else if (mutation.operation.has_value()) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    revisions_[next.identity] = next;
    group_index_[next.manifest.payload_group_id] = next.identity;
    if (mutation.operation.has_value()) {
        operations_[mutation.operation->operation_id] = *mutation.operation;
    }
    return next;
}

WeightMetadataStore::Result<WeightColdReplicaRecovery>
WeightMetadataStore::GetColdReplica(const std::string& group_id,
                                    const std::string& key,
                                    uint64_t reservation) const {
    std::lock_guard lock(mutex_);
    const auto group = group_index_.find(group_id);
    if (group == group_index_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    const auto revision = revisions_.find(group->second);
    if (revision == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    const auto& metadata = revision->second;
    const auto lineage =
        lineages_.find(ToWeightLineageIdentity(metadata.identity));
    if (lineage != lineages_.end() &&
        (metadata.identity.weight_generation <
             lineage->second.committed_weight_generation ||
         IsBaseLeaseFenced(lineage->second, metadata.identity))) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    const auto token = std::find_if(
        metadata.committed_cold_replicas.begin(),
        metadata.committed_cold_replicas.end(), [&](const auto& entry) {
            return entry.key == key && entry.reservation == reservation;
        });
    if (token == metadata.committed_cold_replicas.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    return WeightColdReplicaRecovery{
        .identity = metadata.identity,
        .availability = metadata.availability,
        .has_operation = metadata.operation_id.has_value(),
        .token = *token,
    };
}

WeightMetadataStore::Result<WeightMetadataMutation>
WeightMetadataStore::PrepareReattachColdReplica(
    const WeightRevisionIdentity& identity, uint64_t reservation,
    const std::pair<uint64_t, uint64_t>& expected_current_owner,
    const std::pair<uint64_t, uint64_t>& new_owner, uint64_t now_ms) const {
    if (reservation == 0 || new_owner == std::pair<uint64_t, uint64_t>{}) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    std::lock_guard lock(mutex_);
    const auto revision = revisions_.find(identity);
    if (revision == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    const auto& current = revision->second;
    const auto lineage = lineages_.find(ToWeightLineageIdentity(identity));
    if (lineage != lineages_.end() &&
        (identity.weight_generation <
             lineage->second.committed_weight_generation ||
         IsBaseLeaseFenced(lineage->second, identity))) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if ((current.availability != WeightAvailabilityState::READY &&
         current.availability != WeightAvailabilityState::DEGRADED) ||
        current.operation_id.has_value()) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    auto next = current;
    auto token = std::find_if(next.committed_cold_replicas.begin(),
                              next.committed_cold_replicas.end(),
                              [reservation](const auto& entry) {
                                  return entry.reservation == reservation;
                              });
    if (token == next.committed_cold_replicas.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    if (token->current_owner != expected_current_owner) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if (token->current_owner == new_owner) {
        return WeightMetadataMutation{.identity = identity,
                                      .previous = current,
                                      .next = current,
                                      .no_op = true};
    }
    if (!CanAdvanceWeightMetadataGeneration(current.metadata_generation)) {
        return tl::make_unexpected(WeightManagementError::GENERATION_EXHAUSTED);
    }
    token->current_owner = new_owner;
    ++next.metadata_generation;
    next.updated_at_ms = std::max(next.updated_at_ms, now_ms);
    return WeightMetadataMutation{
        .identity = identity, .previous = current, .next = std::move(next)};
}

WeightMetadataStore::Result<WeightMetadataMutation>
WeightMetadataStore::PrepareUpdatePolicy(
    const UpdateWeightPolicyRequest& request, uint64_t now_ms) {
    if (!ValidateWeightRevisionIdentity(request.identity).ok() ||
        request.expected_metadata_generation == 0 ||
        !ValidateWeightStoragePolicy(request.policy).ok()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    std::lock_guard lock(mutex_);
    const auto revision = revisions_.find(request.identity);
    if (revision == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    const auto lineage =
        lineages_.find(ToWeightLineageIdentity(request.identity));
    if (lineage != lineages_.end() &&
        IsBaseLeaseFenced(lineage->second, request.identity)) {
        return tl::make_unexpected(WeightManagementError::BUSY);
    }
    if (revision->second.operation_id.has_value()) {
        const auto operation = operations_.find(*revision->second.operation_id);
        const auto target_hot_ratio =
            request.policy.preferred_residency == WeightResidencyState::MIXED
                ? std::optional<double>(request.policy.mixed_hot_ratio)
                : std::nullopt;
        if (revision->second.policy != request.policy ||
            (request.policy.migration_mode != WeightMigrationMode::PINNED &&
             request.policy.migration_mode != WeightMigrationMode::AUTO) ||
            operation == operations_.end() ||
            operation->second.kind != WeightOperationKind::MIGRATING ||
            operation->second.fenced_metadata_generation !=
                revision->second.metadata_generation ||
            operation->second.target_residency !=
                request.policy.preferred_residency ||
            operation->second.target_hot_ratio != target_hot_ratio) {
            return tl::make_unexpected(WeightManagementError::BUSY);
        }
    }
    if (revision->second.policy == request.policy) {
        if (!MatchesIdempotentRetryGeneration(
                revision->second.metadata_generation,
                request.expected_metadata_generation)) {
            return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
        }
        return WeightMetadataMutation{
            .identity = request.identity,
            .previous = revision->second,
            .next = revision->second,
            .no_op = true,
        };
    }
    if (revision->second.metadata_generation !=
        request.expected_metadata_generation) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    if (revision->second.availability != WeightAvailabilityState::READY &&
        revision->second.availability != WeightAvailabilityState::DEGRADED) {
        return tl::make_unexpected(WeightManagementError::NOT_READY);
    }
    if (request.policy.preferred_residency == WeightResidencyState::MIXED &&
        revision->second.affinity_count < 2) {
        return tl::make_unexpected(WeightManagementError::POLICY_UNSATISFIABLE);
    }
    if (!CanAdvanceWeightMetadataGeneration(
            revision->second.metadata_generation)) {
        return tl::make_unexpected(WeightManagementError::GENERATION_EXHAUSTED);
    }
    auto next = revision->second;
    next.policy = request.policy;
    ++next.metadata_generation;
    next.updated_at_ms = std::max(next.updated_at_ms, now_ms);
    const bool at_preferred =
        next.residency == next.policy.preferred_residency &&
        (next.residency != WeightResidencyState::MIXED ||
         next.observed_hot_ratio == next.policy.mixed_hot_ratio);
    std::optional<WeightResidencyOperation> operation;
    const bool auto_migration =
        next.availability == WeightAvailabilityState::READY &&
        next.policy.migration_mode == WeightMigrationMode::AUTO &&
        !at_preferred;
    const bool pinned_migration =
        next.policy.migration_mode == WeightMigrationMode::PINNED &&
        (next.availability != WeightAvailabilityState::READY ||
         next.residency != next.policy.preferred_residency ||
         next.policy.preferred_residency == WeightResidencyState::MIXED);
    if (auto_migration || pinned_migration) {
        if (next_operation_id_ == 0 ||
            next_operation_id_ == std::numeric_limits<uint64_t>::max()) {
            return tl::make_unexpected(
                WeightManagementError::GENERATION_EXHAUSTED);
        }
        const uint64_t operation_id = next_operation_id_++;
        next.operation_id = operation_id;
        operation = WeightResidencyOperation{
            .operation_id = operation_id,
            .identity = next.identity,
            .kind = WeightOperationKind::MIGRATING,
            .target_residency = next.policy.preferred_residency,
            .target_hot_ratio =
                next.policy.preferred_residency == WeightResidencyState::MIXED
                    ? std::optional<double>(next.policy.mixed_hot_ratio)
                    : std::nullopt,
            .fenced_metadata_generation = next.metadata_generation,
            .started_at_ms = next.updated_at_ms,
            .updated_at_ms = next.updated_at_ms,
            .processed_units = 0,
            .total_units = next.affinity_count,
            .processed_bytes = 0,
            .total_bytes = next.manifest.logical_bytes,
        };
    }
    return WeightMetadataMutation{
        .identity = request.identity,
        .previous = revision->second,
        .next = std::move(next),
        .operation = std::move(operation),
    };
}

WeightMetadataStore::Result<void> WeightMetadataStore::ValidateUpsertBaseLocked(
    const WeightRevisionIdentity& identity,
    uint64_t expected_metadata_generation) const {
    const auto base = revisions_.find(identity);
    if (base == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    if (base->second.metadata_generation != expected_metadata_generation) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    if (base->second.availability != WeightAvailabilityState::READY) {
        return tl::make_unexpected(WeightManagementError::NOT_READY);
    }
    return {};
}

WeightMetadataStore::Result<WeightLineageMutation>
WeightMetadataStore::PrepareBeginUpsert(const BeginWeightUpsertRequest& request,
                                        uint64_t now_ms) const {
    const auto lineage = ToWeightLineageIdentity(request.base_identity);
    if (!IsValidWeightComponent(request.request_id) ||
        (request.mode != WeightUpsertMode::PUT_FIRST &&
         request.mode != WeightUpsertMode::DELETE_FIRST) ||
        !ValidateWeightRevisionIdentity(request.base_identity).ok() ||
        !ValidateWeightRevisionIdentity(request.target_identity).ok() ||
        lineage != ToWeightLineageIdentity(request.target_identity) ||
        request.target_identity.weight_generation <=
            request.base_identity.weight_generation ||
        request.expected_base_metadata_generation == 0 ||
        request.import.identity != request.target_identity ||
        !IsValidWeightComponent(request.import.payload_group_id) ||
        request.import.expected_payload_count == 0 ||
        request.import.expected_logical_bytes == 0 ||
        (request.import.policy.has_value() &&
         !ValidateWeightStoragePolicy(*request.import.policy).ok()) ||
        !ValidateWeightAffinitySummary(request.import.affinity_summary).ok() ||
        !IsValidWeightPayloadLayout(request.import.payload_layout,
                                    request.import.expected_payload_count,
                                    request.import.expected_logical_bytes,
                                    request.import.affinity_summary) ||
        (request.import.policy.value_or(WeightStoragePolicy{})
                 .preferred_residency == WeightResidencyState::MIXED &&
         request.import.affinity_summary.affinity_count < 2)) {
        return tl::make_unexpected(
            request.target_identity.weight_generation <=
                    request.base_identity.weight_generation
                ? WeightManagementError::STALE_GENERATION
                : WeightManagementError::INVALID_ARGUMENT);
    }

    std::lock_guard lock(mutex_);
    const auto current = lineages_.find(lineage);
    if (current != lineages_.end() &&
        current->second.latest_claim.has_value()) {
        if (SameWeightUpsertRequest(*current->second.latest_claim, request)) {
            if (current->second.latest_claim->phase ==
                WeightUpsertPhase::ABORTED) {
                return tl::make_unexpected(WeightManagementError::CONFLICT);
            }
            return WeightLineageMutation{
                .identity = lineage,
                .previous = current->second,
                .next = current->second,
                .no_op = true,
            };
        }
        if (!IsTerminalWeightUpsertPhase(current->second.latest_claim->phase)) {
            return tl::make_unexpected(WeightManagementError::BUSY);
        }
    }
    const uint64_t watermark =
        current == lineages_.end()
            ? request.base_identity.weight_generation
            : current->second.committed_weight_generation;
    if (request.target_identity.weight_generation <= watermark) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    if (current != lineages_.end() &&
        request.base_identity.weight_generation != watermark) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    const auto base = ValidateUpsertBaseLocked(
        request.base_identity, request.expected_base_metadata_generation);
    if (!base) {
        return tl::make_unexpected(base.error());
    }
    if (current != lineages_.end() &&
        !CanAdvanceWeightMetadataGeneration(
            current->second.lineage_metadata_generation)) {
        return tl::make_unexpected(WeightManagementError::GENERATION_EXHAUSTED);
    }
    WeightLineageMetadata next{
        .identity = lineage,
        .lineage_metadata_generation =
            current == lineages_.end()
                ? 1
                : current->second.lineage_metadata_generation + 1,
        .committed_weight_generation = watermark,
        .latest_claim =
            WeightUpsertClaim{
                .request_id = request.request_id,
                .base_identity = request.base_identity,
                .target_identity = request.target_identity,
                .mode = request.mode,
                .phase = request.mode == WeightUpsertMode::PUT_FIRST
                             ? WeightUpsertPhase::PREPARING_TARGET
                             : WeightUpsertPhase::DELETING_BASE,
                .expected_base_metadata_generation =
                    request.expected_base_metadata_generation,
                .import =
                    WeightUpsertImportSummary{
                        .payload_group_id = request.import.payload_group_id,
                        .expected_payload_count =
                            request.import.expected_payload_count,
                        .expected_logical_bytes =
                            request.import.expected_logical_bytes,
                        .policy = request.import.policy,
                        .affinity_summary = request.import.affinity_summary,
                        .payload_layout = request.import.payload_layout,
                    },
                .created_at_ms = now_ms,
                .updated_at_ms = now_ms,
                .error = {},
            },
    };
    return WeightLineageMutation{
        .identity = lineage,
        .previous = current == lineages_.end()
                        ? std::nullopt
                        : std::optional<WeightLineageMetadata>(current->second),
        .next = std::move(next),
    };
}

WeightMetadataStore::Result<WeightLineageMutation>
WeightMetadataStore::PrepareCommitUpsert(
    const CommitWeightUpsertRequest& request, uint64_t now_ms) const {
    const auto lineage = ToWeightLineageIdentity(request.base_identity);
    if (!IsValidWeightComponent(request.request_id) ||
        lineage != ToWeightLineageIdentity(request.target_identity)) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    std::lock_guard lock(mutex_);
    const auto current = lineages_.find(lineage);
    if (current == lineages_.end() ||
        !current->second.latest_claim.has_value()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    const auto& claim = *current->second.latest_claim;
    if (claim.request_id != request.request_id ||
        claim.base_identity != request.base_identity ||
        claim.target_identity != request.target_identity) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if (claim.phase == WeightUpsertPhase::COMPLETED ||
        (claim.mode == WeightUpsertMode::PUT_FIRST &&
         claim.phase == WeightUpsertPhase::RETIRING_BASE)) {
        return WeightLineageMutation{
            .identity = lineage,
            .previous = current->second,
            .next = current->second,
            .no_op = true,
        };
    }
    const auto target = revisions_.find(claim.target_identity);
    if (target == revisions_.end() ||
        target->second.availability != WeightAvailabilityState::READY) {
        return tl::make_unexpected(WeightManagementError::NOT_READY);
    }
    const auto next_phase = claim.mode == WeightUpsertMode::PUT_FIRST
                                ? WeightUpsertPhase::RETIRING_BASE
                                : WeightUpsertPhase::COMPLETED;
    if (!IsValidUpsertPhaseTransition(claim.phase, next_phase, claim.mode) ||
        !CanAdvanceWeightMetadataGeneration(
            current->second.lineage_metadata_generation)) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    auto next = current->second;
    ++next.lineage_metadata_generation;
    next.committed_weight_generation = claim.target_identity.weight_generation;
    next.latest_claim->phase = next_phase;
    next.latest_claim->import.payload_layout.clear();
    next.latest_claim->updated_at_ms = std::max(claim.updated_at_ms, now_ms);
    next.latest_claim->error.clear();
    return WeightLineageMutation{
        .identity = lineage,
        .previous = current->second,
        .next = std::move(next),
    };
}

WeightMetadataStore::Result<WeightLineageMutation>
WeightMetadataStore::PrepareAbortUpsert(const AbortWeightUpsertRequest& request,
                                        uint64_t now_ms) const {
    const auto lineage = ToWeightLineageIdentity(request.base_identity);
    std::lock_guard lock(mutex_);
    const auto current = lineages_.find(lineage);
    if (current == lineages_.end() ||
        !current->second.latest_claim.has_value()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    const auto& claim = *current->second.latest_claim;
    if (claim.request_id != request.request_id ||
        claim.base_identity != request.base_identity ||
        claim.target_identity != request.target_identity) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if (claim.phase == WeightUpsertPhase::ABORTED) {
        return WeightLineageMutation{
            .identity = lineage,
            .previous = current->second,
            .next = current->second,
            .no_op = true,
        };
    }
    if (claim.phase == WeightUpsertPhase::COMPLETED ||
        claim.phase == WeightUpsertPhase::RETIRING_BASE) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if (claim.mode == WeightUpsertMode::DELETE_FIRST &&
        claim.phase == WeightUpsertPhase::DELETING_BASE) {
        const auto base = revisions_.find(claim.base_identity);
        if (base == revisions_.end() ||
            base->second.availability != WeightAvailabilityState::READY) {
            return tl::make_unexpected(WeightManagementError::CONFLICT);
        }
    }
    if (!CanAdvanceWeightMetadataGeneration(
            current->second.lineage_metadata_generation)) {
        return tl::make_unexpected(WeightManagementError::GENERATION_EXHAUSTED);
    }
    const auto target = revisions_.find(claim.target_identity);
    if (target != revisions_.end() &&
        target->second.availability == WeightAvailabilityState::READY) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    auto next = current->second;
    ++next.lineage_metadata_generation;
    if (claim.mode == WeightUpsertMode::DELETE_FIRST &&
        claim.phase == WeightUpsertPhase::TARGET_IMPORTING) {
        next.latest_claim->phase = WeightUpsertPhase::TARGET_IMPORTING;
        next.latest_claim->error = "target import interrupted";
    } else {
        next.latest_claim->phase = WeightUpsertPhase::ABORTED;
        next.latest_claim->import.payload_layout.clear();
    }
    next.latest_claim->updated_at_ms = std::max(claim.updated_at_ms, now_ms);
    return WeightLineageMutation{
        .identity = lineage,
        .previous = current->second,
        .next = std::move(next),
    };
}

WeightMetadataStore::Result<WeightLineageMutation>
WeightMetadataStore::PrepareAdvanceUpsert(const WeightLineageIdentity& identity,
                                          std::string_view request_id,
                                          WeightUpsertPhase phase,
                                          uint64_t now_ms,
                                          std::string error) const {
    std::lock_guard lock(mutex_);
    const auto current = lineages_.find(identity);
    if (current == lineages_.end() ||
        !current->second.latest_claim.has_value()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    const auto& claim = *current->second.latest_claim;
    if (claim.request_id != request_id) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if (claim.phase == phase && claim.error == error) {
        return WeightLineageMutation{
            .identity = identity,
            .previous = current->second,
            .next = current->second,
            .no_op = true,
        };
    }
    if (!IsValidUpsertPhaseTransition(claim.phase, phase, claim.mode) ||
        !CanAdvanceWeightMetadataGeneration(
            current->second.lineage_metadata_generation)) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    auto next = current->second;
    ++next.lineage_metadata_generation;
    next.latest_claim->phase = phase;
    if (WeightUpsertImportFinished(phase)) {
        next.latest_claim->import.payload_layout.clear();
    }
    next.latest_claim->updated_at_ms = std::max(claim.updated_at_ms, now_ms);
    next.latest_claim->error = std::move(error);
    return WeightLineageMutation{
        .identity = identity,
        .previous = current->second,
        .next = std::move(next),
    };
}

WeightMetadataStore::Result<WeightLineageMetadata> WeightMetadataStore::Publish(
    const WeightLineageMutation& mutation) {
    std::lock_guard lock(mutex_);
    const auto current = lineages_.find(mutation.identity);
    if (mutation.previous.has_value()) {
        if (current == lineages_.end() ||
            current->second != *mutation.previous) {
            return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
        }
    } else if (current != lineages_.end()) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    if (mutation.no_op) {
        return current->second;
    }
    if (mutation.next.identity != mutation.identity ||
        !ValidateWeightLineageMetadata(mutation.next).ok()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    const auto& claim = mutation.next.latest_claim;
    const auto* previous_claim =
        mutation.previous.has_value() &&
                mutation.previous->latest_claim.has_value()
            ? &*mutation.previous->latest_claim
            : nullptr;
    const bool new_claim = claim.has_value() &&
                           (previous_claim == nullptr ||
                            !SameWeightUpsertRequest(*previous_claim, *claim));
    if (new_claim) {
        if (previous_claim &&
            !IsTerminalWeightUpsertPhase(previous_claim->phase)) {
            return tl::make_unexpected(WeightManagementError::CONFLICT);
        }
        const auto base = ValidateUpsertBaseLocked(
            claim->base_identity, claim->expected_base_metadata_generation);
        if (!base) {
            return tl::make_unexpected(base.error());
        }
    }
    // Move the copy so a completed claim releases its old layout capacity.
    lineages_[mutation.identity] = WeightLineageMetadata(mutation.next);
    return mutation.next;
}

WeightMetadataStore::Result<WeightLineageMetadata>
WeightMetadataStore::GetLineage(const WeightLineageIdentity& identity) const {
    if (!ValidateWeightLineageIdentity(identity).ok()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    std::lock_guard lock(mutex_);
    const auto current = lineages_.find(identity);
    if (current == lineages_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    return current->second;
}

WeightMetadataStore::Result<WeightRevisionView> WeightMetadataStore::Get(
    const WeightRevisionIdentity& identity, uint64_t now_ms) const {
    if (!ValidateWeightRevisionIdentity(identity).ok()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    std::lock_guard lock(mutex_);
    const auto current = revisions_.find(identity);
    if (current == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    std::optional<uint64_t> nearest;
    const auto count =
        CountActiveLeasesLocked(current->second, now_ms, &nearest);
    return WeightRevisionView{
        .metadata = current->second,
        .active_lease_count = count,
        .nearest_lease_expiry_ms = nearest,
    };
}

WeightMetadataStore::Result<ListWeightRevisionsResponse>
WeightMetadataStore::List(const ListWeightRevisionsRequest& request,
                          uint64_t now_ms) const {
    if (request.tenant_id.empty() || !TenantId(request.tenant_id).IsValid() ||
        !IsValidWeightComponent(request.name_space) ||
        !IsValidWeightComponent(request.resource_id) || request.limit == 0 ||
        request.limit > kMaxListLimit) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }

    std::optional<std::pair<std::string, uint64_t>> cursor;
    if (!request.page_token.empty()) {
        auto parsed = ParsePageToken(request.page_token);
        if (!parsed.has_value()) {
            return tl::make_unexpected(parsed.error());
        }
        cursor = *parsed;
    }

    std::lock_guard lock(mutex_);
    ListWeightRevisionsResponse response;
    for (const auto& [identity, metadata] : revisions_) {
        if (identity.tenant_id != request.tenant_id ||
            identity.name_space != request.name_space ||
            identity.resource_id != request.resource_id) {
            continue;
        }
        if (cursor.has_value() &&
            std::tie(identity.revision, identity.weight_generation) <=
                std::tie(cursor->first, cursor->second)) {
            continue;
        }
        if (response.revisions.size() == request.limit) {
            response.next_page_token =
                MakePageToken(response.revisions.back().metadata.identity);
            break;
        }
        std::optional<uint64_t> nearest;
        const auto count = CountActiveLeasesLocked(metadata, now_ms, &nearest);
        response.revisions.push_back(WeightRevisionView{
            .metadata = metadata,
            .active_lease_count = count,
            .nearest_lease_expiry_ms = nearest,
        });
    }
    return response;
}

WeightMetadataStore::Result<WeightLeaseMutation>
WeightMetadataStore::PrepareAcquireLease(
    const AcquireWeightRevisionLeaseRequest& request, uint64_t now_ms) {
    if (!ValidateWeightRevisionIdentity(request.identity).ok() ||
        request.expected_metadata_generation == 0 ||
        !IsValidWeightComponent(request.holder) || request.ttl_ms == 0 ||
        request.ttl_ms > kMaxLeaseTtlMs) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }

    std::lock_guard lock(mutex_);
    const auto current = revisions_.find(request.identity);
    if (current == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    if (current->second.metadata_generation !=
        request.expected_metadata_generation) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    if (current->second.availability != WeightAvailabilityState::READY) {
        return tl::make_unexpected(WeightManagementError::NOT_READY);
    }
    const auto lineage =
        lineages_.find(ToWeightLineageIdentity(request.identity));
    if (lineage != lineages_.end() &&
        IsBaseLeaseFenced(lineage->second, request.identity)) {
        return tl::make_unexpected(WeightManagementError::BUSY);
    }
    if (current->second.operation_id.has_value()) {
        const auto operation = operations_.find(*current->second.operation_id);
        if (operation == operations_.end() ||
            operation->second.kind != WeightOperationKind::MIGRATING) {
            return tl::make_unexpected(WeightManagementError::BUSY);
        }
    }
    for (const auto& [lease_id, lease] : leases_) {
        (void)lease_id;
        if (lease.identity == request.identity &&
            lease.holder == request.holder && lease.expires_at_ms > now_ms &&
            lease.fenced_metadata_generation <=
                current->second.metadata_generation) {
            return WeightLeaseMutation{
                .lease_id = lease.lease_id,
                .previous = lease,
                .next = lease,
                .no_op = true,
            };
        }
    }
    if (next_lease_id_ == 0 ||
        next_lease_id_ == std::numeric_limits<uint64_t>::max()) {
        return tl::make_unexpected(WeightManagementError::GENERATION_EXHAUSTED);
    }
    const uint64_t lease_id = next_lease_id_++;
    return WeightLeaseMutation{
        .kind = WeightMetadataMutationKind::UPSERT,
        .lease_id = lease_id,
        .previous = std::nullopt,
        .next =
            WeightRevisionLease{
                .lease_id = lease_id,
                .identity = request.identity,
                .holder = request.holder,
                .expires_at_ms = AddTtl(now_ms, request.ttl_ms),
                .fenced_metadata_generation =
                    request.expected_metadata_generation,
            },
        .last_accessed_at_ms =
            std::max(current->second.last_accessed_at_ms, now_ms),
        .no_op = false,
    };
}

WeightMetadataStore::Result<WeightLeaseMutation>
WeightMetadataStore::PrepareRenewLease(
    const RenewWeightRevisionLeaseRequest& request, uint64_t now_ms) const {
    if (request.tenant_id.empty() || !TenantId(request.tenant_id).IsValid() ||
        request.lease_id == 0 || request.ttl_ms == 0 ||
        request.ttl_ms > kMaxLeaseTtlMs) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    std::lock_guard lock(mutex_);
    const auto current = leases_.find(request.lease_id);
    if (current == leases_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    if (current->second.identity.tenant_id != request.tenant_id) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    if (current->second.expires_at_ms <= now_ms) {
        return tl::make_unexpected(WeightManagementError::LEASE_EXPIRED);
    }
    const auto lineage =
        lineages_.find(ToWeightLineageIdentity(current->second.identity));
    if (lineage != lineages_.end() &&
        IsBaseLeaseFenced(lineage->second, current->second.identity)) {
        return tl::make_unexpected(WeightManagementError::BUSY);
    }
    const auto revision = revisions_.find(current->second.identity);
    if (revision == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    auto next = current->second;
    // Lease upserts must remain monotonic for standby replay.
    next.expires_at_ms =
        std::max(next.expires_at_ms, AddTtl(now_ms, request.ttl_ms));
    return WeightLeaseMutation{
        .lease_id = request.lease_id,
        .previous = current->second,
        .next = std::move(next),
        .last_accessed_at_ms =
            std::max(revision->second.last_accessed_at_ms, now_ms),
    };
}

WeightMetadataStore::Result<WeightLeaseMutation>
WeightMetadataStore::PrepareReleaseLease(
    const ReleaseWeightRevisionLeaseRequest& request) const {
    if (request.tenant_id.empty() || !TenantId(request.tenant_id).IsValid() ||
        request.lease_id == 0) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    std::lock_guard lock(mutex_);
    const auto current = leases_.find(request.lease_id);
    if (current == leases_.end()) {
        return WeightLeaseMutation{
            .kind = WeightMetadataMutationKind::ERASE,
            .lease_id = request.lease_id,
            .previous = std::nullopt,
            .next = std::nullopt,
            .no_op = true,
        };
    }
    if (current->second.identity.tenant_id != request.tenant_id) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    return WeightLeaseMutation{
        .kind = WeightMetadataMutationKind::ERASE,
        .lease_id = request.lease_id,
        .previous = current->second,
        .next = std::nullopt,
        .no_op = false,
    };
}

WeightMetadataStore::Result<WeightRevisionLease> WeightMetadataStore::GetLease(
    uint64_t lease_id) const {
    if (lease_id == 0) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    std::lock_guard lock(mutex_);
    const auto lease = leases_.find(lease_id);
    if (lease == leases_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    return lease->second;
}

std::vector<WeightLeaseMutation> WeightMetadataStore::PrepareExpireLeases(
    uint64_t now_ms,
    const std::optional<WeightRevisionIdentity>& identity) const {
    std::lock_guard lock(mutex_);
    std::vector<WeightLeaseMutation> expired;
    for (const auto& [lease_id, lease] : leases_) {
        if (lease.expires_at_ms <= now_ms &&
            (!identity.has_value() || lease.identity == *identity)) {
            expired.push_back(WeightLeaseMutation{
                .kind = WeightMetadataMutationKind::ERASE,
                .lease_id = lease_id,
                .previous = lease,
                .next = std::nullopt,
                .no_op = false,
            });
        }
    }
    std::sort(expired.begin(), expired.end(),
              [](const auto& lhs, const auto& rhs) {
                  return lhs.lease_id < rhs.lease_id;
              });
    return expired;
}

WeightMetadataStore::Result<WeightRevisionLease> WeightMetadataStore::Publish(
    const WeightLeaseMutation& mutation) {
    std::lock_guard lock(mutex_);
    const auto current = leases_.find(mutation.lease_id);
    if (mutation.no_op) {
        if (mutation.next.has_value()) {
            return *mutation.next;
        }
        return WeightRevisionLease{
            .lease_id = mutation.lease_id,
            .identity = {},
            .holder = {},
            .expires_at_ms = 0,
            .fenced_metadata_generation = 0,
        };
    }
    if (mutation.previous.has_value()) {
        if (current == leases_.end() || current->second != *mutation.previous) {
            return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
        }
    } else if (current != leases_.end()) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }

    if (mutation.kind == WeightMetadataMutationKind::ERASE ||
        !mutation.next.has_value()) {
        if (mutation.last_accessed_at_ms.has_value()) {
            return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
        }
        auto removed = current->second;
        leases_.erase(current);
        return removed;
    }
    if (!mutation.last_accessed_at_ms.has_value()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }

    const auto& next = *mutation.next;
    const auto revision = revisions_.find(next.identity);
    if (revision == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    if (revision->second.metadata_generation <
        next.fenced_metadata_generation) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    if (revision->second.availability != WeightAvailabilityState::READY) {
        return tl::make_unexpected(WeightManagementError::NOT_READY);
    }
    if (*mutation.last_accessed_at_ms < revision->second.created_at_ms) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    if (revision->second.operation_id.has_value()) {
        const auto operation = operations_.find(*revision->second.operation_id);
        if (operation == operations_.end() ||
            operation->second.kind != WeightOperationKind::MIGRATING) {
            return tl::make_unexpected(WeightManagementError::BUSY);
        }
    }
    if (!mutation.previous.has_value() &&
        next.lease_id == std::numeric_limits<uint64_t>::max()) {
        return tl::make_unexpected(WeightManagementError::GENERATION_EXHAUSTED);
    }
    leases_[next.lease_id] = next;
    if (!mutation.previous.has_value()) {
        next_lease_id_ = std::max(next_lease_id_, next.lease_id + 1);
    }
    revision->second.last_accessed_at_ms = std::max(
        revision->second.last_accessed_at_ms, *mutation.last_accessed_at_ms);
    return next;
}

bool WeightMetadataStore::HasActiveLease(const WeightRevisionIdentity& identity,
                                         uint64_t metadata_generation,
                                         uint64_t now_ms) const {
    std::lock_guard lock(mutex_);
    for (const auto& [lease_id, lease] : leases_) {
        static_cast<void>(lease_id);
        if (lease.identity == identity &&
            lease.fenced_metadata_generation <= metadata_generation &&
            lease.expires_at_ms > now_ms) {
            return true;
        }
    }
    return false;
}

WeightMetadataStore::Result<WeightOperationMutation>
WeightMetadataStore::PrepareStartOperation(
    const StartWeightResidencyOperationRequest& request, uint64_t now_ms) {
    if (!ValidateWeightRevisionIdentity(request.identity).ok() ||
        request.expected_metadata_generation == 0 ||
        !IsWeightResidencyTarget(request.target_residency) ||
        (request.target_residency == WeightResidencyState::MIXED &&
         (!request.mixed_hot_ratio.has_value() ||
          !std::isfinite(*request.mixed_hot_ratio) ||
          *request.mixed_hot_ratio <= 0.0 ||
          *request.mixed_hot_ratio >= 1.0)) ||
        (request.target_residency != WeightResidencyState::MIXED &&
         request.mixed_hot_ratio.has_value())) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    std::lock_guard lock(mutex_);
    const auto current = revisions_.find(request.identity);
    if (current == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    const auto lineage =
        lineages_.find(ToWeightLineageIdentity(request.identity));
    if (lineage != lineages_.end() &&
        IsBaseLeaseFenced(lineage->second, request.identity)) {
        return tl::make_unexpected(WeightManagementError::BUSY);
    }
    if (current->second.operation_id.has_value()) {
        const auto operation = operations_.find(*current->second.operation_id);
        if (operation != operations_.end() &&
            operation->second.kind == WeightOperationKind::MIGRATING &&
            operation->second.target_residency == request.target_residency &&
            operation->second.target_hot_ratio == request.mixed_hot_ratio) {
            if (!MatchesIdempotentRetryGeneration(
                    current->second.metadata_generation,
                    request.expected_metadata_generation)) {
                return tl::make_unexpected(
                    WeightManagementError::STALE_GENERATION);
            }
            return MakeNoOpOperationMutation(request.identity, current->second,
                                             operation->second);
        }
        return tl::make_unexpected(WeightManagementError::BUSY);
    }
    if (current->second.metadata_generation !=
        request.expected_metadata_generation) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    if (current->second.availability != WeightAvailabilityState::READY &&
        current->second.availability != WeightAvailabilityState::DEGRADED) {
        return tl::make_unexpected(WeightManagementError::NOT_READY);
    }
    if (current->second.policy.migration_mode == WeightMigrationMode::PINNED) {
        return tl::make_unexpected(WeightManagementError::POLICY_UNSATISFIABLE);
    }
    if (request.target_residency == WeightResidencyState::MIXED &&
        current->second.affinity_count < 2) {
        return tl::make_unexpected(WeightManagementError::POLICY_UNSATISFIABLE);
    }
    if (!CanAdvanceWeightMetadataGeneration(
            current->second.metadata_generation) ||
        next_operation_id_ == 0 ||
        next_operation_id_ == std::numeric_limits<uint64_t>::max()) {
        return tl::make_unexpected(WeightManagementError::GENERATION_EXHAUSTED);
    }

    const uint64_t operation_id = next_operation_id_++;
    const uint64_t operation_time =
        std::max(current->second.updated_at_ms, now_ms);
    auto next_metadata = current->second;
    next_metadata.operation_id = operation_id;
    ++next_metadata.metadata_generation;
    next_metadata.updated_at_ms = operation_time;
    WeightResidencyOperation next_operation{
        .operation_id = operation_id,
        .identity = request.identity,
        .kind = WeightOperationKind::MIGRATING,
        .target_residency = request.target_residency,
        .target_hot_ratio = request.mixed_hot_ratio,
        .fenced_metadata_generation = next_metadata.metadata_generation,
        .started_at_ms = operation_time,
        .updated_at_ms = operation_time,
        .processed_units = 0,
        .total_units = next_metadata.affinity_count,
        .processed_bytes = 0,
        .total_bytes = next_metadata.manifest.logical_bytes,
        .cursor = {},
        .message = {},
    };
    return WeightOperationMutation{
        .metadata =
            WeightMetadataMutation{
                .identity = request.identity,
                .previous = current->second,
                .next = std::move(next_metadata),
            },
        .previous = std::nullopt,
        .next = std::move(next_operation),
        .no_op = false,
    };
}

WeightMetadataStore::Result<WeightOperationMutation>
WeightMetadataStore::PrepareFinishOperation(
    uint64_t operation_id, WeightResidencyState observed_residency,
    double observed_hot_ratio, uint64_t now_ms) const {
    if (operation_id == 0 || !IsWeightResidencyTarget(observed_residency) ||
        !std::isfinite(observed_hot_ratio) || observed_hot_ratio < 0.0 ||
        observed_hot_ratio > 1.0 ||
        (observed_residency == WeightResidencyState::HOT &&
         observed_hot_ratio != 1.0) ||
        (observed_residency == WeightResidencyState::COLD &&
         observed_hot_ratio != 0.0) ||
        (observed_residency == WeightResidencyState::MIXED &&
         (observed_hot_ratio <= 0.0 || observed_hot_ratio >= 1.0))) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    std::lock_guard lock(mutex_);
    const auto operation = operations_.find(operation_id);
    if (operation == operations_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    const auto revision = revisions_.find(operation->second.identity);
    if (revision == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    if (!revision->second.operation_id.has_value() ||
        *revision->second.operation_id != operation_id) {
        if (operation->second.message == kWeightOperationCompletedMessage &&
            !revision->second.operation_id.has_value() &&
            revision->second.residency == observed_residency &&
            revision->second.observed_hot_ratio == observed_hot_ratio) {
            return MakeNoOpOperationMutation(revision->first, revision->second,
                                             operation->second);
        }
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if (operation->second.target_residency != observed_residency) {
        return tl::make_unexpected(WeightManagementError::NOT_READY);
    }
    if (!CanAdvanceWeightMetadataGeneration(
            revision->second.metadata_generation)) {
        return tl::make_unexpected(WeightManagementError::GENERATION_EXHAUSTED);
    }
    auto next_metadata = revision->second;
    next_metadata.availability = WeightAvailabilityState::READY;
    next_metadata.residency = observed_residency;
    next_metadata.observed_hot_ratio = observed_hot_ratio;
    next_metadata.operation_id.reset();
    ++next_metadata.metadata_generation;
    const uint64_t operation_time =
        std::max({revision->second.updated_at_ms,
                  operation->second.updated_at_ms, now_ms});
    next_metadata.updated_at_ms = operation_time;
    auto next_operation = operation->second;
    next_operation.updated_at_ms = operation_time;
    next_operation.processed_units = next_operation.total_units;
    next_operation.processed_bytes = next_operation.total_bytes;
    next_operation.cursor.clear();
    next_operation.message = kWeightOperationCompletedMessage;
    return WeightOperationMutation{
        .metadata =
            WeightMetadataMutation{
                .identity = revision->first,
                .previous = revision->second,
                .next = std::move(next_metadata),
            },
        .previous = operation->second,
        .next = std::move(next_operation),
    };
}

WeightMetadataStore::Result<WeightOperationMutation>
WeightMetadataStore::PrepareUpdateOperationProgress(
    uint64_t operation_id, uint64_t processed_units, uint64_t total_units,
    uint64_t processed_bytes, uint64_t total_bytes, std::string cursor,
    std::string message, WeightAvailabilityState observed_availability,
    WeightResidencyState observed_residency, double observed_hot_ratio,
    uint64_t now_ms) const {
    if (operation_id == 0 || total_units == 0 || total_bytes == 0 ||
        processed_units > total_units || processed_bytes > total_bytes ||
        (!cursor.empty() && !IsValidWeightComponent(cursor)) ||
        (!message.empty() && (IsWeightOperationTerminal(message) ||
                              !IsValidWeightComponent(message))) ||
        (observed_availability != WeightAvailabilityState::READY &&
         observed_availability != WeightAvailabilityState::DEGRADED)) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    std::lock_guard lock(mutex_);
    const auto operation = operations_.find(operation_id);
    if (operation == operations_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    const auto revision = revisions_.find(operation->second.identity);
    if (revision == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    if (!revision->second.operation_id.has_value() ||
        *revision->second.operation_id != operation_id ||
        IsWeightOperationTerminal(operation->second.message)) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if (total_units != operation->second.total_units ||
        total_bytes != operation->second.total_bytes ||
        processed_units < operation->second.processed_units ||
        processed_bytes < operation->second.processed_bytes ||
        (processed_units == operation->second.processed_units &&
         processed_bytes == operation->second.processed_bytes &&
         cursor != operation->second.cursor)) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    auto next_operation = operation->second;
    auto next_metadata = revision->second;
    next_metadata.availability = observed_availability;
    next_metadata.residency = observed_residency;
    next_metadata.observed_hot_ratio = observed_hot_ratio;
    if ((revision->second.availability != observed_availability &&
         !IsValidWeightAvailabilityTransition(revision->second.availability,
                                              observed_availability)) ||
        !ValidateWeightRevisionMetadata(next_metadata).ok()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    const bool metadata_unchanged =
        revision->second.availability == observed_availability &&
        revision->second.residency == observed_residency &&
        revision->second.observed_hot_ratio == observed_hot_ratio;
    const bool unchanged =
        metadata_unchanged &&
        next_operation.processed_units == processed_units &&
        next_operation.total_units == total_units &&
        next_operation.processed_bytes == processed_bytes &&
        next_operation.total_bytes == total_bytes &&
        next_operation.cursor == cursor &&
        (message.empty() || next_operation.message == message);
    if (unchanged) {
        return MakeNoOpOperationMutation(revision->first, revision->second,
                                         operation->second);
    }
    next_operation.processed_units = processed_units;
    next_operation.total_units = total_units;
    next_operation.processed_bytes = processed_bytes;
    next_operation.total_bytes = total_bytes;
    next_operation.cursor = std::move(cursor);
    if (!message.empty()) {
        next_operation.message = std::move(message);
    }
    next_operation.updated_at_ms =
        std::max(next_operation.updated_at_ms, now_ms);
    if (!metadata_unchanged) {
        if (!CanAdvanceWeightMetadataGeneration(
                next_metadata.metadata_generation)) {
            return tl::make_unexpected(
                WeightManagementError::GENERATION_EXHAUSTED);
        }
        ++next_metadata.metadata_generation;
        next_metadata.updated_at_ms =
            std::max(next_metadata.updated_at_ms, now_ms);
        next_operation.fenced_metadata_generation =
            next_metadata.metadata_generation;
    }
    return WeightOperationMutation{
        .metadata =
            WeightMetadataMutation{
                .identity = revision->first,
                .previous = revision->second,
                .next = std::move(next_metadata),
                .no_op = false,
            },
        .previous = operation->second,
        .next = std::move(next_operation),
        .no_op = false,
    };
}

WeightMetadataStore::Result<WeightOperationMutation>
WeightMetadataStore::PrepareRecordOperationError(uint64_t operation_id,
                                                 std::string message,
                                                 uint64_t now_ms) const {
    if (operation_id == 0 || IsWeightOperationTerminal(message) ||
        !IsValidWeightComponent(message)) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    std::lock_guard lock(mutex_);
    const auto operation = operations_.find(operation_id);
    if (operation == operations_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    const auto revision = revisions_.find(operation->second.identity);
    if (revision == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    if (!revision->second.operation_id.has_value() ||
        *revision->second.operation_id != operation_id ||
        IsWeightOperationTerminal(operation->second.message)) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if (operation->second.message == message) {
        return MakeNoOpOperationMutation(revision->first, revision->second,
                                         operation->second);
    }
    auto next_operation = operation->second;
    next_operation.message = std::move(message);
    next_operation.updated_at_ms =
        std::max(next_operation.updated_at_ms, now_ms);
    return WeightOperationMutation{
        .metadata =
            WeightMetadataMutation{
                .identity = revision->first,
                .previous = revision->second,
                .next = revision->second,
            },
        .previous = operation->second,
        .next = std::move(next_operation),
    };
}

WeightMetadataStore::Result<WeightResidencyOperation>
WeightMetadataStore::Publish(const WeightOperationMutation& mutation) {
    std::lock_guard lock(mutex_);
    const auto current = revisions_.find(mutation.metadata.identity);
    if (!mutation.previous.has_value() &&
        mutation.metadata.previous.has_value() && current != revisions_.end() &&
        current->second != *mutation.metadata.previous &&
        mutation.next.has_value()) {
        std::optional<uint64_t> nearest;
        if (CountActiveLeasesLocked(
                current->second, mutation.next->started_at_ms, &nearest) != 0) {
            return tl::make_unexpected(WeightManagementError::BUSY);
        }
    }
    if (!mutation.metadata.previous.has_value() ||
        current == revisions_.end() ||
        current->second != *mutation.metadata.previous) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    if (mutation.no_op) {
        if (!mutation.next.has_value()) {
            return tl::make_unexpected(WeightManagementError::NOT_FOUND);
        }
        return *mutation.next;
    }
    if (!mutation.metadata.next.has_value() || !mutation.next.has_value()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    const auto operation = operations_.find(mutation.next->operation_id);
    if (mutation.previous.has_value()) {
        if (operation == operations_.end() ||
            operation->second != *mutation.previous) {
            return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
        }
    } else if (operation != operations_.end()) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if (!mutation.previous.has_value() &&
        mutation.next->operation_id == std::numeric_limits<uint64_t>::max()) {
        return tl::make_unexpected(WeightManagementError::GENERATION_EXHAUSTED);
    }
    revisions_[mutation.metadata.identity] = *mutation.metadata.next;
    operations_[mutation.next->operation_id] = *mutation.next;
    if (!mutation.previous.has_value()) {
        next_operation_id_ =
            std::max(next_operation_id_, mutation.next->operation_id + 1);
    }
    return *mutation.next;
}

WeightMetadataStore::Result<WeightResidencyOperation>
WeightMetadataStore::QueryOperation(uint64_t operation_id) const {
    if (operation_id == 0) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    std::lock_guard lock(mutex_);
    const auto operation = operations_.find(operation_id);
    if (operation == operations_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    return operation->second;
}

WeightMetadataStore::Result<WeightMetadataMutation>
WeightMetadataStore::PrepareDelete(const DeleteWeightRevisionRequest& request,
                                   uint64_t now_ms,
                                   bool allow_active_upsert) const {
    std::lock_guard lock(mutex_);
    return PrepareDeleteLocked(request, now_ms, false, allow_active_upsert);
}

WeightMetadataStore::Result<WeightOperationMutation>
WeightMetadataStore::PrepareCancelOperationForDelete(
    const DeleteWeightRevisionRequest& request, uint64_t now_ms,
    bool allow_active_upsert) const {
    std::lock_guard lock(mutex_);
    auto metadata =
        PrepareDeleteLocked(request, now_ms, true, allow_active_upsert);
    if (!metadata) {
        return tl::make_unexpected(metadata.error());
    }
    if (!metadata->previous->operation_id.has_value()) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    const auto operation = operations_.find(*metadata->previous->operation_id);
    if (metadata->no_op || operation == operations_.end() ||
        IsWeightOperationTerminal(operation->second.message)) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    auto cancelled = operation->second;
    cancelled.message = kWeightOperationCancelledMessage;
    cancelled.updated_at_ms = std::max(cancelled.updated_at_ms, now_ms);
    return WeightOperationMutation{
        .metadata = std::move(*metadata),
        .previous = operation->second,
        .next = std::move(cancelled),
    };
}

WeightMetadataStore::Result<WeightMetadataMutation>
WeightMetadataStore::PrepareDeleteLocked(
    const DeleteWeightRevisionRequest& request, uint64_t now_ms,
    bool cancel_operation, bool allow_active_upsert) const {
    if (!ValidateWeightRevisionIdentity(request.identity).ok() ||
        request.expected_metadata_generation == 0) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    const auto revision = revisions_.find(request.identity);
    if (revision == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    const auto lineage =
        lineages_.find(ToWeightLineageIdentity(request.identity));
    if (!allow_active_upsert && lineage != lineages_.end() &&
        lineage->second.latest_claim.has_value() &&
        !IsTerminalWeightUpsertPhase(lineage->second.latest_claim->phase) &&
        (lineage->second.latest_claim->base_identity == request.identity ||
         lineage->second.latest_claim->target_identity == request.identity)) {
        return tl::make_unexpected(WeightManagementError::BUSY);
    }
    if (revision->second.availability == WeightAvailabilityState::DELETED) {
        if (!MatchesIdempotentRetryGeneration(
                revision->second.metadata_generation,
                request.expected_metadata_generation)) {
            return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
        }
        return WeightMetadataMutation{
            .identity = request.identity,
            .previous = revision->second,
            .next = revision->second,
            .no_op = true,
        };
    }
    if (revision->second.availability == WeightAvailabilityState::DELETING) {
        if (!MatchesIdempotentRetryGeneration(
                revision->second.metadata_generation,
                request.expected_metadata_generation)) {
            return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
        }
        return WeightMetadataMutation{
            .identity = request.identity,
            .previous = revision->second,
            .next = revision->second,
            .no_op = true,
        };
    }
    if (revision->second.metadata_generation !=
        request.expected_metadata_generation) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    std::optional<uint64_t> nearest;
    if (CountActiveLeasesLocked(revision->second, now_ms, &nearest) != 0) {
        return tl::make_unexpected(WeightManagementError::BUSY);
    }
    if (!cancel_operation && revision->second.operation_id.has_value()) {
        return tl::make_unexpected(WeightManagementError::BUSY);
    }
    if (revision->second.availability != WeightAvailabilityState::READY &&
        revision->second.availability != WeightAvailabilityState::DEGRADED) {
        return tl::make_unexpected(WeightManagementError::NOT_READY);
    }
    if (!CanAdvanceWeightMetadataGeneration(
            revision->second.metadata_generation)) {
        return tl::make_unexpected(WeightManagementError::GENERATION_EXHAUSTED);
    }
    auto next = revision->second;
    next.availability = WeightAvailabilityState::DELETING;
    next.operation_id.reset();
    ++next.metadata_generation;
    next.updated_at_ms = std::max(next.updated_at_ms, now_ms);
    return WeightMetadataMutation{
        .identity = request.identity,
        .previous = revision->second,
        .next = std::move(next),
    };
}

WeightMetadataStore::Result<WeightMetadataMutation>
WeightMetadataStore::PrepareFinishDelete(const WeightRevisionIdentity& identity,
                                         uint64_t expected_metadata_generation,
                                         uint64_t now_ms) const {
    std::lock_guard lock(mutex_);
    const auto revision = revisions_.find(identity);
    if (revision == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    if (revision->second.availability == WeightAvailabilityState::DELETED) {
        if (!MatchesIdempotentRetryGeneration(
                revision->second.metadata_generation,
                expected_metadata_generation)) {
            return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
        }
        return WeightMetadataMutation{
            .identity = identity,
            .previous = revision->second,
            .next = revision->second,
            .no_op = true,
        };
    }
    if (revision->second.metadata_generation != expected_metadata_generation) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    if (revision->second.availability != WeightAvailabilityState::DELETING) {
        return tl::make_unexpected(WeightManagementError::CONFLICT);
    }
    if (!CanAdvanceWeightMetadataGeneration(expected_metadata_generation)) {
        return tl::make_unexpected(WeightManagementError::GENERATION_EXHAUSTED);
    }
    auto next = revision->second;
    next.availability = WeightAvailabilityState::DELETED;
    next.committed_cold_replicas.clear();
    next.residency = WeightResidencyState::ABSENT;
    next.observed_hot_ratio = 0.0;
    next.operation_id.reset();
    ++next.metadata_generation;
    next.updated_at_ms = std::max(next.updated_at_ms, now_ms);
    return WeightMetadataMutation{
        .identity = identity,
        .previous = revision->second,
        .next = std::move(next),
    };
}

WeightMetadataStore::Result<WeightMetadataMutation>
WeightMetadataStore::PrepareReconcile(const WeightRevisionIdentity& identity,
                                      uint64_t expected_metadata_generation,
                                      WeightAvailabilityState availability,
                                      WeightResidencyState residency,
                                      double observed_hot_ratio,
                                      uint64_t now_ms) const {
    std::lock_guard lock(mutex_);
    const auto revision = revisions_.find(identity);
    if (revision == revisions_.end()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    if (revision->second.metadata_generation != expected_metadata_generation) {
        return tl::make_unexpected(WeightManagementError::STALE_GENERATION);
    }
    if (revision->second.operation_id.has_value() ||
        revision->second.availability == WeightAvailabilityState::DELETING ||
        revision->second.availability == WeightAvailabilityState::DELETED) {
        return tl::make_unexpected(WeightManagementError::BUSY);
    }
    if (revision->second.availability != availability &&
        !IsValidWeightAvailabilityTransition(revision->second.availability,
                                             availability)) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    if ((availability != WeightAvailabilityState::READY &&
         availability != WeightAvailabilityState::DEGRADED) ||
        residency == WeightResidencyState::UNKNOWN ||
        !std::isfinite(observed_hot_ratio) || observed_hot_ratio < 0.0 ||
        observed_hot_ratio > 1.0) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    if (revision->second.availability == availability &&
        revision->second.residency == residency &&
        revision->second.observed_hot_ratio == observed_hot_ratio) {
        return WeightMetadataMutation{
            .identity = identity,
            .previous = revision->second,
            .next = revision->second,
            .no_op = true,
        };
    }
    if (!CanAdvanceWeightMetadataGeneration(expected_metadata_generation)) {
        return tl::make_unexpected(WeightManagementError::GENERATION_EXHAUSTED);
    }
    auto next = revision->second;
    next.availability = availability;
    next.residency = residency;
    next.observed_hot_ratio = observed_hot_ratio;
    ++next.metadata_generation;
    next.updated_at_ms = std::max(next.updated_at_ms, now_ms);
    if (!ValidateWeightRevisionMetadata(next).ok()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    return WeightMetadataMutation{
        .identity = identity,
        .previous = revision->second,
        .next = std::move(next),
    };
}

bool WeightMetadataStore::IsManagedGroup(
    const std::string& payload_group_id) const {
    std::lock_guard lock(mutex_);
    return group_index_.contains(payload_group_id);
}

bool WeightMetadataStore::AllowsGroupMemberMutation(
    const std::string& payload_group_id) const {
    std::lock_guard lock(mutex_);
    const auto group = group_index_.find(payload_group_id);
    if (group == group_index_.end()) {
        return true;
    }
    const auto revision = revisions_.find(group->second);
    return revision != revisions_.end() &&
           revision->second.availability == WeightAvailabilityState::IMPORTING;
}

bool WeightMetadataStore::HasActiveUpsertClaim(
    const WeightRevisionIdentity& identity) const {
    std::lock_guard lock(mutex_);
    const auto lineage = lineages_.find(ToWeightLineageIdentity(identity));
    return lineage != lineages_.end() &&
           lineage->second.latest_claim.has_value() &&
           !IsTerminalWeightUpsertPhase(lineage->second.latest_claim->phase) &&
           (lineage->second.latest_claim->base_identity == identity ||
            lineage->second.latest_claim->target_identity == identity);
}

bool WeightMetadataStore::IsWeightRevisionMutationFenced(
    const WeightRevisionIdentity& identity) const {
    std::lock_guard lock(mutex_);
    const auto lineage = lineages_.find(ToWeightLineageIdentity(identity));
    return lineage != lineages_.end() &&
           IsBaseLeaseFenced(lineage->second, identity);
}

WeightMetadataSnapshot WeightMetadataStore::ExportSnapshot() const {
    std::lock_guard lock(mutex_);
    WeightMetadataSnapshot snapshot{
        .schema_version = kWeightMetadataSchemaVersion,
        .metadata = {},
        .leases = {},
        .operations = {},
        .next_lease_id = next_lease_id_,
        .next_operation_id = next_operation_id_,
    };
    snapshot.metadata.reserve(revisions_.size());
    for (const auto& [identity, metadata] : revisions_) {
        static_cast<void>(identity);
        snapshot.metadata.push_back(metadata);
    }
    snapshot.leases.reserve(leases_.size());
    for (const auto& [lease_id, lease] : leases_) {
        static_cast<void>(lease_id);
        snapshot.leases.push_back(lease);
    }
    std::sort(snapshot.leases.begin(), snapshot.leases.end(),
              [](const auto& lhs, const auto& rhs) {
                  return lhs.lease_id < rhs.lease_id;
              });
    snapshot.operations.reserve(operations_.size());
    for (const auto& [operation_id, operation] : operations_) {
        static_cast<void>(operation_id);
        snapshot.operations.push_back(operation);
    }
    std::sort(snapshot.operations.begin(), snapshot.operations.end(),
              [](const auto& lhs, const auto& rhs) {
                  return lhs.operation_id < rhs.operation_id;
              });
    if (!lineages_.empty()) {
        snapshot.lineages = std::vector<WeightLineageMetadata>{};
        snapshot.lineages.value().reserve(lineages_.size());
        for (const auto& [identity, lineage] : lineages_) {
            static_cast<void>(identity);
            snapshot.lineages.value().push_back(lineage);
        }
    }
    return snapshot;
}

tl::expected<void, WeightManagementError> ValidateWeightMetadataSnapshot(
    const WeightMetadataSnapshot& snapshot) {
    if (snapshot.schema_version != kWeightMetadataSchemaVersion ||
        snapshot.next_lease_id == 0 || snapshot.next_operation_id == 0) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }

    std::map<WeightRevisionIdentity, const WeightRevisionMetadata*> revisions;
    std::set<std::string_view> group_index;
    for (const auto& metadata : snapshot.metadata) {
        if (!ValidateWeightRevisionMetadata(metadata).ok() ||
            !IsValidWeightComponent(metadata.manifest.payload_group_id) ||
            !revisions.emplace(metadata.identity, &metadata).second ||
            !group_index.emplace(metadata.manifest.payload_group_id).second) {
            return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
        }
    }

    uint64_t max_lease_id = 0;
    std::unordered_set<uint64_t> leases;
    for (const auto& lease : snapshot.leases) {
        const auto revision = revisions.find(lease.identity);
        if (lease.lease_id == 0 ||
            !ValidateWeightRevisionIdentity(lease.identity).ok() ||
            !IsValidWeightComponent(lease.holder) || lease.expires_at_ms == 0 ||
            lease.fenced_metadata_generation == 0 ||
            revision == revisions.end() ||
            (revision->second->availability != WeightAvailabilityState::READY &&
             revision->second->availability !=
                 WeightAvailabilityState::DEGRADED) ||
            lease.fenced_metadata_generation >
                revision->second->metadata_generation ||
            !leases.emplace(lease.lease_id).second) {
            return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
        }
        max_lease_id = std::max(max_lease_id, lease.lease_id);
    }
    if (snapshot.next_lease_id <= max_lease_id) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }

    uint64_t max_operation_id = 0;
    std::unordered_set<uint64_t> operations;
    for (const auto& operation : snapshot.operations) {
        const auto revision = revisions.find(operation.identity);
        const bool completed =
            operation.message == kWeightOperationCompletedMessage;
        const bool cancelled =
            operation.message == kWeightOperationCancelledMessage;
        if (operation.operation_id == 0 ||
            !ValidateWeightRevisionIdentity(operation.identity).ok() ||
            !IsValidWeightOperationShape(operation) ||
            operation.fenced_metadata_generation == 0 ||
            operation.updated_at_ms < operation.started_at_ms ||
            revision == revisions.end() ||
            operation.total_units != revision->second->affinity_count ||
            operation.total_bytes != revision->second->manifest.logical_bytes ||
            (completed &&
             (revision->second->operation_id == operation.operation_id ||
              operation.processed_units != operation.total_units ||
              operation.processed_bytes != operation.total_bytes ||
              !operation.cursor.empty())) ||
            (!completed && !cancelled &&
             (!revision->second->operation_id.has_value() ||
              *revision->second->operation_id != operation.operation_id ||
              revision->second->metadata_generation !=
                  operation.fenced_metadata_generation)) ||
            (completed &&
             (operation.fenced_metadata_generation ==
                  std::numeric_limits<uint64_t>::max() ||
              revision->second->metadata_generation <=
                  operation.fenced_metadata_generation ||
              (revision->second->metadata_generation ==
                   operation.fenced_metadata_generation + 1 &&
               (revision->second->operation_id.has_value() ||
                revision->second->residency != operation.target_residency)))) ||
            (cancelled && (revision->second->metadata_generation <=
                               operation.fenced_metadata_generation ||
                           (revision->second->availability !=
                                WeightAvailabilityState::DELETING &&
                            revision->second->availability !=
                                WeightAvailabilityState::DELETED) ||
                           revision->second->operation_id.has_value())) ||
            !operations.emplace(operation.operation_id).second) {
            return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
        }
        max_operation_id = std::max(max_operation_id, operation.operation_id);
    }
    if (snapshot.next_operation_id <= max_operation_id) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    for (const auto& [identity, metadata] : revisions) {
        static_cast<void>(identity);
        if (metadata->operation_id.has_value() &&
            !operations.contains(*metadata->operation_id)) {
            return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
        }
    }

    std::set<WeightLineageIdentity> lineages;
    if (snapshot.schema_version >= 3 && snapshot.lineages.has_value()) {
        for (const auto& lineage : snapshot.lineages.value()) {
            if (!ValidateWeightLineageMetadata(lineage).ok() ||
                !lineages.emplace(lineage.identity).second) {
                return tl::make_unexpected(
                    WeightManagementError::INVALID_ARGUMENT);
            }
        }
    }
    return {};
}

WeightMetadataStore::Result<void> WeightMetadataStore::RestoreSnapshot(
    const WeightMetadataSnapshot& snapshot) {
    auto validated = ValidateWeightMetadataSnapshot(snapshot);
    if (!validated) {
        return validated;
    }
    std::map<WeightRevisionIdentity, WeightRevisionMetadata> revisions;
    std::map<std::string, WeightRevisionIdentity> group_index;
    std::unordered_map<uint64_t, WeightRevisionLease> leases;
    std::unordered_map<uint64_t, WeightResidencyOperation> operations;
    for (const auto& metadata : snapshot.metadata) {
        revisions.emplace(metadata.identity, metadata);
        group_index.emplace(metadata.manifest.payload_group_id,
                            metadata.identity);
    }
    for (const auto& lease : snapshot.leases) {
        leases.emplace(lease.lease_id, lease);
    }
    for (const auto& operation : snapshot.operations) {
        operations.emplace(operation.operation_id, operation);
    }
    std::map<WeightLineageIdentity, WeightLineageMetadata> lineages;
    if (snapshot.schema_version >= 3 && snapshot.lineages.has_value()) {
        for (const auto& lineage : snapshot.lineages.value()) {
            lineages.emplace(lineage.identity, lineage);
        }
    }

    std::lock_guard lock(mutex_);
    revisions_ = std::move(revisions);
    group_index_ = std::move(group_index);
    leases_ = std::move(leases);
    operations_ = std::move(operations);
    lineages_ = std::move(lineages);
    next_lease_id_ = snapshot.next_lease_id;
    next_operation_id_ = snapshot.next_operation_id;
    return {};
}

void WeightMetadataStore::Clear() {
    std::lock_guard lock(mutex_);
    revisions_.clear();
    group_index_.clear();
    leases_.clear();
    operations_.clear();
    lineages_.clear();
    next_lease_id_ = 1;
    next_operation_id_ = 1;
}

std::string WeightMetadataStore::MakePageToken(
    const WeightRevisionIdentity& identity) {
    return identity.revision + kPageTokenSeparator +
           std::to_string(identity.weight_generation);
}

WeightMetadataStore::Result<std::pair<std::string, uint64_t>>
WeightMetadataStore::ParsePageToken(const std::string& page_token) {
    const auto separator = page_token.rfind(kPageTokenSeparator);
    if (separator == std::string::npos || separator == 0 ||
        separator + 1 == page_token.size()) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    uint64_t generation = 0;
    const auto value = std::string_view(page_token).substr(separator + 1);
    const auto [end, error] =
        std::from_chars(value.data(), value.data() + value.size(), generation);
    if (error != std::errc() || end != value.data() + value.size() ||
        generation == 0) {
        return tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT);
    }
    return std::make_pair(page_token.substr(0, separator), generation);
}

uint64_t WeightMetadataStore::AddTtl(uint64_t now_ms, uint64_t ttl_ms) {
    if (ttl_ms > std::numeric_limits<uint64_t>::max() - now_ms) {
        return std::numeric_limits<uint64_t>::max();
    }
    return now_ms + ttl_ms;
}

uint64_t WeightMetadataStore::CountActiveLeasesLocked(
    const WeightRevisionMetadata& metadata, uint64_t now_ms,
    std::optional<uint64_t>* nearest) const {
    uint64_t count = 0;
    for (const auto& [lease_id, lease] : leases_) {
        static_cast<void>(lease_id);
        if (lease.identity != metadata.identity ||
            lease.fenced_metadata_generation > metadata.metadata_generation ||
            lease.expires_at_ms <= now_ms) {
            continue;
        }
        ++count;
        if (!nearest->has_value() || lease.expires_at_ms < **nearest) {
            *nearest = lease.expires_at_ms;
        }
    }
    return count;
}

}  // namespace mooncake
