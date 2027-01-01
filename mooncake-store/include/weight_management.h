#pragma once

#include <cstdint>
#include <cmath>
#include <limits>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include "tenant_id.h"
#include "ylt/struct_pack.hpp"

namespace mooncake {

enum class WeightAvailabilityState : uint8_t {
    IMPORTING = 0,
    READY = 1,
    DEGRADED = 2,
    DELETING = 3,
    DELETED = 4,
};

enum class WeightResidencyState : uint8_t {
    UNKNOWN = 0,
    HOT = 1,
    COLD = 2,
    MIXED = 3,
    ABSENT = 4,
};

enum class WeightMigrationMode : uint8_t {
    PINNED = 0,
    MANUAL = 1,
    AUTO = 2,
};

inline std::optional<WeightResidencyState> ParseWeightResidencyTarget(
    std::string_view value) {
    if (value == "hot") {
        return WeightResidencyState::HOT;
    }
    if (value == "cold") {
        return WeightResidencyState::COLD;
    }
    if (value == "mixed") {
        return WeightResidencyState::MIXED;
    }
    return std::nullopt;
}

inline std::optional<WeightMigrationMode> ParseWeightMigrationMode(
    std::string_view value) {
    if (value == "pinned") {
        return WeightMigrationMode::PINNED;
    }
    if (value == "manual") {
        return WeightMigrationMode::MANUAL;
    }
    if (value == "auto") {
        return WeightMigrationMode::AUTO;
    }
    return std::nullopt;
}

inline std::string_view WeightResidencyTargetName(
    WeightResidencyState residency) {
    switch (residency) {
        case WeightResidencyState::HOT:
            return "hot";
        case WeightResidencyState::COLD:
            return "cold";
        case WeightResidencyState::MIXED:
            return "mixed";
        default:
            return "unknown";
    }
}

inline std::string_view WeightMigrationModeName(WeightMigrationMode mode) {
    switch (mode) {
        case WeightMigrationMode::PINNED:
            return "pinned";
        case WeightMigrationMode::MANUAL:
            return "manual";
        case WeightMigrationMode::AUTO:
            return "auto";
    }
    return "unknown";
}

enum class WeightOperationKind : uint8_t {
    MIGRATING = 0,
    REPAIRING = 1,
};

inline constexpr bool IsValidWeightAvailabilityState(
    WeightAvailabilityState state) {
    return state == WeightAvailabilityState::IMPORTING ||
           state == WeightAvailabilityState::READY ||
           state == WeightAvailabilityState::DEGRADED ||
           state == WeightAvailabilityState::DELETING ||
           state == WeightAvailabilityState::DELETED;
}

inline constexpr bool IsValidWeightResidencyState(WeightResidencyState state) {
    return state == WeightResidencyState::UNKNOWN ||
           state == WeightResidencyState::HOT ||
           state == WeightResidencyState::COLD ||
           state == WeightResidencyState::MIXED ||
           state == WeightResidencyState::ABSENT;
}
enum class WeightUpsertMode : uint8_t {
    PUT_FIRST = 0,
    DELETE_FIRST = 1,
};

enum class WeightUpsertPhase : uint8_t {
    PREPARING_TARGET = 0,
    DELETING_BASE = 1,
    TARGET_IMPORTING = 2,
    RETIRING_BASE = 3,
    COMPLETED = 4,
    ABORTED = 5,
};

enum class WeightManagementError : uint8_t {
    INVALID_ARGUMENT = 1,
    NOT_FOUND = 2,
    CONFLICT = 3,
    STALE_GENERATION = 4,
    NOT_READY = 5,
    BUSY = 6,
    LEASE_EXPIRED = 7,
    GENERATION_EXHAUSTED = 8,
    DURABILITY_FAILED = 9,
    POLICY_UNSATISFIABLE = 10,
};

struct WeightRevisionIdentity {
    std::string tenant_id{"default"};
    std::string name_space;
    std::string resource_id;
    std::string revision;
    uint64_t weight_generation{0};

    friend bool operator==(const WeightRevisionIdentity&,
                           const WeightRevisionIdentity&) = default;
    friend bool operator<(const WeightRevisionIdentity& lhs,
                          const WeightRevisionIdentity& rhs) {
        return std::tie(lhs.tenant_id, lhs.name_space, lhs.resource_id,
                        lhs.revision, lhs.weight_generation) <
               std::tie(rhs.tenant_id, rhs.name_space, rhs.resource_id,
                        rhs.revision, rhs.weight_generation);
    }
};
YLT_REFL(WeightRevisionIdentity, tenant_id, name_space, resource_id, revision,
         weight_generation);

struct WeightLineageIdentity {
    std::string tenant_id{"default"};
    std::string name_space;
    std::string resource_id;
    std::string revision;

    friend bool operator==(const WeightLineageIdentity&,
                           const WeightLineageIdentity&) = default;
    friend bool operator<(const WeightLineageIdentity& lhs,
                          const WeightLineageIdentity& rhs) {
        return std::tie(lhs.tenant_id, lhs.name_space, lhs.resource_id,
                        lhs.revision) < std::tie(rhs.tenant_id, rhs.name_space,
                                                 rhs.resource_id, rhs.revision);
    }
};
YLT_REFL(WeightLineageIdentity, tenant_id, name_space, resource_id, revision);

inline WeightLineageIdentity ToWeightLineageIdentity(
    const WeightRevisionIdentity& identity) {
    return WeightLineageIdentity{
        .tenant_id = identity.tenant_id,
        .name_space = identity.name_space,
        .resource_id = identity.resource_id,
        .revision = identity.revision,
    };
}

struct WeightManifestReference {
    std::string manifest_key;
    std::string manifest_sha256;
    std::string payload_group_id;
    std::string payload_keys_sha256;
    uint64_t payload_count{0};
    uint64_t logical_bytes{0};

    friend bool operator==(const WeightManifestReference&,
                           const WeightManifestReference&) = default;
};
YLT_REFL(WeightManifestReference, manifest_key, manifest_sha256,
         payload_group_id, payload_keys_sha256, payload_count, logical_bytes);

struct WeightStoragePolicy {
    WeightResidencyState preferred_residency{WeightResidencyState::MIXED};
    double mixed_hot_ratio{0.5};
    WeightMigrationMode migration_mode{WeightMigrationMode::AUTO};

    friend bool operator==(const WeightStoragePolicy&,
                           const WeightStoragePolicy&) = default;
};
YLT_REFL(WeightStoragePolicy, preferred_residency, mixed_hot_ratio,
         migration_mode);

struct WeightAffinityMappingEntry {
    std::string key;
    uint64_t size{0};
    std::string affinity_id;

    friend bool operator==(const WeightAffinityMappingEntry&,
                           const WeightAffinityMappingEntry&) = default;
};
YLT_REFL(WeightAffinityMappingEntry, key, size, affinity_id);

std::string ComputeWeightAffinityMappingSha256(
    const std::vector<WeightAffinityMappingEntry>& entries);

struct WeightAffinitySummary {
    uint64_t affinity_count{0};
    std::string affinity_digest;

    friend bool operator==(const WeightAffinitySummary&,
                           const WeightAffinitySummary&) = default;
};
YLT_REFL(WeightAffinitySummary, affinity_count, affinity_digest);

inline bool IsValidWeightPayloadLayout(
    const std::vector<WeightAffinityMappingEntry>& layout,
    uint64_t payload_count, uint64_t logical_bytes,
    const WeightAffinitySummary& summary) {
    if (layout.empty()) return true;
    uint64_t bytes = 0;
    std::set<std::string> affinities;
    for (const auto& entry : layout) {
        if (entry.size > std::numeric_limits<uint64_t>::max() - bytes)
            return false;
        bytes += entry.size;
        affinities.insert(entry.affinity_id);
    }
    return layout.size() == payload_count && bytes == logical_bytes &&
           affinities.size() == summary.affinity_count &&
           ComputeWeightAffinityMappingSha256(layout) ==
               summary.affinity_digest;
}

// Durable proof of a committed managed disk replica, independent of its
// process-local route. The original reservation remains stable across reattach.
struct WeightColdReplicaToken {
    std::string key;
    uint64_t size{0};
    std::pair<uint64_t, uint64_t> writer;
    std::pair<uint64_t, uint64_t> original_owner;
    uint64_t reservation{0};
    std::optional<uint64_t> checksum;
    std::string affinity_id;
    std::pair<uint64_t, uint64_t> current_owner;

    friend bool operator==(const WeightColdReplicaToken&,
                           const WeightColdReplicaToken&) = default;
};
YLT_REFL(WeightColdReplicaToken, key, size, writer, original_owner, reservation,
         checksum, affinity_id, current_owner);

struct WeightRevisionMetadata {
    WeightRevisionIdentity identity;
    WeightManifestReference manifest;
    WeightStoragePolicy policy;
    WeightAvailabilityState availability{WeightAvailabilityState::IMPORTING};
    WeightResidencyState residency{WeightResidencyState::UNKNOWN};
    std::optional<uint64_t> operation_id;
    uint64_t affinity_count{0};
    std::string affinity_digest;
    double observed_hot_ratio{0.0};
    uint64_t metadata_generation{1};
    uint64_t created_at_ms{0};
    uint64_t updated_at_ms{0};
    uint64_t last_accessed_at_ms{0};

    // The declared physical layout is retained only until import commits.
    std::vector<WeightAffinityMappingEntry> import_layout;
    std::vector<WeightColdReplicaToken> committed_cold_replicas;

    friend bool operator==(const WeightRevisionMetadata&,
                           const WeightRevisionMetadata&) = default;
};
YLT_REFL(WeightRevisionMetadata, identity, manifest, policy, availability,
         residency, operation_id, affinity_count, affinity_digest,
         observed_hot_ratio, metadata_generation, created_at_ms, updated_at_ms,
         last_accessed_at_ms, import_layout, committed_cold_replicas);

struct WeightRevisionLease {
    uint64_t lease_id{0};
    WeightRevisionIdentity identity;
    std::string holder;
    uint64_t expires_at_ms{0};
    uint64_t fenced_metadata_generation{0};

    friend bool operator==(const WeightRevisionLease&,
                           const WeightRevisionLease&) = default;
};
YLT_REFL(WeightRevisionLease, lease_id, identity, holder, expires_at_ms,
         fenced_metadata_generation);

// Persisted completion sentinel shared by live queries, snapshots and replay.
// Keep this value stable: message is part of the existing wire contract.
inline constexpr char kWeightOperationCompletedMessage[] = "completed";
inline constexpr char kWeightOperationCancelledMessage[] = "cancelled";

inline bool IsWeightOperationTerminal(const std::string& message) {
    return message == kWeightOperationCompletedMessage ||
           message == kWeightOperationCancelledMessage;
}

struct WeightResidencyOperation {
    uint64_t operation_id{0};
    WeightRevisionIdentity identity;
    WeightOperationKind kind{WeightOperationKind::MIGRATING};
    WeightResidencyState target_residency{WeightResidencyState::UNKNOWN};
    std::optional<double> target_hot_ratio;
    uint64_t fenced_metadata_generation{0};
    uint64_t started_at_ms{0};
    uint64_t updated_at_ms{0};
    uint64_t processed_units{0};
    uint64_t total_units{0};
    uint64_t processed_bytes{0};
    uint64_t total_bytes{0};
    std::string cursor;
    std::string message;

    friend bool operator==(const WeightResidencyOperation&,
                           const WeightResidencyOperation&) = default;
};
YLT_REFL(WeightResidencyOperation, operation_id, identity, kind,
         target_residency, target_hot_ratio, fenced_metadata_generation,
         started_at_ms, updated_at_ms, processed_units, total_units,
         processed_bytes, total_bytes, cursor, message);

struct WeightRevisionView {
    WeightRevisionMetadata metadata;
    uint64_t active_lease_count{0};
    std::optional<uint64_t> nearest_lease_expiry_ms;
};
YLT_REFL(WeightRevisionView, metadata, active_lease_count,
         nearest_lease_expiry_ms);

struct BeginWeightImportRequest {
    WeightRevisionIdentity identity;
    std::string payload_group_id;
    uint64_t expected_payload_count{0};
    uint64_t expected_logical_bytes{0};
    std::optional<WeightStoragePolicy> policy;
    WeightAffinitySummary affinity_summary;
    std::vector<WeightAffinityMappingEntry> payload_layout;
};
YLT_REFL(BeginWeightImportRequest, identity, payload_group_id,
         expected_payload_count, expected_logical_bytes, policy,
         affinity_summary, payload_layout);

struct WeightUpsertImportSummary {
    std::string payload_group_id;
    uint64_t expected_payload_count{0};
    uint64_t expected_logical_bytes{0};
    std::optional<WeightStoragePolicy> policy;
    WeightAffinitySummary affinity_summary;
    std::vector<WeightAffinityMappingEntry> payload_layout;

    friend bool operator==(const WeightUpsertImportSummary&,
                           const WeightUpsertImportSummary&) = default;
};
YLT_REFL(WeightUpsertImportSummary, payload_group_id, expected_payload_count,
         expected_logical_bytes, policy, affinity_summary, payload_layout);

struct WeightUpsertClaim {
    std::string request_id;
    WeightRevisionIdentity base_identity;
    WeightRevisionIdentity target_identity;
    WeightUpsertMode mode{WeightUpsertMode::PUT_FIRST};
    WeightUpsertPhase phase{WeightUpsertPhase::PREPARING_TARGET};
    uint64_t expected_base_metadata_generation{0};
    WeightUpsertImportSummary import;
    uint64_t created_at_ms{0};
    uint64_t updated_at_ms{0};
    std::string error;

    friend bool operator==(const WeightUpsertClaim&,
                           const WeightUpsertClaim&) = default;
};
YLT_REFL(WeightUpsertClaim, request_id, base_identity, target_identity, mode,
         phase, expected_base_metadata_generation, import, created_at_ms,
         updated_at_ms, error);

struct WeightLineageMetadata {
    WeightLineageIdentity identity;
    uint64_t lineage_metadata_generation{1};
    uint64_t committed_weight_generation{0};
    std::optional<WeightUpsertClaim> latest_claim;

    friend bool operator==(const WeightLineageMetadata&,
                           const WeightLineageMetadata&) = default;
};
YLT_REFL(WeightLineageMetadata, identity, lineage_metadata_generation,
         committed_weight_generation, latest_claim);

struct BeginWeightUpsertRequest {
    std::string request_id;
    WeightUpsertMode mode{WeightUpsertMode::PUT_FIRST};
    WeightRevisionIdentity base_identity;
    uint64_t expected_base_metadata_generation{0};
    WeightRevisionIdentity target_identity;
    BeginWeightImportRequest import;
};
YLT_REFL(BeginWeightUpsertRequest, request_id, mode, base_identity,
         expected_base_metadata_generation, target_identity, import);

struct CommitWeightUpsertRequest {
    std::string request_id;
    WeightRevisionIdentity base_identity;
    WeightRevisionIdentity target_identity;
};
YLT_REFL(CommitWeightUpsertRequest, request_id, base_identity, target_identity);

struct AbortWeightUpsertRequest {
    std::string request_id;
    WeightRevisionIdentity base_identity;
    WeightRevisionIdentity target_identity;
};
YLT_REFL(AbortWeightUpsertRequest, request_id, base_identity, target_identity);

struct GetWeightLineageRequest {
    WeightLineageIdentity identity;
};
YLT_REFL(GetWeightLineageRequest, identity);

struct CommitWeightImportRequest {
    WeightRevisionIdentity identity;
    uint64_t expected_metadata_generation{0};
    WeightManifestReference manifest;
};
YLT_REFL(CommitWeightImportRequest, identity, expected_metadata_generation,
         manifest);

struct AbortWeightImportRequest {
    WeightRevisionIdentity identity;
    uint64_t expected_metadata_generation{0};
};
YLT_REFL(AbortWeightImportRequest, identity, expected_metadata_generation);

struct GetWeightRevisionRequest {
    WeightRevisionIdentity identity;
};
YLT_REFL(GetWeightRevisionRequest, identity);

struct ListWeightRevisionsRequest {
    std::string tenant_id{"default"};
    std::string name_space;
    std::string resource_id;
    std::string page_token;
    uint32_t limit{100};
};
YLT_REFL(ListWeightRevisionsRequest, tenant_id, name_space, resource_id,
         page_token, limit);

struct ListWeightRevisionsResponse {
    std::vector<WeightRevisionView> revisions;
    std::string next_page_token;
};
YLT_REFL(ListWeightRevisionsResponse, revisions, next_page_token);

struct AcquireWeightRevisionLeaseRequest {
    WeightRevisionIdentity identity;
    uint64_t expected_metadata_generation{0};
    std::string holder;
    uint64_t ttl_ms{0};
};
YLT_REFL(AcquireWeightRevisionLeaseRequest, identity,
         expected_metadata_generation, holder, ttl_ms);

struct RenewWeightRevisionLeaseRequest {
    std::string tenant_id{"default"};
    uint64_t lease_id{0};
    uint64_t ttl_ms{0};
};
YLT_REFL(RenewWeightRevisionLeaseRequest, tenant_id, lease_id, ttl_ms);

struct ReleaseWeightRevisionLeaseRequest {
    std::string tenant_id{"default"};
    uint64_t lease_id{0};
};
YLT_REFL(ReleaseWeightRevisionLeaseRequest, tenant_id, lease_id);

struct StartWeightResidencyOperationRequest {
    WeightRevisionIdentity identity;
    uint64_t expected_metadata_generation{0};
    WeightResidencyState target_residency{WeightResidencyState::UNKNOWN};
    std::optional<double> mixed_hot_ratio;
};
YLT_REFL(StartWeightResidencyOperationRequest, identity,
         expected_metadata_generation, target_residency, mixed_hot_ratio);

struct UpdateWeightPolicyRequest {
    WeightRevisionIdentity identity;
    uint64_t expected_metadata_generation{0};
    WeightStoragePolicy policy;
};
YLT_REFL(UpdateWeightPolicyRequest, identity, expected_metadata_generation,
         policy);

struct QueryWeightOperationRequest {
    std::string tenant_id{"default"};
    uint64_t operation_id{0};
};
YLT_REFL(QueryWeightOperationRequest, tenant_id, operation_id);

struct ReconcileWeightRevisionRequest {
    WeightRevisionIdentity identity;
};
YLT_REFL(ReconcileWeightRevisionRequest, identity);

struct DeleteWeightRevisionRequest {
    WeightRevisionIdentity identity;
    uint64_t expected_metadata_generation{0};
};
YLT_REFL(DeleteWeightRevisionRequest, identity, expected_metadata_generation);

std::string ComputeWeightPayloadKeysSha256(
    const std::vector<std::string>& payload_keys);
std::string MakeWeightPayloadGroupId(const WeightRevisionIdentity& identity);
std::string MakeWeightRevisionMetadataKey(
    const WeightRevisionIdentity& identity);
std::string MakeWeightLineageMetadataKey(const WeightLineageIdentity& identity);
std::string MakeWeightLeaseMetadataKey(uint64_t lease_id);

class WeightValidationResult {
   public:
    static WeightValidationResult Success() { return WeightValidationResult(); }

    static WeightValidationResult Failure(std::string message) {
        return WeightValidationResult(std::move(message));
    }

    bool ok() const noexcept { return message_.empty(); }
    const std::string& message() const noexcept { return message_; }

   private:
    WeightValidationResult() = default;
    explicit WeightValidationResult(std::string message)
        : message_(std::move(message)) {}

    std::string message_;
};

inline bool IsValidWeightComponent(std::string_view value) {
    if (value.empty() || value.size() > 1024) {
        return false;
    }
    for (const unsigned char c : value) {
        if (c < 0x20 || c == 0x7f) {
            return false;
        }
    }
    return true;
}

inline std::string EncodeWeightPathSegment(std::string_view value) {
    constexpr char kHex[] = "0123456789ABCDEF";
    std::string encoded;
    encoded.reserve(value.size());
    for (const unsigned char c : value) {
        const bool safe = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
                          (c >= '0' && c <= '9') || c == '-' || c == '_' ||
                          c == '.' || c == '~';
        if (safe) {
            encoded.push_back(static_cast<char>(c));
        } else {
            encoded.push_back('%');
            encoded.push_back(kHex[c >> 4]);
            encoded.push_back(kHex[c & 0x0f]);
        }
    }
    return encoded;
}

inline std::string MakeWeightManifestKey(
    const WeightRevisionIdentity& identity) {
    return "weights/" + EncodeWeightPathSegment(identity.name_space) + "/" +
           EncodeWeightPathSegment(identity.resource_id) + "/" +
           EncodeWeightPathSegment(identity.revision) + "/" +
           std::to_string(identity.weight_generation) + "/manifest";
}

inline bool IsValidSha256(std::string_view digest) {
    if (digest.size() != 64) {
        return false;
    }
    for (const char c : digest) {
        if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
            return false;
        }
    }
    return true;
}

inline WeightValidationResult ValidateWeightRevisionIdentity(
    const WeightRevisionIdentity& identity) {
    if (identity.tenant_id.empty() || !TenantId(identity.tenant_id).IsValid()) {
        return WeightValidationResult::Failure("invalid tenant_id");
    }
    if (!IsValidWeightComponent(identity.name_space)) {
        return WeightValidationResult::Failure("invalid namespace");
    }
    if (!IsValidWeightComponent(identity.resource_id)) {
        return WeightValidationResult::Failure("invalid resource_id");
    }
    if (!IsValidWeightComponent(identity.revision)) {
        return WeightValidationResult::Failure("invalid revision");
    }
    if (identity.weight_generation == 0) {
        return WeightValidationResult::Failure("invalid weight_generation");
    }
    return WeightValidationResult::Success();
}

inline WeightValidationResult ValidateWeightLineageIdentity(
    const WeightLineageIdentity& identity) {
    return ValidateWeightRevisionIdentity(WeightRevisionIdentity{
        .tenant_id = identity.tenant_id,
        .name_space = identity.name_space,
        .resource_id = identity.resource_id,
        .revision = identity.revision,
        .weight_generation = 1,
    });
}

inline bool IsTerminalWeightUpsertPhase(WeightUpsertPhase phase) {
    return phase == WeightUpsertPhase::COMPLETED ||
           phase == WeightUpsertPhase::ABORTED;
}

template <typename Import>
inline bool MatchesWeightImport(const WeightRevisionMetadata& metadata,
                                const Import& request) {
    return metadata.manifest.payload_group_id == request.payload_group_id &&
           metadata.manifest.payload_count == request.expected_payload_count &&
           metadata.manifest.logical_bytes == request.expected_logical_bytes &&
           metadata.policy == request.policy.value_or(WeightStoragePolicy{}) &&
           metadata.affinity_count == request.affinity_summary.affinity_count &&
           metadata.affinity_digest ==
               request.affinity_summary.affinity_digest &&
           (metadata.availability == WeightAvailabilityState::READY ||
            metadata.import_layout == request.payload_layout);
}

inline bool WeightUpsertImportFinished(WeightUpsertPhase phase) {
    return phase == WeightUpsertPhase::RETIRING_BASE ||
           IsTerminalWeightUpsertPhase(phase);
}

template <typename Request>
inline bool SameWeightUpsertRequest(const WeightUpsertClaim& claim,
                                    const Request& request) {
    const auto& import = request.import;
    bool layout_released;
    if constexpr (std::is_same_v<Request, WeightUpsertClaim>) {
        layout_released = WeightUpsertImportFinished(request.phase) &&
                          import.payload_layout.empty();
    } else {
        layout_released = WeightUpsertImportFinished(claim.phase) &&
                          claim.import.payload_layout.empty();
    }
    return claim.request_id == request.request_id &&
           claim.base_identity == request.base_identity &&
           claim.target_identity == request.target_identity &&
           claim.mode == request.mode &&
           claim.expected_base_metadata_generation ==
               request.expected_base_metadata_generation &&
           claim.import.payload_group_id == import.payload_group_id &&
           claim.import.expected_payload_count ==
               import.expected_payload_count &&
           claim.import.expected_logical_bytes ==
               import.expected_logical_bytes &&
           claim.import.policy == import.policy &&
           claim.import.affinity_summary == import.affinity_summary &&
           (layout_released ||
            claim.import.payload_layout == import.payload_layout);
}

inline bool IsValidUpsertPhaseTransition(WeightUpsertPhase from,
                                         WeightUpsertPhase to,
                                         WeightUpsertMode mode) {
    if (from == to) {
        return true;
    }
    if (to == WeightUpsertPhase::ABORTED) {
        return mode == WeightUpsertMode::PUT_FIRST
                   ? from == WeightUpsertPhase::PREPARING_TARGET
                   : from == WeightUpsertPhase::DELETING_BASE;
    }
    if (mode == WeightUpsertMode::PUT_FIRST) {
        return (from == WeightUpsertPhase::PREPARING_TARGET &&
                to == WeightUpsertPhase::RETIRING_BASE) ||
               (from == WeightUpsertPhase::RETIRING_BASE &&
                to == WeightUpsertPhase::COMPLETED);
    }
    return (from == WeightUpsertPhase::DELETING_BASE &&
            to == WeightUpsertPhase::TARGET_IMPORTING) ||
           (from == WeightUpsertPhase::TARGET_IMPORTING &&
            to == WeightUpsertPhase::COMPLETED);
}

inline WeightValidationResult ValidateWeightManifestReference(
    const WeightManifestReference& manifest) {
    if (!IsValidWeightComponent(manifest.manifest_key)) {
        return WeightValidationResult::Failure("invalid manifest_key");
    }
    if (!IsValidSha256(manifest.manifest_sha256)) {
        return WeightValidationResult::Failure("invalid manifest_sha256");
    }
    if (!IsValidWeightComponent(manifest.payload_group_id)) {
        return WeightValidationResult::Failure("invalid payload_group_id");
    }
    if (!IsValidSha256(manifest.payload_keys_sha256)) {
        return WeightValidationResult::Failure("invalid payload_keys_sha256");
    }
    if (manifest.payload_count == 0) {
        return WeightValidationResult::Failure("payload_count must be nonzero");
    }
    if (manifest.logical_bytes == 0) {
        return WeightValidationResult::Failure("logical_bytes must be nonzero");
    }
    return WeightValidationResult::Success();
}

inline bool IsWeightResidencyTarget(WeightResidencyState residency) {
    return residency == WeightResidencyState::HOT ||
           residency == WeightResidencyState::COLD ||
           residency == WeightResidencyState::MIXED;
}

inline bool IsValidWeightOperationShape(
    const WeightResidencyOperation& operation) {
    return (operation.kind == WeightOperationKind::MIGRATING ||
            operation.kind == WeightOperationKind::REPAIRING) &&
           IsWeightResidencyTarget(operation.target_residency) &&
           (operation.target_residency == WeightResidencyState::MIXED
                ? operation.target_hot_ratio.has_value() &&
                      std::isfinite(*operation.target_hot_ratio) &&
                      *operation.target_hot_ratio > 0.0 &&
                      *operation.target_hot_ratio < 1.0
                : !operation.target_hot_ratio.has_value()) &&
           operation.total_units != 0 && operation.total_bytes != 0 &&
           operation.processed_units <= operation.total_units &&
           operation.processed_bytes <= operation.total_bytes &&
           (operation.cursor.empty() ||
            IsValidWeightComponent(operation.cursor));
}

inline WeightValidationResult ValidateWeightStoragePolicy(
    const WeightStoragePolicy& policy) {
    if (!IsWeightResidencyTarget(policy.preferred_residency)) {
        return WeightValidationResult::Failure("invalid preferred_residency");
    }
    if (!std::isfinite(policy.mixed_hot_ratio) ||
        policy.mixed_hot_ratio <= 0.0 || policy.mixed_hot_ratio >= 1.0) {
        return WeightValidationResult::Failure("invalid mixed_hot_ratio");
    }
    if (policy.migration_mode != WeightMigrationMode::PINNED &&
        policy.migration_mode != WeightMigrationMode::MANUAL &&
        policy.migration_mode != WeightMigrationMode::AUTO) {
        return WeightValidationResult::Failure("invalid migration_mode");
    }
    return WeightValidationResult::Success();
}

inline WeightValidationResult ValidateWeightAffinitySummary(
    const WeightAffinitySummary& summary) {
    if (summary.affinity_count == 0 ||
        !IsValidSha256(summary.affinity_digest)) {
        return WeightValidationResult::Failure("invalid affinity_digest");
    }
    return WeightValidationResult::Success();
}

inline bool IsValidWeightUpsertMode(WeightUpsertMode mode) {
    return mode == WeightUpsertMode::PUT_FIRST ||
           mode == WeightUpsertMode::DELETE_FIRST;
}

inline bool IsValidWeightUpsertPhase(WeightUpsertPhase phase) {
    return phase == WeightUpsertPhase::PREPARING_TARGET ||
           phase == WeightUpsertPhase::DELETING_BASE ||
           phase == WeightUpsertPhase::TARGET_IMPORTING ||
           phase == WeightUpsertPhase::RETIRING_BASE ||
           phase == WeightUpsertPhase::COMPLETED ||
           phase == WeightUpsertPhase::ABORTED;
}

inline bool IsWeightUpsertPhaseAllowedForMode(WeightUpsertMode mode,
                                              WeightUpsertPhase phase) {
    if (mode == WeightUpsertMode::PUT_FIRST) {
        return phase == WeightUpsertPhase::PREPARING_TARGET ||
               phase == WeightUpsertPhase::RETIRING_BASE ||
               phase == WeightUpsertPhase::COMPLETED ||
               phase == WeightUpsertPhase::ABORTED;
    }
    if (mode == WeightUpsertMode::DELETE_FIRST) {
        return phase == WeightUpsertPhase::DELETING_BASE ||
               phase == WeightUpsertPhase::TARGET_IMPORTING ||
               phase == WeightUpsertPhase::COMPLETED ||
               phase == WeightUpsertPhase::ABORTED;
    }
    return false;
}

inline WeightValidationResult ValidateWeightLineageMetadata(
    const WeightLineageMetadata& lineage) {
    if (!ValidateWeightLineageIdentity(lineage.identity).ok() ||
        lineage.lineage_metadata_generation == 0 ||
        lineage.lineage_metadata_generation ==
            std::numeric_limits<uint64_t>::max() ||
        !lineage.latest_claim.has_value()) {
        return WeightValidationResult::Failure("invalid lineage metadata");
    }
    const auto& claim = *lineage.latest_claim;
    if (!IsValidWeightComponent(claim.request_id) ||
        !ValidateWeightRevisionIdentity(claim.base_identity).ok() ||
        !ValidateWeightRevisionIdentity(claim.target_identity).ok() ||
        ToWeightLineageIdentity(claim.base_identity) != lineage.identity ||
        ToWeightLineageIdentity(claim.target_identity) != lineage.identity ||
        claim.target_identity.weight_generation <=
            claim.base_identity.weight_generation ||
        !IsValidWeightUpsertMode(claim.mode) ||
        !IsValidWeightUpsertPhase(claim.phase) ||
        !IsWeightUpsertPhaseAllowedForMode(claim.mode, claim.phase) ||
        claim.expected_base_metadata_generation == 0 ||
        claim.expected_base_metadata_generation ==
            std::numeric_limits<uint64_t>::max() ||
        claim.created_at_ms == 0 || claim.updated_at_ms < claim.created_at_ms ||
        (!claim.error.empty() && !IsValidWeightComponent(claim.error))) {
        return WeightValidationResult::Failure("invalid lineage claim");
    }
    const auto& import = claim.import;
    if (!IsValidWeightComponent(import.payload_group_id) ||
        import.expected_payload_count == 0 ||
        import.expected_logical_bytes == 0 ||
        (import.policy.has_value() &&
         !ValidateWeightStoragePolicy(*import.policy).ok()) ||
        !ValidateWeightAffinitySummary(import.affinity_summary).ok() ||
        !IsValidWeightPayloadLayout(
            import.payload_layout, import.expected_payload_count,
            import.expected_logical_bytes, import.affinity_summary) ||
        (import.policy.value_or(WeightStoragePolicy{}).preferred_residency ==
             WeightResidencyState::MIXED &&
         import.affinity_summary.affinity_count < 2)) {
        return WeightValidationResult::Failure("invalid lineage import");
    }
    const bool target_committed =
        claim.phase == WeightUpsertPhase::RETIRING_BASE ||
        claim.phase == WeightUpsertPhase::COMPLETED;
    const uint64_t expected_watermark =
        target_committed ? claim.target_identity.weight_generation
                         : claim.base_identity.weight_generation;
    if (lineage.committed_weight_generation != expected_watermark) {
        return WeightValidationResult::Failure("invalid lineage watermark");
    }
    return WeightValidationResult::Success();
}

inline bool IsValidWeightAvailabilityTransition(WeightAvailabilityState from,
                                                WeightAvailabilityState to) {
    switch (from) {
        case WeightAvailabilityState::IMPORTING:
            return to == WeightAvailabilityState::READY ||
                   to == WeightAvailabilityState::DELETING;
        case WeightAvailabilityState::READY:
            return to == WeightAvailabilityState::DEGRADED ||
                   to == WeightAvailabilityState::DELETING;
        case WeightAvailabilityState::DEGRADED:
            return to == WeightAvailabilityState::READY ||
                   to == WeightAvailabilityState::DELETING;
        case WeightAvailabilityState::DELETING:
            return to == WeightAvailabilityState::DELETED;
        case WeightAvailabilityState::DELETED:
            return false;
    }
    return false;
}

inline WeightValidationResult ValidateWeightRevisionMetadata(
    const WeightRevisionMetadata& metadata) {
    auto identity_result = ValidateWeightRevisionIdentity(metadata.identity);
    if (!identity_result.ok()) {
        return identity_result;
    }
    if (metadata.manifest.payload_group_id !=
        MakeWeightPayloadGroupId(metadata.identity)) {
        return WeightValidationResult::Failure(
            "payload_group_id is not canonical");
    }
    if (!metadata.manifest.manifest_key.empty() &&
        metadata.manifest.manifest_key !=
            MakeWeightManifestKey(metadata.identity)) {
        return WeightValidationResult::Failure("manifest_key is not canonical");
    }
    if (metadata.metadata_generation == 0 ||
        metadata.metadata_generation == std::numeric_limits<uint64_t>::max()) {
        return WeightValidationResult::Failure("invalid metadata_generation");
    }
    if (metadata.updated_at_ms < metadata.created_at_ms ||
        metadata.last_accessed_at_ms < metadata.created_at_ms) {
        return WeightValidationResult::Failure("timestamps are not monotonic");
    }
    auto policy_result = ValidateWeightStoragePolicy(metadata.policy);
    if (!policy_result.ok()) {
        return policy_result;
    }
    auto affinity_result = ValidateWeightAffinitySummary(WeightAffinitySummary{
        .affinity_count = metadata.affinity_count,
        .affinity_digest = metadata.affinity_digest,
    });
    if (!affinity_result.ok()) {
        return affinity_result;
    }
    std::set<std::string> cold_keys;
    std::set<uint64_t> cold_reservations;
    uint64_t cold_bytes = 0;
    for (const auto& token : metadata.committed_cold_replicas) {
        if (!IsValidWeightComponent(token.key) || token.size == 0 ||
            token.reservation == 0 ||
            !IsValidWeightComponent(token.affinity_id) ||
            token.writer == std::pair<uint64_t, uint64_t>{} ||
            token.original_owner == std::pair<uint64_t, uint64_t>{} ||
            token.current_owner == std::pair<uint64_t, uint64_t>{} ||
            !cold_keys.insert(token.key).second ||
            !cold_reservations.insert(token.reservation).second ||
            token.size > metadata.manifest.logical_bytes - cold_bytes ||
            metadata.availability == WeightAvailabilityState::IMPORTING ||
            metadata.availability == WeightAvailabilityState::DELETED) {
            return WeightValidationResult::Failure(
                "invalid cold recovery token");
        }
        cold_bytes += token.size;
    }
    if (cold_keys.size() > metadata.manifest.payload_count) {
        return WeightValidationResult::Failure("invalid cold recovery count");
    }
    if (!metadata.import_layout.empty()) {
        uint64_t bytes = 0;
        std::set<std::string> affinities;
        for (const auto& entry : metadata.import_layout) {
            if (entry.size > std::numeric_limits<uint64_t>::max() - bytes) {
                return WeightValidationResult::Failure("invalid import layout");
            }
            bytes += entry.size;
            affinities.insert(entry.affinity_id);
        }
        if (metadata.import_layout.size() != metadata.manifest.payload_count ||
            bytes != metadata.manifest.logical_bytes ||
            affinities.size() != metadata.affinity_count ||
            ComputeWeightAffinityMappingSha256(metadata.import_layout) !=
                metadata.affinity_digest) {
            return WeightValidationResult::Failure("invalid import layout");
        }
    }
    if (!std::isfinite(metadata.observed_hot_ratio) ||
        metadata.observed_hot_ratio < 0.0 ||
        metadata.observed_hot_ratio > 1.0) {
        return WeightValidationResult::Failure("invalid observed_hot_ratio");
    }
    if (!IsValidWeightAvailabilityState(metadata.availability) ||
        !IsValidWeightResidencyState(metadata.residency)) {
        return WeightValidationResult::Failure("invalid weight state");
    }
    if ((metadata.residency == WeightResidencyState::HOT &&
         metadata.observed_hot_ratio != 1.0) ||
        ((metadata.residency == WeightResidencyState::UNKNOWN ||
          metadata.residency == WeightResidencyState::COLD ||
          metadata.residency == WeightResidencyState::ABSENT) &&
         metadata.observed_hot_ratio != 0.0) ||
        (metadata.residency == WeightResidencyState::MIXED &&
         (metadata.observed_hot_ratio <= 0.0 ||
          metadata.observed_hot_ratio >= 1.0))) {
        return WeightValidationResult::Failure(
            "observed residency and hot ratio disagree");
    }
    if (metadata.availability == WeightAvailabilityState::READY ||
        metadata.availability == WeightAvailabilityState::DEGRADED) {
        auto manifest_result =
            ValidateWeightManifestReference(metadata.manifest);
        if (!manifest_result.ok()) {
            return manifest_result;
        }
    }
    if ((metadata.availability == WeightAvailabilityState::IMPORTING &&
         (metadata.residency != WeightResidencyState::UNKNOWN ||
          metadata.operation_id.has_value())) ||
        (metadata.availability == WeightAvailabilityState::READY &&
         !IsWeightResidencyTarget(metadata.residency)) ||
        (metadata.availability == WeightAvailabilityState::DEGRADED &&
         metadata.residency == WeightResidencyState::UNKNOWN) ||
        (metadata.operation_id.has_value() &&
         (*metadata.operation_id == 0 ||
          (metadata.availability != WeightAvailabilityState::READY &&
           metadata.availability != WeightAvailabilityState::DEGRADED)))) {
        return WeightValidationResult::Failure(
            "availability and residency state disagree");
    }
    if (metadata.availability == WeightAvailabilityState::DELETED &&
        (metadata.residency != WeightResidencyState::ABSENT ||
         metadata.operation_id.has_value())) {
        return WeightValidationResult::Failure(
            "deleted revision must be absent and idle");
    }
    return WeightValidationResult::Success();
}

inline bool CanAdvanceWeightMetadataGeneration(uint64_t generation) {
    return generation > 0 &&
           generation < std::numeric_limits<uint64_t>::max() - 1;
}

}  // namespace mooncake
