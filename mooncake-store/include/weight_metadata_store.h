#pragma once

#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "weight_management.h"

namespace mooncake {

namespace test {
struct WeightMetadataStoreTestPeer;
}

inline constexpr uint32_t kWeightMetadataSchemaVersion = 5;

struct WeightColdReplicaRecovery {
    WeightRevisionIdentity identity;
    WeightAvailabilityState availability;
    bool has_operation{false};
    WeightColdReplicaToken token;
};

struct WeightResidencyObservation {
    WeightResidencyState residency{WeightResidencyState::UNKNOWN};
    double hot_ratio{0.0};
    bool preferred_placement_satisfied{false};
};

enum class WeightMetadataMutationKind : uint8_t {
    UPSERT = 0,
    ERASE = 1,
};

struct WeightMetadataMutation {
    WeightMetadataMutationKind kind{WeightMetadataMutationKind::UPSERT};
    WeightRevisionIdentity identity;
    std::optional<WeightRevisionMetadata> previous;
    std::optional<WeightRevisionMetadata> next;
    std::optional<WeightResidencyOperation> operation;
    bool no_op{false};
};

struct WeightLeaseMutation {
    WeightMetadataMutationKind kind{WeightMetadataMutationKind::UPSERT};
    uint64_t lease_id{0};
    std::optional<WeightRevisionLease> previous;
    std::optional<WeightRevisionLease> next;
    std::optional<uint64_t> last_accessed_at_ms;
    bool no_op{false};
};

struct WeightOperationMutation {
    WeightMetadataMutation metadata;
    std::optional<WeightResidencyOperation> previous;
    std::optional<WeightResidencyOperation> next;
    bool no_op{false};
};

struct WeightLineageMutation {
    WeightLineageIdentity identity;
    std::optional<WeightLineageMetadata> previous;
    WeightLineageMetadata next;
    bool no_op{false};
};

struct WeightMetadataSnapshot {
    uint32_t schema_version{kWeightMetadataSchemaVersion};
    std::vector<WeightRevisionMetadata> metadata;
    std::vector<WeightRevisionLease> leases;
    std::vector<WeightResidencyOperation> operations;
    uint64_t next_lease_id{1};
    uint64_t next_operation_id{1};
    struct_pack::compatible<std::vector<WeightLineageMetadata>, 1> lineages;

    friend bool operator==(const WeightMetadataSnapshot&,
                           const WeightMetadataSnapshot&) = default;
};
YLT_REFL(WeightMetadataSnapshot, schema_version, metadata, leases, operations,
         next_lease_id, next_operation_id, lineages);

tl::expected<void, WeightManagementError> ValidateWeightMetadataSnapshot(
    const WeightMetadataSnapshot& snapshot);

class WeightMetadataStore {
    friend struct test::WeightMetadataStoreTestPeer;

   public:
    template <typename T>
    using Result = tl::expected<T, WeightManagementError>;

    Result<WeightMetadataMutation> PrepareBeginImport(
        const BeginWeightImportRequest& request, uint64_t now_ms,
        bool allow_deleted_restart = false,
        bool allow_lineage_managed = false) const;
    Result<WeightMetadataMutation> PrepareCommitImport(
        const CommitWeightImportRequest& request, uint64_t now_ms,
        std::optional<WeightResidencyObservation> observation = std::nullopt);
    Result<WeightMetadataMutation> PrepareAbortImport(
        const AbortWeightImportRequest& request, uint64_t now_ms) const;
    Result<WeightRevisionMetadata> Publish(
        const WeightMetadataMutation& mutation);
    Result<WeightColdReplicaRecovery> GetColdReplica(
        const std::string& group_id, const std::string& key,
        uint64_t reservation) const;
    Result<WeightMetadataMutation> PrepareReattachColdReplica(
        const WeightRevisionIdentity& identity, uint64_t reservation,
        const std::pair<uint64_t, uint64_t>& expected_current_owner,
        const std::pair<uint64_t, uint64_t>& new_owner, uint64_t now_ms) const;
    Result<WeightMetadataMutation> PrepareUpdatePolicy(
        const UpdateWeightPolicyRequest& request, uint64_t now_ms);
    Result<WeightLineageMutation> PrepareBeginUpsert(
        const BeginWeightUpsertRequest& request, uint64_t now_ms) const;
    Result<WeightLineageMutation> PrepareCommitUpsert(
        const CommitWeightUpsertRequest& request, uint64_t now_ms) const;
    Result<WeightLineageMutation> PrepareAbortUpsert(
        const AbortWeightUpsertRequest& request, uint64_t now_ms) const;
    Result<WeightLineageMutation> PrepareAdvanceUpsert(
        const WeightLineageIdentity& identity, std::string_view request_id,
        WeightUpsertPhase phase, uint64_t now_ms, std::string error = {}) const;
    Result<WeightLineageMetadata> Publish(
        const WeightLineageMutation& mutation);
    Result<WeightLineageMetadata> GetLineage(
        const WeightLineageIdentity& identity) const;

    // Availability describes stored data; READY does not guarantee new lease
    // admission, which can be fenced by the lineage.
    Result<WeightRevisionView> Get(const WeightRevisionIdentity& identity,
                                   uint64_t now_ms) const;
    Result<ListWeightRevisionsResponse> List(
        const ListWeightRevisionsRequest& request, uint64_t now_ms) const;

    Result<WeightLeaseMutation> PrepareAcquireLease(
        const AcquireWeightRevisionLeaseRequest& request, uint64_t now_ms);
    Result<WeightLeaseMutation> PrepareRenewLease(
        const RenewWeightRevisionLeaseRequest& request, uint64_t now_ms) const;
    Result<WeightLeaseMutation> PrepareReleaseLease(
        const ReleaseWeightRevisionLeaseRequest& request) const;
    std::vector<WeightLeaseMutation> PrepareExpireLeases(
        uint64_t now_ms, const std::optional<WeightRevisionIdentity>& identity =
                             std::nullopt) const;
    Result<WeightRevisionLease> Publish(const WeightLeaseMutation& mutation);
    Result<WeightRevisionLease> GetLease(uint64_t lease_id) const;
    bool HasActiveLease(const WeightRevisionIdentity& identity,
                        uint64_t metadata_generation, uint64_t now_ms) const;

    Result<WeightOperationMutation> PrepareStartOperation(
        const StartWeightResidencyOperationRequest& request, uint64_t now_ms);
    Result<WeightOperationMutation> PrepareFinishOperation(
        uint64_t operation_id, WeightResidencyState observed_residency,
        double observed_hot_ratio, uint64_t now_ms) const;
    Result<WeightOperationMutation> PrepareUpdateOperationProgress(
        uint64_t operation_id, uint64_t processed_units, uint64_t total_units,
        uint64_t processed_bytes, uint64_t total_bytes, std::string cursor,
        std::string message, WeightAvailabilityState observed_availability,
        WeightResidencyState observed_residency, double observed_hot_ratio,
        uint64_t now_ms) const;
    Result<WeightOperationMutation> PrepareRecordOperationError(
        uint64_t operation_id, std::string message, uint64_t now_ms) const;
    Result<WeightResidencyOperation> Publish(
        const WeightOperationMutation& mutation);
    Result<WeightResidencyOperation> QueryOperation(
        uint64_t operation_id) const;

    Result<WeightMetadataMutation> PrepareDelete(
        const DeleteWeightRevisionRequest& request, uint64_t now_ms,
        bool allow_active_upsert = false) const;
    Result<WeightOperationMutation> PrepareCancelOperationForDelete(
        const DeleteWeightRevisionRequest& request, uint64_t now_ms,
        bool allow_active_upsert = false) const;
    Result<WeightMetadataMutation> PrepareFinishDelete(
        const WeightRevisionIdentity& identity,
        uint64_t expected_metadata_generation, uint64_t now_ms) const;
    Result<WeightMetadataMutation> PrepareReconcile(
        const WeightRevisionIdentity& identity,
        uint64_t expected_metadata_generation,
        WeightAvailabilityState availability, WeightResidencyState residency,
        double observed_hot_ratio, uint64_t now_ms) const;

    bool IsManagedGroup(const std::string& payload_group_id) const;
    bool AllowsGroupMemberMutation(const std::string& payload_group_id) const;
    bool HasActiveUpsertClaim(const WeightRevisionIdentity& identity) const;
    bool IsWeightRevisionMutationFenced(
        const WeightRevisionIdentity& identity) const;
    WeightMetadataSnapshot ExportSnapshot() const;
    Result<void> RestoreSnapshot(const WeightMetadataSnapshot& snapshot);
    void Clear();

   private:
    Result<void> ValidateUpsertBaseLocked(
        const WeightRevisionIdentity& identity,
        uint64_t expected_metadata_generation) const;
    Result<WeightMetadataMutation> PrepareDeleteLocked(
        const DeleteWeightRevisionRequest& request, uint64_t now_ms,
        bool cancel_operation, bool allow_active_upsert) const;
    static std::string MakePageToken(const WeightRevisionIdentity& identity);
    static Result<std::pair<std::string, uint64_t>> ParsePageToken(
        const std::string& page_token);
    static uint64_t AddTtl(uint64_t now_ms, uint64_t ttl_ms);
    uint64_t CountActiveLeasesLocked(const WeightRevisionMetadata& metadata,
                                     uint64_t now_ms,
                                     std::optional<uint64_t>* nearest) const;

    mutable std::mutex mutex_;
    std::map<WeightRevisionIdentity, WeightRevisionMetadata> revisions_;
    std::map<std::string, WeightRevisionIdentity> group_index_;
    std::unordered_map<uint64_t, WeightRevisionLease> leases_;
    std::unordered_map<uint64_t, WeightResidencyOperation> operations_;
    std::map<WeightLineageIdentity, WeightLineageMetadata> lineages_;
    uint64_t next_lease_id_{1};
    uint64_t next_operation_id_{1};
};

}  // namespace mooncake
