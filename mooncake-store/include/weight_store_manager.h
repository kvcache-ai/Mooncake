#pragma once

#include <array>
#include <mutex>
#include <memory>
#include <shared_mutex>
#include <unordered_map>
#include <unordered_set>

#include "weight_store_backend.h"

namespace mooncake {

namespace test {
class MasterServiceTestPeer;
}

class WeightStoreManager {
    friend class test::MasterServiceTestPeer;
    struct ImportActivity {
        std::mutex mutex;
        uint64_t last_write_ms{0};
        size_t in_flight{0};
        bool closing{false};
        std::string manifest_key;
        WeightResidencyState preferred_residency{WeightResidencyState::HOT};
        std::unordered_map<std::string, WeightAffinityMappingEntry> layout;
        std::unordered_set<std::string> hot_affinities;
    };

   public:
    explicit WeightStoreManager(WeightStoreBackend& backend,
                                WeightStoragePolicy policy,
                                uint64_t migration_cooldown_ms,
                                uint64_t migration_max_members_per_round,
                                uint64_t migration_max_bytes_per_round);

    // A successful guard excludes append-to-publication mutations while the
    // caller captures the OpLog boundary and weight state together.
    std::unique_lock<std::shared_mutex> TryLockSnapshot() {
        return std::unique_lock(mutation_mutex_, std::try_to_lock);
    }

    WeightMetadataSnapshot ExportSnapshot() const {
        return weight_metadata_.ExportSnapshot();
    }
    WeightMetadataStore::Result<void> RestoreSnapshot(
        const WeightMetadataSnapshot& snapshot);
    void Clear();
    WeightMetadataStore::Result<WeightColdReplicaRecovery> GetColdReplica(
        const std::string& group_id, const std::string& key,
        uint64_t reservation) const {
        return weight_metadata_.GetColdReplica(group_id, key, reservation);
    }
    // The caller holds lineage then group guards and fences owner sessions.
    WeightMetadataStore::Result<WeightRevisionMetadata> ReattachColdReplica(
        const WeightRevisionIdentity& identity, uint64_t reservation,
        const std::pair<uint64_t, uint64_t>& expected_current_owner,
        const std::pair<uint64_t, uint64_t>& new_owner);
    // Configure before starting the master workers; this is not a live setter.
    void SetImportIdleTimeoutMs(uint64_t timeout_ms) {
        import_idle_timeout_ms_ = timeout_ms;
    }
    class ImportWriteGuard {
       public:
        ImportWriteGuard() = default;
        explicit ImportWriteGuard(std::shared_ptr<ImportActivity> activity)
            : activity_(std::move(activity)) {}
        ImportWriteGuard(ImportWriteGuard&&) = default;
        ~ImportWriteGuard();
        void Accept() { accepted_ = true; }

       private:
        std::shared_ptr<ImportActivity> activity_;
        bool accepted_{false};
    };
    tl::expected<ImportWriteGuard, ErrorCode> TrackImportWrite(
        const TenantId& tenant, const std::string& group);
    void RecordImportWrite(const TenantId& tenant, const std::string& group);
    tl::expected<WeightResidencyState, ErrorCode> ResolveImportMemberTier(
        const TenantId& tenant, const std::string& group,
        const std::string& key, uint64_t size, const std::string& affinity_id,
        ObjectDataType data_type);
    bool RecordOffloadFailures(std::vector<uint64_t> operation_ids);
    bool HasActiveLease(const WeightRevisionIdentity& identity,
                        uint64_t generation, uint64_t now_ms) const {
        return weight_metadata_.HasActiveLease(identity, generation, now_ms);
    }
    size_t ReconcileWeightMetadataStoreOnce(uint64_t now_ms, size_t limit);
    bool IsManagedGroup(const std::string& group) const {
        return weight_metadata_.IsManagedGroup(group);
    }
    bool AllowsGroupMemberMutation(const std::string& group) const {
        return weight_metadata_.AllowsGroupMemberMutation(group);
    }
    // Acquire the lineage guard before a group guard.
    std::unique_lock<std::mutex> LockLineage(
        const WeightLineageIdentity& identity);
    std::unique_lock<std::mutex> LockGroup(const TenantId& tenant,
                                           const std::string& group) {
        const auto key = tenant.MakeScopedKey(group);
        return std::unique_lock(
            group_locks_[std::hash<std::string>{}(key) % group_locks_.size()]);
    }

    WeightMetadataStore::Result<WeightRevisionLease> AcquireWeightRevisionLease(
        const AcquireWeightRevisionLeaseRequest& request);
    WeightMetadataStore::Result<WeightRevisionLease> RenewWeightRevisionLease(
        const RenewWeightRevisionLeaseRequest& request);
    WeightMetadataStore::Result<void> ReleaseWeightRevisionLease(
        const ReleaseWeightRevisionLeaseRequest& request);

    WeightMetadataStore::Result<WeightResidencyOperation>
    StartWeightResidencyOperation(
        const StartWeightResidencyOperationRequest& request);
    WeightMetadataStore::Result<WeightResidencyOperation> QueryWeightOperation(
        const QueryWeightOperationRequest& request) const;
    WeightMetadataStore::Result<WeightRevisionMetadata> ReconcileWeightRevision(
        const ReconcileWeightRevisionRequest& request);
    WeightMetadataStore::Result<WeightRevisionMetadata> DeleteWeightRevision(
        const DeleteWeightRevisionRequest& request);

    WeightMetadataStore::Result<WeightRevisionMetadata> UpdateWeightPolicy(
        const UpdateWeightPolicyRequest& request);
    WeightMetadataStore::Result<WeightRevisionMetadata> BeginWeightUpsert(
        const BeginWeightUpsertRequest& request);
    WeightMetadataStore::Result<WeightLineageMetadata> CommitWeightUpsert(
        const CommitWeightUpsertRequest& request);
    WeightMetadataStore::Result<WeightLineageMetadata> AbortWeightUpsert(
        const AbortWeightUpsertRequest& request);
    WeightMetadataStore::Result<WeightLineageMetadata> GetWeightLineage(
        const GetWeightLineageRequest& request) const;
    WeightMetadataStore::Result<WeightRevisionMetadata> BeginWeightImport(
        const BeginWeightImportRequest& request);
    WeightMetadataStore::Result<WeightRevisionMetadata> CommitWeightImport(
        const CommitWeightImportRequest& request);
    WeightMetadataStore::Result<WeightRevisionMetadata> AbortWeightImport(
        const AbortWeightImportRequest& request);
    WeightMetadataStore::Result<WeightRevisionView> GetWeightRevision(
        const GetWeightRevisionRequest& request) const;
    WeightMetadataStore::Result<ListWeightRevisionsResponse>
    ListWeightRevisions(const ListWeightRevisionsRequest& request) const;

   private:
    WeightMetadataStore::Result<WeightRevisionMetadata>
    ReconcileWeightRevisionBounded(
        const ReconcileWeightRevisionRequest& request, size_t* member_budget);
    WeightMetadataStore::Result<void> RemoveWeightMembers(
        const WeightRevisionMetadata& revision, size_t* member_budget);
    void ForgetReconciliationCursor(const WeightRevisionIdentity& identity);
    WeightMetadataStore::Result<WeightLineageMetadata>
    PersistAndPublishWeightLineageMutation(
        const WeightLineageMutation& mutation);
    // Both internal entry points require the caller to hold the lineage lock.
    WeightMetadataStore::Result<WeightRevisionMetadata>
    DeleteWeightRevisionInternal(const DeleteWeightRevisionRequest& request,
                                 bool allow_active_upsert,
                                 size_t* deletion_member_budget = nullptr);
    WeightMetadataStore::Result<WeightRevisionMetadata>
    ReconcileWeightRevisionInternal(
        const ReconcileWeightRevisionRequest& request,
        size_t* member_budget = nullptr);
    WeightMetadataStore::Result<WeightResidencyOperation>
    StartWeightResidencyOperationLocked(
        const StartWeightResidencyOperationRequest& request, uint64_t now_ms);
    WeightMetadataStore::Result<WeightResidencyOperation>
    PersistAndPublishWeightOperationMutation(
        const WeightOperationMutation& mutation);
    WeightMetadataStore::Result<WeightRevisionLease>
    PersistAndPublishWeightLeaseMutation(const WeightLeaseMutation& mutation);
    WeightMetadataStore::Result<WeightRevisionMetadata>
    PersistAndPublishWeightMutation(const WeightMetadataMutation& mutation);
    std::unique_lock<std::mutex> LockGroup(
        const WeightRevisionIdentity& identity);
    WeightMetadataStore::Result<WeightResidencyObservation>
    ValidateWeightGroupForCommit(const CommitWeightImportRequest& request,
                                 const WeightRevisionMetadata& importing) const;

    WeightStoreBackend& backend_;
    const WeightStoragePolicy default_weight_storage_policy_;
    const uint64_t weight_migration_cooldown_ms_;
    const uint64_t weight_migration_max_members_per_round_;
    const uint64_t weight_migration_max_bytes_per_round_;
    std::shared_ptr<ImportActivity> FindImportActivity(
        const TenantId& tenant, const std::string& group);
    WeightMetadataStore::Result<std::shared_ptr<ImportActivity>>
    PrepareImportActivity(const WeightRevisionMetadata& metadata) const;
    WeightMetadataStore::Result<WeightRevisionMetadata>
    PersistAndPublishWeightImport(const WeightMetadataMutation& mutation);
    uint64_t import_idle_timeout_ms_{5 * 60 * 1000};
    std::mutex import_activity_mutex_;
    std::unordered_map<std::string, std::shared_ptr<ImportActivity>>
        import_activity_;
    WeightMetadataStore weight_metadata_;
    std::shared_mutex mutation_mutex_;
    std::array<std::mutex, 4096> group_locks_;
    std::array<std::mutex, 4096> lineage_locks_;
    size_t weight_reconciliation_offset_{0};
    size_t pressure_reconciliation_offset_{0};
    bool expire_leases_on_unit_budget_{true};
    std::mutex reconciliation_mutex_;
    size_t lineage_reconciliation_offset_{0};
    bool reconcile_lineages_first_{true};
    std::mutex member_cursor_mutex_;
    // Retry offsets are local scheduling hints, not durable progress tokens.
    std::unordered_map<std::string, size_t> member_cursors_;
};

}  // namespace mooncake
