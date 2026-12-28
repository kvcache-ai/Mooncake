#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "ha/oplog/oplog_types.h"
#include "metadata_store.h"
#include "storage/distributed/object_replica_state.h"
#include "weight_metadata_store.h"

namespace mooncake {

// Validates replica IDs for a single object (rejecting 0, max, and duplicates)
// and updates max_replica_id. Uses an inline O(k^2) stack scan for small
// replica counts to avoid per-object hash-set heap allocations.
bool ValidateReplicaDescriptors(
    const std::vector<Replica::Descriptor>& replicas,
    ReplicaID& max_replica_id);

class StandbyMetadataStore final {
    using ObjectStore = std::unordered_map<std::string, StandbyObjectMetadata>;
    using TenantStore = std::unordered_map<std::string, ObjectStore>;

   public:
    // Move-only RAII snapshot reader holding a shared lock over the entire
    // store (objects, segments, weights, object-storage) so concurrent
    // mutations cannot invalidate traversal iterators or tear snapshot state.
    class ScopedSnapshotReader {
       public:
        ScopedSnapshotReader(ScopedSnapshotReader&& other) noexcept
            : store_(std::exchange(other.store_, nullptr)),
              lock_(std::move(other.lock_)),
              tenant_(other.tenant_),
              tenant_end_(other.tenant_end_),
              object_(other.object_),
              remaining_(std::exchange(other.remaining_, 0)),
              done_(std::exchange(other.done_, true)) {}
        ScopedSnapshotReader& operator=(ScopedSnapshotReader&& other) noexcept {
            if (this != &other) {
                store_ = std::exchange(other.store_, nullptr);
                lock_ = std::move(other.lock_);
                tenant_ = other.tenant_;
                tenant_end_ = other.tenant_end_;
                object_ = other.object_;
                remaining_ = std::exchange(other.remaining_, 0);
                done_ = std::exchange(other.done_, true);
            }
            return *this;
        }
        ScopedSnapshotReader(const ScopedSnapshotReader&) = delete;
        ScopedSnapshotReader& operator=(const ScopedSnapshotReader&) = delete;
        ~ScopedSnapshotReader() = default;

        bool done() const { return done_; }
        size_t remaining() const { return remaining_; }
        bool NextChunk(size_t count, std::vector<StandbyObjectEntry>& out);
        std::vector<StandbySegmentInfo> Segments() const;
        WeightMetadataSnapshot WeightMetadata() const;
        ObjectReplicaSnapshot ObjectReplicas() const;
        bool ValidateReplicaIds(ReplicaID& max_replica_id) const;

       private:
        friend class StandbyMetadataStore;

        explicit ScopedSnapshotReader(const StandbyMetadataStore& store);

        const StandbyMetadataStore* store_{nullptr};
        std::shared_lock<std::shared_mutex> lock_;
        TenantStore::const_iterator tenant_;
        TenantStore::const_iterator tenant_end_;
        ObjectStore::const_iterator object_;
        size_t remaining_{0};
        bool done_{true};
    };

    // Incremental mutations (atomic under a single unique_lock).
    void PutObject(const std::string& tenant_id, const std::string& key,
                   StandbyObjectMetadata metadata);
    bool RemoveObject(const std::string& tenant_id, const std::string& key);
    void PutSegment(StandbySegmentInfo info);
    void RemoveSegment(const std::string& transport_endpoint);
    bool Apply(const WeightMetadataUpsertOp& upsert);
    bool Apply(const WeightMetadataDeleteOp& deletion);
    bool Apply(const WeightRevisionLease& lease);
    bool Apply(const WeightLeaseDeleteOp& deletion);
    bool Apply(const std::string& tenant_id, const std::string& key,
               const ObjectReplicaMutation& mutation);

    // Bulk snapshot baseline restore (single unique_lock per domain/chunk).
    bool RestoreObjectChunk(std::vector<StandbyObjectEntry> objects);
    bool Restore(const std::vector<StandbySegmentInfo>& segments);
    bool Restore(const WeightMetadataSnapshot& snapshot);
    bool Restore(const ObjectReplicaSnapshot& snapshot);

    // Consistent multi-domain read view.
    ScopedSnapshotReader OpenSnapshotReader() const;

    // Lifecycle & lightweight point/invariant queries.
    void Clear();
    size_t GetKeyCount() const;
    bool HasObjectReplicaState() const;
    bool ValidateReplicaIds(ReplicaID& max_replica_id) const;
    std::optional<StandbyObjectMetadata> GetObject(
        const std::string& tenant_id, const std::string& key) const;
    std::optional<StandbySegmentInfo> GetSegment(
        const std::string& transport_endpoint) const;

   private:
    struct State {
        TenantStore objects;
        std::unordered_map<std::string, StandbySegmentInfo> segments;
        std::optional<ObjectReplicaTarget> object_storage_target;
        std::map<std::string, ObjectUploadRecord> object_uploads;
        std::unordered_map<ReplicaID, std::string> object_upload_names;
        std::map<WeightRevisionIdentity, WeightRevisionMetadata>
            weight_metadata;
        std::map<WeightRevisionIdentity, uint64_t> weight_metadata_tombstones;
        std::unordered_map<uint64_t, WeightRevisionLease> weight_leases;
        std::unordered_map<uint64_t, WeightRevisionLease>
            weight_lease_tombstones;
        std::unordered_map<uint64_t, WeightResidencyOperation>
            weight_operations;
        std::map<WeightLineageIdentity, WeightLineageMetadata> weight_lineages;
        uint64_t next_weight_lease_id{1};
        uint64_t next_weight_operation_id{1};
    };

    std::vector<StandbySegmentInfo> SegmentsLocked() const;
    WeightMetadataSnapshot WeightMetadataLocked() const;
    ObjectReplicaSnapshot ObjectReplicasLocked() const;
    bool ValidateReplicaIdsLocked(ReplicaID& max_replica_id) const;

    mutable std::shared_mutex mutex_;
    State state_;
};

}  // namespace mooncake
