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

#include "metadata_store.h"

namespace mooncake {

class StandbyMetadataStore {
    using ObjectStore = std::unordered_map<std::string, StandbyObjectMetadata>;
    using TenantStore = std::unordered_map<std::string, ObjectStore>;

   public:
    virtual ~StandbyMetadataStore() = default;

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
              done_(std::exchange(other.done_, true)) {}
        ScopedSnapshotReader& operator=(ScopedSnapshotReader&& other) noexcept {
            if (this != &other) {
                store_ = std::exchange(other.store_, nullptr);
                lock_ = std::move(other.lock_);
                tenant_ = other.tenant_;
                tenant_end_ = other.tenant_end_;
                object_ = other.object_;
                done_ = std::exchange(other.done_, true);
            }
            return *this;
        }
        ScopedSnapshotReader(const ScopedSnapshotReader&) = delete;
        ScopedSnapshotReader& operator=(const ScopedSnapshotReader&) = delete;
        ~ScopedSnapshotReader() = default;

        bool done() const { return done_; }
        bool NextChunk(size_t count, std::vector<StandbyObjectEntry>& out);
        std::vector<StandbySegmentInfo> Segments() const;
        WeightMetadataSnapshot WeightMetadata() const;
        ObjectReplicaSnapshot ObjectReplicas() const;

       private:
        friend class StandbyMetadataStore;

        explicit ScopedSnapshotReader(const StandbyMetadataStore& store);

        const StandbyMetadataStore* store_{nullptr};
        std::shared_lock<std::shared_mutex> lock_;
        TenantStore::const_iterator tenant_;
        TenantStore::const_iterator tenant_end_;
        ObjectStore::const_iterator object_;
        bool done_{true};
    };

    bool PutMetadata(const std::string& tenant_id, const std::string& key,
                     const StandbyObjectMetadata& metadata);
    bool PutMetadata(const std::string& key,
                     const StandbyObjectMetadata& metadata) {
        return PutMetadata("default", key, metadata);
    }
    bool RestoreMetadata(const std::string& tenant_id, const std::string& key,
                         const StandbyObjectMetadata& metadata);
    std::optional<StandbyObjectMetadata> GetMetadata(
        const std::string& tenant_id, const std::string& key) const;
    std::optional<StandbyObjectMetadata> GetMetadata(
        const std::string& key) const {
        return GetMetadata("default", key);
    }
    bool Remove(const std::string& tenant_id, const std::string& key);
    bool Remove(const std::string& key) { return Remove("default", key); }
    bool Exists(const std::string& tenant_id, const std::string& key) const;
    bool Exists(const std::string& key) const { return Exists("default", key); }
    size_t GetKeyCountForTenant(const std::string& tenant_id) const;
    size_t GetKeyCount() const;
    void Clear();

    void PutSegment(const StandbySegmentInfo& info);
    void RemoveSegment(const std::string& transport_endpoint);
    void ReplaceSegments(const std::vector<StandbySegmentInfo>& segments);
    bool HasSegment(const std::string& transport_endpoint) const;
    std::optional<StandbySegmentInfo> GetSegment(
        const std::string& transport_endpoint) const;
    std::vector<StandbySegmentInfo> GetAllSegments() const;

    bool PutWeightMetadata(const WeightRevisionMetadata& metadata);
    bool PutWeightMetadataAndOperation(
        const WeightRevisionMetadata& metadata,
        const std::optional<WeightResidencyOperation>& operation);
    std::optional<WeightRevisionMetadata> GetWeightMetadata(
        const WeightRevisionIdentity& identity) const;
    std::optional<uint64_t> GetWeightMetadataTombstoneGeneration(
        const WeightRevisionIdentity& identity) const;
    bool RemoveWeightMetadata(const WeightRevisionIdentity& identity,
                              uint64_t metadata_generation);
    bool PutWeightLease(const WeightRevisionLease& lease);
    std::optional<WeightRevisionLease> GetWeightLease(uint64_t lease_id) const;
    std::optional<WeightRevisionLease> GetWeightLeaseTombstone(
        uint64_t lease_id) const;
    // Virtual test seam for injecting lease-removal failures during replay.
    virtual bool RemoveWeightLease(uint64_t lease_id,
                                   const WeightRevisionIdentity& identity,
                                   uint64_t fenced_metadata_generation);
    bool PutWeightOperation(const WeightResidencyOperation& operation);
    std::optional<WeightResidencyOperation> GetWeightOperation(
        uint64_t operation_id) const;
    bool RestoreWeightMetadata(const WeightMetadataSnapshot& snapshot);
    WeightMetadataSnapshot SnapshotWeightMetadata() const;
    bool ApplyObjectReplicaMutation(const std::string& tenant_id,
                                    const std::string& key,
                                    const ObjectReplicaMutation& mutation);
    bool RestoreObjectReplicas(const ObjectReplicaSnapshot& snapshot);
    ObjectReplicaSnapshot SnapshotObjectReplicas() const;
    bool HasObjectReplicaState() const;

    bool ValidateReplicaIds(ReplicaID& max_replica_id) const;
    ScopedSnapshotReader OpenSnapshotReader() const;

   private:
    std::vector<StandbySegmentInfo> GetAllSegmentsLocked() const;
    WeightMetadataSnapshot SnapshotWeightMetadataLocked() const;
    ObjectReplicaSnapshot SnapshotObjectReplicasLocked() const;

    mutable std::shared_mutex mutex_;
    TenantStore store_;
    std::unordered_map<std::string, StandbySegmentInfo> segments_by_endpoint_;
    std::optional<ObjectReplicaTarget> object_storage_target_;
    std::map<std::string, ObjectUploadRecord> object_uploads_;
    std::unordered_map<ReplicaID, std::string> object_upload_names_;
    std::map<WeightRevisionIdentity, WeightRevisionMetadata> weight_metadata_;
    std::map<WeightRevisionIdentity, uint64_t> weight_metadata_tombstones_;
    std::unordered_map<uint64_t, WeightRevisionLease> weight_leases_;
    std::unordered_map<uint64_t, WeightRevisionLease> weight_lease_tombstones_;
    std::unordered_map<uint64_t, WeightResidencyOperation> weight_operations_;
    std::map<WeightLineageIdentity, WeightLineageMetadata> weight_lineages_;
    uint64_t next_weight_lease_id_{1};
    uint64_t next_weight_operation_id_{1};
};

}  // namespace mooncake
