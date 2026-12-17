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

class StandbyMetadataStore final : public MetadataStore {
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

    using MetadataStore::Exists;
    using MetadataStore::GetMetadata;
    using MetadataStore::PutMetadata;
    using MetadataStore::Remove;

    bool PutMetadata(const std::string& tenant_id, const std::string& key,
                     const StandbyObjectMetadata& metadata) override;
    bool RestoreMetadata(const std::string& tenant_id, const std::string& key,
                         const StandbyObjectMetadata& metadata);
    bool Put(const std::string& key,
             const std::string& payload = std::string()) override;
    std::optional<StandbyObjectMetadata> GetMetadata(
        const std::string& tenant_id, const std::string& key) const override;
    bool Remove(const std::string& tenant_id, const std::string& key) override;
    bool Exists(const std::string& tenant_id,
                const std::string& key) const override;
    size_t GetKeyCountForTenant(const std::string& tenant_id) const override;
    size_t GetKeyCount() const override;
    void Clear();

    void PutSegment(const StandbySegmentInfo& info) override;
    void RemoveSegment(const std::string& transport_endpoint) override;
    void ReplaceSegments(
        const std::vector<StandbySegmentInfo>& segments) override;
    const StandbySegmentRegistry& GetSegmentRegistry() const override;
    std::vector<StandbySegmentInfo> GetAllSegments() const;

    bool PutWeightMetadata(const WeightRevisionMetadata& metadata) override;
    bool PutWeightMetadataAndOperation(
        const WeightRevisionMetadata& metadata,
        const std::optional<WeightResidencyOperation>& operation) override;
    std::optional<WeightRevisionMetadata> GetWeightMetadata(
        const WeightRevisionIdentity& identity) const override;
    std::optional<uint64_t> GetWeightMetadataTombstoneGeneration(
        const WeightRevisionIdentity& identity) const override;
    bool RemoveWeightMetadata(const WeightRevisionIdentity& identity,
                              uint64_t metadata_generation) override;
    bool PutWeightLease(const WeightRevisionLease& lease) override;
    std::optional<WeightRevisionLease> GetWeightLease(
        uint64_t lease_id) const override;
    std::optional<WeightRevisionLease> GetWeightLeaseTombstone(
        uint64_t lease_id) const override;
    bool RemoveWeightLease(uint64_t lease_id,
                           const WeightRevisionIdentity& identity,
                           uint64_t fenced_metadata_generation) override;
    bool PutWeightOperation(const WeightResidencyOperation& operation) override;
    std::optional<WeightResidencyOperation> GetWeightOperation(
        uint64_t operation_id) const override;
    bool RestoreWeightMetadata(const WeightMetadataSnapshot& snapshot);
    WeightMetadataSnapshot SnapshotWeightMetadata() const;
    bool ApplyObjectReplicaMutation(
        const std::string& tenant_id, const std::string& key,
        const ObjectReplicaMutation& mutation) override;
    bool RestoreObjectReplicas(const ObjectReplicaSnapshot& snapshot);
    ObjectReplicaSnapshot SnapshotObjectReplicas() const;
    bool HasObjectReplicaState() const;

    void Snapshot(std::vector<StandbyObjectEntry>& out) const;
    bool ValidateReplicaIds(ReplicaID& max_replica_id) const;
    bool DrainChunk(size_t count, std::vector<StandbyObjectEntry>& out);
    ScopedSnapshotReader OpenSnapshotReader() const;

   private:
    WeightMetadataSnapshot SnapshotWeightMetadataLocked() const;
    ObjectReplicaSnapshot SnapshotObjectReplicasLocked() const;

    mutable std::shared_mutex mutex_;
    TenantStore store_;
    StandbySegmentRegistry segment_registry_;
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
