#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "common/transparent_string_hash.h"
#include "metadata_store.h"

namespace mooncake {

class StandbyMetadataStore final : public MetadataStore {
    using ObjectStore = std::unordered_map<std::string, StandbyObjectMetadata>;
    using TenantStore = std::unordered_map<std::string, ObjectStore>;

    // Power-of-two shard count that divides ObjectRoute::kStripeCount (1024)
    // using the same TransparentStringHash, so parallel shard-wise restore
    // maps distinct standby shards onto disjoint ObjectRoute stripes.
    static constexpr size_t kShardCount = 256;

    struct alignas(64) ObjectShard {
        mutable std::mutex mutex;
        TenantStore store;
        size_t key_count{0};
    };

   public:
    ~StandbyMetadataStore() override;

    static constexpr size_t ShardCount() noexcept { return kShardCount; }

    size_t ShardKeyCount(size_t shard_index) const {
        const auto& shard = shards_[shard_index];
        std::lock_guard<std::mutex> lock(shard.mutex);
        return shard.key_count;
    }

    class SnapshotCursor {
       public:
        SnapshotCursor(SnapshotCursor&&) = default;
        SnapshotCursor& operator=(SnapshotCursor&&) = default;
        SnapshotCursor(const SnapshotCursor&) = delete;
        SnapshotCursor& operator=(const SnapshotCursor&) = delete;

        bool done() const { return done_; }

       private:
        friend class StandbyMetadataStore;

        SnapshotCursor(const StandbyMetadataStore* store, size_t shard_index,
                       TenantStore::const_iterator tenant,
                       TenantStore::const_iterator tenant_end,
                       ObjectStore::const_iterator object, bool done)
            : store_(store),
              shard_index_(shard_index),
              tenant_(tenant),
              tenant_end_(tenant_end),
              object_(object),
              done_(done) {}

        const StandbyMetadataStore* store_;
        size_t shard_index_;
        TenantStore::const_iterator tenant_;
        TenantStore::const_iterator tenant_end_;
        ObjectStore::const_iterator object_;
        bool done_;
    };

    using MetadataStore::Exists;
    using MetadataStore::GetMetadata;
    using MetadataStore::PutMetadata;
    using MetadataStore::Remove;

    bool PutMetadata(const std::string& tenant_id, const std::string& key,
                     const StandbyObjectMetadata& metadata) override;
    bool PutMetadata(const std::string& tenant_id, const std::string& key,
                     StandbyObjectMetadata&& metadata) override;
    bool SupportsConcurrentShardApply() const noexcept override { return true; }
    size_t ShardIndexForKey(std::string_view key) const noexcept override {
        return ShardIndex(key);
    }
    void ApplyBatchKeyMutations(BatchKeyMutation* ops, const size_t* indices,
                                size_t count) override;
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
    bool ValidateAuxReplicaIds(ReplicaID& max_replica_id) const;
    bool DrainChunk(size_t count, std::vector<StandbyObjectEntry>& out);
    // Mutations must remain frozen for the lifetime of the returned cursor.
    SnapshotCursor BeginSnapshotTraversal() const;
    bool CopyNextSnapshotChunk(size_t count, SnapshotCursor& cursor,
                               std::vector<StandbyObjectEntry>& out) const;

    // Visits every object stored in `shard_index` without copying metadata.
    // Callback returns bool: false stops traversal early.
    template <typename Fn>
    void ForEachInShard(size_t shard_index, Fn&& fn) const {
        const auto& shard = shards_[shard_index];
        std::lock_guard<std::mutex> lock(shard.mutex);
        for (const auto& [tenant_id, objects] : shard.store) {
            for (const auto& [key, metadata] : objects) {
                if (!fn(tenant_id, key, metadata)) {
                    return;
                }
            }
        }
    }

   private:
    static size_t ShardIndex(std::string_view key) noexcept {
        return TransparentStringHash{}(key) & (kShardCount - 1);
    }

    static void ReleaseStoresParallel(std::vector<TenantStore>&& stores);

    // Lock order: aux_mutex_ before any ObjectShard::mutex; multiple shards
    // always locked in ascending shard index order.
    std::array<ObjectShard, kShardCount> shards_;
    std::atomic<size_t> total_key_count_{0};

    mutable std::mutex aux_mutex_;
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
