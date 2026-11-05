#include "weight_store_backend.h"

#include <algorithm>
#include <shared_mutex>

#include "master_service.h"

namespace mooncake {

WeightStoreMemoryPressure MasterStoreBackend::GetMemoryPressure() const {
    return {
        .used_ratio = master_.segment_pool_.GetMemoryUsage().used_ratio(),
        .high_watermark = master_.eviction_high_watermark_ratio_,
        .eviction_ratio = master_.eviction_ratio_,
        .eviction_requested =
            master_.need_mem_eviction_.load(std::memory_order_relaxed),
    };
}

bool MasterStoreBackend::CanPublishWeightMutations() const {
    return master_.weight_management_mutations_enabled_;
}

bool MasterStoreBackend::CanPublishWeightLineageMutations() const {
    return master_.weight_lineage_mutations_enabled_;
}

PromotionQueueResult MasterStoreBackend::PromoteWeightObject(
    const TenantId& tenant_id, const std::string& key) {
    std::shared_lock<std::shared_mutex> shared_lock(
        master_.master_state_mutex_);
    // An explicit HOT operation bypasses promotion-on-hit and frequency gates.
    // Watermark, replica, and in-flight checks still apply.
    return master_.TryPushPromotionQueue(
        master_.MakeObjectIdentity(key, tenant_id), false, true);
}

std::vector<std::string> MasterStoreBackend::GetGroupMemberKeys(
    const TenantId& tenant_id, const std::string& group_id) const {
    return master_.GetGroupMemberKeys(tenant_id, group_id);
}

tl::expected<void, ErrorCode> MasterStoreBackend::RemoveObject(
    const std::string& key, const TenantId& tenant_id, bool force,
    bool allow_managed_weight) {
    return master_.RemoveObject(key, tenant_id, force, allow_managed_weight);
}

bool MasterStoreBackend::QueueManagedWeightMemberOffload(
    const WeightRevisionMetadata& revision, const std::string& key) {
    return master_.QueueManagedWeightMemberOffload(revision, key);
}

void MasterStoreBackend::EvictManagedWeightMembersToCold(
    const WeightRevisionMetadata& revision,
    const std::vector<std::string>& member_keys) {
    master_.EvictManagedWeightMembersToCold(revision, member_keys);
}

bool MasterStoreBackend::IsOpLogEnabled() const {
    return master_.ha_journal_.IsEnabled();
}

bool MasterStoreBackend::IsTenantSupported(const std::string& tenant_id) const {
    const TenantId tenant(tenant_id);
    return tenant.IsValid() && master_.ResolveRequestTenantId(tenant) == tenant;
}

tl::expected<OpLogEntry, ErrorCode>
MasterStoreBackend::AppendOpLogWithDurableFinalize(OpType type,
                                                   const std::string& tenant_id,
                                                   const std::string& key,
                                                   const std::string& payload,
                                                   DurableFinalize finalize) {
    auto seq = master_.AppendOpLogWithDurableFinalize(
        type, tenant_id, key, payload,
        [finalize](const OpLogEntry& entry) { finalize(entry); });
    if (!seq) {
        return tl::unexpected(seq.error());
    }
    // Durability success precedes callback completion; only failures may
    // complete this operation through the durability waiter.
    [[maybe_unused]] auto failure_notification =
        master_.ha_journal_.AwaitDurable(seq.value())
            .thenValue([finalize = std::move(finalize)](ErrorCode error) {
                if (error != ErrorCode::OK) {
                    finalize(tl::make_unexpected(error));
                }
            });
    OpLogEntry entry;
    entry.sequence_id = seq.value();
    entry.op_type = type;
    entry.tenant_id = tenant_id;
    entry.object_key = key;
    return entry;
}

WeightMetadataStore::Result<std::vector<WeightGroupMemberSnapshot>>
MasterStoreBackend::SnapshotWeightGroup(
    const WeightRevisionIdentity& identity,
    const std::string& payload_group_id) const {
    const TenantId tenant_id(identity.tenant_id);
    std::shared_lock<std::shared_mutex> shared_lock(
        master_.master_state_mutex_);
    // Read namespaces directly instead of MasterService::GetGroupMemberKeys to
    // avoid re-entering non-reentrant std::shared_mutex.
    const metadata::Namespace* ns = master_.namespaces_.Lookup(tenant_id);
    if (ns == nullptr) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    auto member_keys = ns->objects.GroupMembers(payload_group_id);
    if (member_keys.empty()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    std::sort(member_keys.begin(), member_keys.end());

    std::vector<WeightGroupMemberSnapshot> members;
    members.reserve(member_keys.size());
    for (const auto& key : member_keys) {
        MasterService::MetadataAccessorRO accessor(
            &master_, master_.MakeObjectIdentity(key, tenant_id));
        if (!accessor.Exists()) {
            return tl::make_unexpected(WeightManagementError::NOT_FOUND);
        }
        const auto& metadata = accessor.Get();
        if (metadata.group_id != payload_group_id) {
            return tl::make_unexpected(WeightManagementError::CONFLICT);
        }
        members.push_back(WeightGroupMemberSnapshot{
            .key = key,
            .residency_affinity_id = metadata.residency_affinity_id,
            .size = metadata.TotalLength(),
            .data_type = metadata.data_type,
            .readable = master_.HasReadableReplica(metadata),
            .has_memory = metadata.HasReplica([this](const Replica& replica) {
                return replica.is_memory_replica() &&
                       master_.IsReplicaReadable(replica);
            }),
            .has_cold = metadata.HasReplica([this](const Replica& replica) {
                return !replica.is_memory_replica() &&
                       master_.IsReplicaReadable(replica);
            }),
            .cold_replicas = {},
        });
        for (const auto& replica : metadata.GetAllReplicas()) {
            if (metadata.data_type != ObjectDataType::WEIGHT ||
                !replica.is_local_disk_replica() || !replica.is_completed())
                continue;
            const auto owner = replica.get_local_disk_client_id().value();
            members.back().cold_replicas.push_back(WeightColdReplicaToken{
                .key = key,
                .size = metadata.TotalLength(),
                .writer = metadata.client_id,
                .original_owner = owner,
                .reservation = replica.id(),
                .checksum = metadata.GetPart(0).checksum(),
                .affinity_id = metadata.residency_affinity_id,
                .current_owner = owner,
            });
        }
    }
    return members;
}

}  // namespace mooncake
