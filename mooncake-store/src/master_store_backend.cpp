#include "weight_store_backend.h"

#include <algorithm>
#include <shared_mutex>

#include "master_service.h"

namespace mooncake {

bool MasterStoreBackend::CanPublishWeightMutations() const {
    return master_.weight_management_mutations_enabled_;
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
    std::shared_lock lock(master_.master_state_mutex_);
    return ObjectStore::Weights(master_.objects_).Members(tenant_id, group_id);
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
    return ObjectStore::Weights(master_.objects_)
        .Snapshot(tenant_id, payload_group_id);
}

}  // namespace mooncake
