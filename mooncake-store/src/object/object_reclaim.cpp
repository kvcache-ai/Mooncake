#include "object/object_reclaim.h"

#include <algorithm>
#include <utility>

#include "master_metric_manager.h"

namespace mooncake {

static bool HasCompletedMemoryCacheReplica(const ObjectMetadata& metadata) {
    return metadata.HasReplica([](const Replica& replica) {
        return replica.is_memory_replica() && replica.is_completed();
    });
}

static bool HasCompletedDiskCacheReplica(const ObjectMetadata& metadata) {
    return metadata.HasReplica([](const Replica& replica) {
        return (replica.is_disk_replica() || replica.is_local_disk_replica()) &&
               replica.is_completed();
    });
}

void SyncCacheTotalAccounting(ObjectMetadata& metadata) {
    const bool has_memory_cache_replica =
        HasCompletedMemoryCacheReplica(metadata);
    const bool has_disk_cache_replica = HasCompletedDiskCacheReplica(metadata);

    if (!metadata.memory_cache_total_accounted && has_memory_cache_replica) {
        MasterMetricManager::instance().inc_mem_cache_nums();
        metadata.memory_cache_total_accounted = true;
    } else if (metadata.memory_cache_total_accounted &&
               !has_memory_cache_replica) {
        MasterMetricManager::instance().dec_mem_cache_nums();
        metadata.memory_cache_total_accounted = false;
    }

    if (!metadata.disk_cache_total_accounted && has_disk_cache_replica) {
        MasterMetricManager::instance().inc_file_cache_nums();
        metadata.disk_cache_total_accounted = true;
    } else if (metadata.disk_cache_total_accounted && !has_disk_cache_replica) {
        MasterMetricManager::instance().dec_file_cache_nums();
        metadata.disk_cache_total_accounted = false;
    }
}

static void AccountCacheTotalRemoval(ObjectMetadata& metadata) {
    if (metadata.memory_cache_total_accounted) {
        MasterMetricManager::instance().dec_mem_cache_nums();
        metadata.memory_cache_total_accounted = false;
    }
    if (metadata.disk_cache_total_accounted) {
        MasterMetricManager::instance().dec_file_cache_nums();
        metadata.disk_cache_total_accounted = false;
    }
}

std::vector<Replica> ObjectReclaim::DetachReplicas(
    ObjectMetadata& metadata,
    const std::function<bool(const Replica&)>& select) {
    auto replicas = metadata.PopReplicas(select);
    SyncCacheTotalAccounting(metadata);
    return replicas;
}

void ObjectReclaim::EraseObject(const route::WriteGuard& guard,
                                ReleaseTarget target,
                                DeferredRelease& release) {
    auto& metadata = guard.metadata();
    AccountCacheTotalRemoval(metadata);
    if (metadata.CountReplicas() != 0) {
        release.Add(target, guard.key(), metadata.PopReplicas());
    }
    guard.TearDown();
}

std::optional<ObjectReclaim::Locked> ObjectReclaim::FinalizeRemoved(
    const TenantId& tenant, std::string_view key,
    std::span<const ReplicaID> ids, ReleaseTarget target,
    DeferredRelease& release, std::vector<ReplicaID>& detached) const {
    detached.clear();
    if (ids.empty()) return std::nullopt;
    auto* ns = namespaces_.Lookup(tenant);
    if (!ns) return std::nullopt;
    auto guard = ns->objects.Write(key);
    if (!guard) return std::nullopt;
    // IDs are process-unique, including after standby recovery. A retry
    // against a recreated key must not alter its accounting or tasks.
    auto matches = [ids](const Replica& r) {
        return r.status() == ReplicaStatus::REMOVED &&
               std::find(ids.begin(), ids.end(), r.id()) != ids.end();
    };
    if (!guard->metadata().HasReplica(matches)) return std::nullopt;
    auto replicas = DetachReplicas(guard->metadata(), matches);
    detached.reserve(replicas.size());
    for (const auto& r : replicas) detached.push_back(r.id());
    release.Add(target, guard->key(), std::move(replicas));
    return Locked{*ns, std::move(*guard)};
}

std::optional<ObjectReclaim::Locked> ObjectReclaim::FinalizeErase(
    const TenantId& tenant, const route::ObjectRef& object) const {
    auto* ns = namespaces_.Lookup(tenant);
    if (!ns) return std::nullopt;
    auto guard = ns->objects.Write(object);
    if (!guard) return std::nullopt;
    return Locked{*ns, std::move(*guard)};
}

}  // namespace mooncake
