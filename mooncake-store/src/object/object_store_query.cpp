#include "object/object_access.h"

#include <algorithm>
#include <regex>
#include <utility>

namespace mooncake {

std::vector<std::optional<ObjectStore::Sources::Snapshot>>
ObjectStore::Sources::Inspect(const TenantId& tenant, Reads::Keys keys) const {
    std::vector<std::optional<Snapshot>> result(keys.size());
    auto* ns = store_.namespaces_.Lookup(tenant);
    if (!ns) return result;
    ns->objects.BatchRead(keys, [&](size_t i, const ObjectMetadata& meta,
                                    route::Generation generation,
                                    const route::ObjectState& state) {
        if (!meta.IsValid()) return;
        auto& snapshot =
            result[i].emplace(Snapshot{generation,
                                       meta.TotalLength(),
                                       meta.put_start_time,
                                       state.is_processing,
                                       state.replication_task() != nullptr,
                                       {}});
        for (const auto& replica : meta.GetAllReplicas()) {
            if (!replica.is_memory_replica() || !replica.is_readable())
                continue;
            const auto& session = replica.getClientSession();
            if (!session) continue;
            for (const auto& segment : replica.get_segment_names()) {
                if (segment)
                    snapshot.memory.push_back(
                        {replica.id(), session->ClientId(), *segment,
                         replica.is_busy(), SessionIdentity(session)});
            }
        }
    });
    return result;
}

std::vector<std::optional<ObjectStore::SourceRef>>
ObjectStore::LocalDisk::SourcesFor(const TenantId& tenant,
                                   const SessionIdentity& owner,
                                   Reads::Keys keys) const {
    std::vector<std::optional<SourceRef>> result(keys.size());
    const auto* ns = store_.namespaces_.Lookup(tenant);
    if (!ns) return result;
    ns->objects.BatchRead(
        keys, [&](size_t i, const ObjectMetadata& meta,
                  route::Generation version, const route::ObjectState& state) {
            if (state.is_processing) return;
            for (const auto& r : meta.GetAllReplicas()) {
                if (r.is_local_disk_replica() &&
                    owner.Matches(r.getClientSession()) && r.is_readable()) {
                    result[i] = SourceRef{{std::string(keys[i]), version},
                                          r.id(),
                                          meta.put_start_time,
                                          owner};
                    break;
                }
            }
        });
    return result;
}

std::vector<std::optional<ObjectStore::Backings::Match>>
ObjectStore::Backings::Resolve(const TenantId& tenant,
                               std::span<const KeyReplicaId> candidates) const {
    std::vector<std::string_view> keys;
    keys.reserve(candidates.size());
    for (const auto& candidate : candidates)
        keys.emplace_back(candidate.object.key);
    std::vector<std::optional<Match>> result(keys.size());
    const auto* ns = store_.namespaces_.Lookup(tenant);
    if (!ns) return result;
    // A non-serving standby range is still a valid match. Select only
    // the nominated backing while holding the same batch read guard.
    ns->objects.BatchRead(
        std::span<const std::string_view>(keys),
        [&](size_t i, const ObjectMetadata& meta, route::Generation generation,
            const route::ObjectState&) {
            const auto& expected = candidates[i];
            if (generation != expected.object.generation) return;
            for (const auto& replica : meta.GetAllReplicas()) {
                if (replica.id() != expected.id ||
                    !replica.is_live_memory_replica())
                    continue;
                result[i] =
                    Match{replica.get_descriptor().get_memory_descriptor(),
                          BackingIdentity(replica)};
                break;
            }
        });
    return result;
}

bool ObjectStore::Inspection::Matches(const SourceRef& source) const {
    if (!Exists() || guard_->generation() != source.object.generation ||
        guard_->key() != source.object.key ||
        Get().put_start_time != source.write_started)
        return false;
    return Get().HasReplica([&](const Replica& r) {
        return r.id() == source.id && r.is_readable() &&
               source.session.Matches(r.getClientSession());
    });
}

bool ObjectStore::Drain::Replicating(const TenantId& tenant,
                                     const route::ObjectRef& candidate) const {
    const auto* ns = store_.namespaces_.Lookup(tenant);
    if (!ns) return false;
    auto guard = ns->objects.Read(candidate);
    return guard && guard->state().replication_task();
}

std::vector<Replica::Descriptor> ObjectStore::GetReadableReplicaDescriptors(
    const ObjectMetadata& metadata) {
    std::vector<Replica::Descriptor> descriptors;
    descriptors.reserve(metadata.CountReplicas());
    for (const auto& replica : metadata.GetAllReplicas()) {
        Replica::Descriptor descriptor;
        if (replica.getReadableDescriptor(descriptor)) {
            descriptors.push_back(std::move(descriptor));
        }
    }
    return descriptors;
}

bool ObjectStore::HasReadableReplica(const ObjectMetadata& metadata) {
    return metadata.HasReplica(
        [](const Replica& replica) { return replica.is_readable(); });
}

ObjectStore::BatchReadResult ObjectStore::BatchRead(
    const TenantId& tenant, std::span<const std::string_view> keys,
    ReadOptions options) const {
    BatchReadResult result;
    if (keys.empty()) return result;
    const auto* ns = namespaces_.Lookup(tenant);
    const auto missing = tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    if (options.projection == ReadProjection::kExistenceOnly) {
        result.presence.resize(keys.size(), false);
        if (!ns) return result;
        const auto deadline =
            options.grant_lease ? Clock::now() + ttl_ : Clock::time_point{};
        ns->objects.BatchRead(keys, [&](size_t i,
                                        const ObjectMetadata& metadata) {
            if (!metadata.GetPart(0).length() || !HasReadableReplica(metadata))
                return;
            result.presence[i] = true;
            if (options.grant_lease) metadata.ExtendReadLeaseTo(deadline);
        });
        return result;
    }
    result.items.resize(keys.size(), missing);
    if (!ns) return result;
    ns->objects.BatchRead(keys, [&](size_t i, const ObjectMetadata& metadata) {
        if (!metadata.IsValid()) return;
        auto replicas = GetReadableReplicaDescriptors(metadata);
        if (replicas.empty()) {
            if (!options.grant_lease ||
                !metadata.AllReplicas([](const Replica& replica) {
                    return replica.status() == ReplicaStatus::REMOVED;
                })) {
                result.items[i] =
                    tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
            }
            return;
        }
        if (options.grant_lease) metadata.GrantReadLease(ttl_);
        result.items[i] =
            ReadResult{std::move(replicas), metadata.GetPart(0).checksum(),
                       metadata.TotalLength()};
    });
    return result;
}

std::vector<std::string> ObjectStore::GroupMembers(
    const TenantId& tenant_id, const std::string& group_id) const {
    const metadata::Namespace* ns = namespaces_.Lookup(tenant_id);
    if (ns == nullptr) {
        return {};
    }
    return ns->objects.GroupMembers(group_id);
}

ObjectStore::ScanPage ObjectStore::ScanKeys(const TenantId& tenant,
                                            std::string_view prefix,
                                            size_t first,
                                            bool readable_only) const {
    constexpr size_t stripes_per_page = 8;
    constexpr size_t count = route::ObjectRoute::kStripeCount;
    const auto* ns = namespaces_.Lookup(tenant);
    ScanPage page;
    if (!ns || first >= count) return page;
    const size_t end = std::min(count, first + stripes_per_page);
    for (auto object : ns->objects.ReadCursor(first, end)) {
        if (object.key().starts_with(prefix) &&
            (!readable_only || HasReadableReplica(object.metadata())))
            page.objects.push_back(object.ref());
    }
    if (end != count) page.next_stripe = end;
    return page;
}

std::vector<std::string> ObjectStore::Keys(const TenantId& tenant_id) const {
    std::vector<std::string> keys;
    std::optional<size_t> next = 0;
    while (next) {
        auto page = ScanKeys(tenant_id, {}, *next, true);
        for (auto& object : page.objects) keys.push_back(std::move(object.key));
        next = page.next_stripe;
    }
    return keys;
}

tl::expected<ObjectStore::ReplicaMap, ErrorCode> ObjectStore::Match(
    const TenantId& tenant_id, const std::regex& pattern) const {
    std::unordered_map<std::string, std::vector<Replica::Descriptor>> results;
    const metadata::Namespace* ns = namespaces_.Lookup(tenant_id);
    if (ns == nullptr) {
        return results;
    }
    for (auto object : ns->objects.ReadCursor()) {
        const std::string& key = object.key();
        if (std::regex_search(key, pattern)) {
            const auto& metadata = object.metadata();
            auto replica_list = GetReadableReplicaDescriptors(metadata);

            if (replica_list.empty()) {
                LOG(WARNING)
                    << "key=" << key
                    << " matched by regex, but has no complete replicas.";
                continue;
            }

            results.emplace(key, std::move(replica_list));
            metadata.GrantReadLease(ttl_);
        }
    }

    return results;
}

tl::expected<std::vector<WeightGroupMemberSnapshot>, WeightManagementError>
ObjectStore::Weights::Snapshot(const TenantId& tenant_id,
                               const std::string& payload_group_id) const {
    const auto* ns = store_.namespaces_.Lookup(tenant_id);
    if (!ns) return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    auto member_keys = ns->objects.GroupMembers(payload_group_id);
    if (member_keys.empty()) {
        return tl::make_unexpected(WeightManagementError::NOT_FOUND);
    }
    std::sort(member_keys.begin(), member_keys.end());

    std::vector<WeightGroupMemberSnapshot> members;
    members.reserve(member_keys.size());
    for (const auto& key : member_keys) {
        auto guard = ns->objects.Read(key);
        if (!guard || !guard->metadata().IsValid()) {
            return tl::make_unexpected(WeightManagementError::NOT_FOUND);
        }
        const auto& metadata = guard->metadata();
        if (metadata.group_id != payload_group_id) {
            return tl::make_unexpected(WeightManagementError::CONFLICT);
        }
        auto& member = members.emplace_back();
        member.key = key;
        member.residency_affinity_id = metadata.residency_affinity_id;
        member.size = metadata.TotalLength();
        member.data_type = metadata.data_type;
        for (const auto& replica : metadata.GetAllReplicas()) {
            if (replica.is_readable()) {
                member.readable = true;
                if (replica.is_memory_replica())
                    member.has_memory = true;
                else
                    member.has_cold = true;
            }
            // Recovery also needs completed disk copies that are temporarily
            // offline.
            if (metadata.data_type != ObjectDataType::WEIGHT ||
                !replica.is_local_disk_replica() || !replica.is_completed())
                continue;
            const auto owner = replica.get_local_disk_client_id().value();
            member.cold_replicas.push_back(WeightColdReplicaToken{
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

size_t ObjectStore::QuotaControl::ObjectCount(const TenantId& tenant) const {
    const auto* ns = objects_.namespaces_.Lookup(tenant);
    return ns ? ns->objects.ObjectCount() : 0;
}

std::vector<TenantId> ObjectStore::ActiveTenants() const {
    std::vector<TenantId> tenants;
    namespaces_.Visit([&](const TenantId& id, const metadata::Namespace& ns) {
        if (ns.objects.ObjectCount()) tenants.push_back(id);
    });
    return tenants;
}

std::vector<std::string> ObjectStore::InFlightKeys(
    const TenantId& tenant) const {
    const auto* ns = namespaces_.Lookup(tenant);
    return ns ? ns->InFlightKeys() : std::vector<std::string>{};
}

size_t ObjectStore::Count() const {
    size_t total = 0;
    namespaces_.Visit(
        [&total](const TenantId& /*tenant_id*/, metadata::Namespace& ns) {
            total += ns.objects.ObjectCount();
        });
    return total;
}

ObjectStore::RemovalCandidates ObjectStore::FindRemovable(
    const TenantId& tenant, bool force, Clock::time_point now,
    const std::function<bool(const std::string&)>& matches) const {
    RemovalCandidates result;
    const auto* ns = namespaces_.Lookup(tenant);
    if (!ns) return result;
    for (auto object : ns->objects.ReadCursor()) {
        if (matches && !matches(object.key())) continue;
        if (CheckRemovable(object.metadata(), object.state(), force, now)) {
            result.objects.push_back(object.ref());
        } else {
            result.skipped = true;
        }
    }
    return result;
}

bool ObjectStore::StaleSelection::operator()(const Replica& replica) const {
    if (!disk_owner && !retired) return IsStale(replica);
    if (!replica.is_completed()) return false;
    if (replica.is_local_disk_replica()) {
        if (replica.get_local_disk_client_id() != disk_owner) return false;
        return !retired || !replica.getClientSession() ||
               replica.isAffiliatedWith(retired);
    }
    return retired && replica.is_memory_replica() &&
           replica.isAffiliatedWith(retired);
}

std::vector<route::ObjectRef> ObjectStore::FindStale(
    const TenantId& tenant, const StaleSelection& stale) const {
    std::vector<route::ObjectRef> found;
    const auto* ns = namespaces_.Lookup(tenant);
    if (!ns) return found;
    for (auto object : ns->objects.ReadCursor()) {
        const auto& metadata = object.metadata();
        const auto* round = object.state().piece_write();
        if (metadata.HasReplica(stale) || !metadata.IsValid() ||
            (round && !round->AreTargetsValid(metadata.GetAllReplicas())))
            found.push_back(object.ref());
    }
    return found;
}

bool ObjectStore::UnusedNoF(const Replica& r) {
    return r.is_nof_replica() && r.is_completed() && !r.is_busy();
}

bool ObjectStore::CanDropNoF(const metadata::ObjectView& object,
                             Clock::time_point now) const {
    const auto& metadata = object.metadata();
    return !metadata.IsHardPinned() && metadata.IsLeaseExpired(now) &&
           !IsSoftPinActive(object, now) && metadata.HasReplica(UnusedNoF);
}

ObjectStore::NoFScan ObjectStore::Eviction::NoFCandidates(
    const TenantId& tenant, Clock::time_point now) const {
    NoFScan result;
    const auto* ns = store_.namespaces_.Lookup(tenant);
    if (!ns) return result;
    for (auto object : ns->objects.ReadCursor()) {
        ++result.count;
        if (!store_.CanDropNoF(ns->View(object), now)) continue;
        const auto& metadata = object.metadata();
        if (store_.hooks_.is_protected &&
            store_.hooks_.is_protected(metadata.group_id))
            continue;
        const auto control = store_.KindControl(metadata);
        if (control != KVCacheEvictControl::PROTECT)
            result.candidates.push_back(
                {object.ref(), control == KVCacheEvictControl::DEFER});
    }
    return result;
}

std::optional<ObjectStore::Drain::SourceInfo> ObjectStore::Drain::InspectSource(
    const TenantId& tenant, const std::string& key,
    const std::string& source) const {
    const auto* ns = store_.namespaces_.Lookup(tenant);
    if (!ns) return std::nullopt;
    auto guard = ns->objects.Read(key);
    if (!guard) return std::nullopt;
    const auto& metadata = guard->metadata();
    const auto& state = guard->state();
    auto segments = metadata.GetReplicaSegmentNames();
    if (std::find(segments.begin(), segments.end(), source) == segments.end()) {
        return std::nullopt;
    }
    const bool busy =
        state.is_processing || state.replication_task() ||
        state.offloading_task() ||
        !metadata.AllReplicas(&Replica::fn_is_completed) ||
        !metadata.HasReplica([&source](const Replica& replica) {
            if (!replica.is_readable() || replica.is_busy()) return false;
            const auto names = replica.get_segment_names();
            return std::find(names.begin(), names.end(), source) != names.end();
        });
    return SourceInfo{guard->generation(),
                      metadata.TotalLength(),
                      std::move(segments),
                      busy,
                      !metadata.IsLeaseExpired(),
                      metadata.AllReplicas(&Replica::fn_is_memory_replica)};
}

ObjectStore::Drain::Cursor::Cursor(const ObjectStore& store) : store_(store) {
    store_.namespaces_.Visit(
        [&](const TenantId& id, const metadata::Namespace&) {
            tenants_.push_back(id);
        });
}

bool ObjectStore::Drain::Cursor::Next(
    const std::unordered_map<std::string_view, size_t>& sources,
    std::vector<SegmentMatch>& matches) {
    matches.clear();
    if (tenant_ >= tenants_.size()) return false;
    const auto& tenant = tenants_[tenant_];
    const auto* ns = store_.namespaces_.Lookup(tenant);
    if (!ns || stripe_ >= route::ObjectRoute::kStripeCount) return false;
    // A namespace outlives a scan. Only its stripe number is kept across calls.
    constexpr size_t stripes_per_page = 8;
    const size_t end =
        std::min(stripe_ + stripes_per_page, route::ObjectRoute::kStripeCount);
    for (auto object : ns->objects.ReadCursor(stripe_, end)) {
        const auto names = object.metadata().GetReplicaSegmentNames();
        for (auto it = names.begin(); it != names.end(); ++it) {
            const auto match = sources.find(*it);
            if (match != sources.end() &&
                std::find(names.begin(), it, *it) == it) {
                matches.push_back({tenant, object.ref(), match->second});
            }
        }
    }
    stripe_ = end;
    if (end == route::ObjectRoute::kStripeCount) {
        ++tenant_;
        stripe_ = 0;
    }
    return tenant_ != tenants_.size();
}

}  // namespace mooncake
