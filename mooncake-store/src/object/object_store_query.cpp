#include "internal.h"

namespace mooncake {

ObjectStore::ObjectStore(SegmentPool& pool, HaJournal& journal, Options options)
    : state_(std::make_shared<State>(pool, journal, std::move(options))) {}

ObjectStore::State::State(SegmentPool& p, HaJournal& log, Options opts)
    : pool(p),
      journal(log),
      options(std::move(opts)),
      directory([this](const TenantId& tenant) {
          auto* quota = options.quota;
          return std::make_unique<metadata::Namespace>(
              tenant, quota,
              quota ? quota->OnNamespaceCreated(tenant) : nullptr,
              std::make_unique<metadata::LeaseEvictionIndex>(
                  metadata::LeaseEvictionIndex::Options{
                      .defer_until_soft_pin_expiry =
                          !options.evict_soft_pinned}),
              options.observer);
      }),
      evictor(directory, *this,
              options.offload_queue && !journal.IsEnabled()
                  ? static_cast<eviction::Reclaimer&>(
                        offloading.emplace(*this, *this, options.offload))
                  : *this,
              {}, options.workers) {}
ObjectStore::~ObjectStore() = default;

ObjectStore::ReadResults ObjectStore::BatchRead(const TenantId& tenant,
                                                Batch<std::string_view> keys,
                                                ReadOptions options) const {
    return ReadBatch(tenant, keys, options);
}
ObjectStore::ReadResults ObjectStore::BatchRead(const TenantId& tenant,
                                                Batch<std::string> keys,
                                                ReadOptions options) const {
    return ReadBatch(tenant, keys, options);
}

template <class Key>
ObjectStore::ReadResults ObjectStore::ReadBatch(const TenantId& tenant,
                                                Batch<Key> keys,
                                                ReadOptions options) const {
    ReadResults out;
    const auto* ns = state_->directory.Lookup(tenant);
    const auto missing = tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
    std::optional<Clock::time_point> deadline;
    if (options.grant_lease) deadline = Clock::now() + state_->options.lease;
    if (options.projection == Projection::kExistenceOnly) {
        out.presence.resize(keys.size(), false);
        if (!ns) return out;
        ns->objects.BatchReadKeys(
            keys, [&](size_t i, const ObjectMetadata& m, auto, bool) {
                if (!m.GetPart(0).length() || !m.HasReplica(Replica::Readable))
                    return;
                if (deadline) m.ExtendReadLeaseTo(*deadline);
                out.presence[i] = true;
            });
        return out;
    }
    if (options.projection == Projection::kFullInspect) {
        out.inspections.resize(keys.size(), missing);
        if (!ns) return out;
        ns->objects.BatchReadKeys(keys, [&](size_t i, const ObjectMetadata& m,
                                            route::Generation gen,
                                            bool processing) {
            if (deadline && m.HasReplica(Replica::Readable))
                m.ExtendReadLeaseTo(*deadline);
            out.inspections[i].emplace(
                Version{gen, m.put_start_time}, m.TotalLength(), processing,
                processing || m.HasReplica(&Replica::fn_is_busy),
                !m.IsLeaseExpired(), m.group_id, m.residency_affinity_id,
                m.data_type, m.kv_cache_kind, m.client_id,
                m.GetPart(0).checksum());
            auto& row = *out.inspections[i];
            row.locations.reserve(m.CountReplicas());
            for (const auto& r : m.GetAllReplicas()) {
                auto& loc = row.locations.emplace_back(
                    r.id(), r.type(), r.status(), r.is_available(), r.is_busy(),
                    r.get_segment_names(), r.get_local_disk_client_id());
                if (r.is_live_memory_replica()) {
                    if (const auto& session = r.getClientSession())
                        loc.holder = session->ClientId();
                    loc.memory = r.get_descriptor().get_memory_descriptor();
                }
            }
        });
        return out;
    }
    out.reads.resize(keys.size(), missing);
    if (!ns) return out;
    ns->objects.BatchReadKeys(keys, [&](size_t i, const ObjectMetadata& m,
                                        route::Generation, bool) {
        if (!m.IsValid()) return;
        Read row{{}, m.GetPart(0).checksum(), m.TotalLength()};
        row.replicas.reserve(m.CountReplicas());
        for (const auto& r : m.GetAllReplicas()) {
            if (!r.is_completed()) continue;
            if (!r.getDescriptorIfAvailable(row.replicas.emplace_back()))
                row.replicas.pop_back();
        }
        if (row.replicas.empty()) {
            if (!m.AllReplicas([](const Replica& r) {
                    return r.status() == ReplicaStatus::REMOVED;
                }))
                out.reads[i] = tl::unexpected(ErrorCode::REPLICA_IS_NOT_READY);
            return;
        }
        if (deadline) m.ExtendReadLeaseTo(*deadline);
        out.reads[i] = std::move(row);
    });
    return out;
}

std::vector<std::string> ObjectStore::ScanKeys(const TenantId& tenant,
                                               Group group) const {
    const auto* ns = state_->directory.Lookup(tenant);
    if (!ns || group.id.empty()) return {};
    return ns->objects.GroupMembers(group.id);
}

ObjectStore::Page ObjectStore::ScanKeys(const TenantId& tenant,
                                        Scan query) const {
    Page page;
    const auto* ns = state_->directory.Lookup(tenant);
    if (!ns) return page;
    constexpr size_t count = route::ObjectRoute::kStripeCount;
    if (query.first_stripe >= count) return page;
    auto end = std::min(count, query.first_stripe + 8);
    for (auto object : ns->objects.ReadCursor(query.first_stripe, end)) {
        if (!object.key().starts_with(query.prefix)) continue;
        const auto& m = object.metadata();
        if (query.readable_only && !m.HasReplica(Replica::Readable)) continue;
        page.objects.push_back(object.ref());
        if (query.include_segments)
            page.segments.push_back(m.GetReplicaSegmentNames());
    }
    if (end != count) page.next_stripe = end;
    return page;
}

}  // namespace mooncake
