#include "internal.h"

#include <algorithm>
#include <type_traits>

#include <boost/unordered/unordered_flat_map.hpp>

#include "config/replica_selection_config.h"
#include "segment/pool.h"

namespace mooncake {

// All views point into cfg, placement or the caller's key/host strings.
static ReplicaAllocationRequest MemoryRequest(
    const ReplicateConfig& cfg, const ResolvedPlacement& placement,
    std::string_view key, size_t bytes, std::string_view host, size_t i) {
    ReplicaAllocationRequest req;
    req.replicas = {bytes, cfg.replica_num};
    auto& dest = req.placement;
    dest.preferred_segment_name = cfg.preferred_segment;
    if (dest.preferred_segment_name.empty())
        dest.preferred_segment_names = cfg.preferred_segments;
    if (StoreHcaAffinityEnabled()) {
        if (cfg.per_key_preferred_hca_names)
            dest.preferred_hca_names = cfg.per_key_preferred_hca_names->at(i);
        else if (cfg.preferred_hca_names)
            dest.preferred_hca_names = *cfg.preferred_hca_names;
    }
    dest.fabric_domain = placement.fabric_domain;
    dest.requester = placement.requester;
    if (!host.empty() && !cfg.fabric_domain && !cfg.requester_placement &&
        !cfg.requester_self_id)
        req.host_affinity = {host, key};
    return req;
}

static bool OrdinaryMemory(const ObjectMetadata& m) {
    return m.AllReplicas([](const Replica& r) {
        return r.is_memory_replica() && r.status() != ReplicaStatus::REMOVED;
    });
}

static ObjectStore::Targets Begin(const route::WriteGuard& slot,
                                  std::string session,
                                  ResolvedSoftPinRequest pin) {
    auto& m = slot.metadata();
    std::vector<Replica::Descriptor> destinations;
    destinations.reserve(m.CountReplicas());
    std::unordered_set<ReplicaID> ids;
    for (auto& r : m.MutablePart(0).replicas()) {
        if (r.is_completed()) r.mark_processing();
        destinations.push_back(r.get_descriptor());
        if (r.is_processing() &&
            (!session.empty() || pin.action != SoftPinAction::PRESERVE))
            ids.insert(r.id());
    }
    if (!session.empty()) m.BeginSessionTag(std::move(session), ids);
    if (pin.action != SoftPinAction::PRESERVE)
        m.BeginSoftPinAction(pin, std::move(ids));
    slot.state().is_processing = true;
    return {{slot.generation(), m.put_start_time}, std::move(destinations)};
}

ObjectStore::PutResults ObjectStore::BatchPut(const TenantId& tenant,
                                              const PutBatchReq& req) {
    const auto& cfg = req.config;
    const size_t n = req.keys.size();
    auto expected = [&](size_t i) {
        return req.expected.empty() ? Version{} : req.expected[i];
    };
    PutResults out;
    out.items.resize(n, tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (!n || !tenant.IsValid() || req.sizes.size() != n ||
        (!req.expected.empty() && req.expected.size() != n) ||
        !cfg.HasValidBatchPerKeyHints(n) || !cfg.replica_num ||
        cfg.nof_replica_num || cfg.dfs_replica_num ||
        cfg.shared_nvme_kv_replica_num)
        return out;
    auto placement = ResolvePlacementRequest(cfg);
    if (!placement) {
        out.items.assign(n, tl::unexpected(placement.error()));
        return out;
    }
    state_->discarded.ReleaseDue(Clock::now());
    auto& ns = state_->directory.GetOrCreate(tenant);
    auto occupied = [&](const ObjectMetadata& m, bool processing) {
        if (m.HasReplica(Replica::Readable)) {
            m.GrantReadLease(state_->options.lease);
            return true;
        }
        // A suspected owner retains its allocation. Only serving copies
        // grant a read lease. A pending write owns its slot until expiry.
        if (processing &&
            m.put_start_time + state_->options.discard > Clock::now())
            return true;
        return m.HasReplica([](const Replica& r) {
            return r.is_completed() && r.is_memory_replica() &&
                   !r.has_invalid_mem_handle();
        });
    };
    // Probe insertions even in a mixed batch. Recheck under the write lock.
    if (req.expected.empty() ||
        std::ranges::any_of(req.expected,
                            [](const Version& v) { return !v.generation; }))
        ns.objects.BatchReadKeys(
            req.keys, [&](size_t i, const ObjectMetadata& m, route::Generation,
                          bool processing) {
                if (!expected(i).generation && req.sizes[i] &&
                    occupied(m, processing))
                    out.items[i] =
                        tl::unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
            });
    using E = ErrorCode;
    auto install = [&](SegmentPool::Allocation& allocation) -> PutResult {
        const auto i = allocation.index;
        const auto replace = expected(i);
        const auto bytes = req.sizes[i];
        auto& targets = allocation.replicas;
        std::vector<Replica> retired;
        auto slot = ns.objects.WriteKey(req.keys[i]);
        if (replace.generation &&
            (!slot.has_object() || slot.generation() != replace.generation ||
             slot.metadata().put_start_time != replace.started))
            return tl::unexpected(E::INVALID_VERSION);
        if (slot.has_object()) {
            auto& m = slot.metadata();
            if (!replace.generation && occupied(m, slot.state().is_processing))
                return tl::unexpected(E::OBJECT_ALREADY_EXISTS);
            if (state_->Protected(m) || !OrdinaryMemory(m) ||
                m.HasReplica(&Replica::fn_is_busy) ||
                (replace.generation && slot.state().is_processing))
                return tl::unexpected(E::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        if (bytes > UINT64_MAX / cfg.replica_num)
            return tl::unexpected(E::INVALID_PARAMS);
        if (auto ok = ns.Grow(slot, bytes * cfg.replica_num); !ok)
            return tl::unexpected(ok.error());
        if (allocation.error == E::INVALID_PARAMS)
            return tl::unexpected(allocation.error);
        if (allocation.error != E::OK || targets.empty() ||
            !std::ranges::all_of(targets, &Replica::is_available)) {
            const auto& diag = allocation.diagnostics;
            out.allocation_pressure |= diag.has_sufficient_active_entry_count &&
                                       diag.has_serving_capacity_for_size;
            return tl::unexpected(E::NO_AVAILABLE_HANDLE);
        }
        auto group = cfg.group_ids ? cfg.group_ids->at(i) : "";
        auto affinity =
            cfg.residency_affinity_ids ? cfg.residency_affinity_ids->at(i) : "";
        auto type = cfg.data_type;
        auto kind = cfg.KVCacheKindForKey(i);
        auto hard = cfg.with_hard_pin;
        std::optional<Clock::time_point> pin;
        std::string session;
        const auto now = Clock::now();
        if (slot.has_object()) {
            auto& old = slot.metadata();
            group = old.group_id;
            affinity = old.residency_affinity_id;
            hard |= old.IsHardPinned();
            session = std::move(old.session_id);
            if (type == ObjectDataType::UNKNOWN) type = old.data_type;
            if (type == old.data_type && !cfg.kv_cache_kinds)
                kind = old.kv_cache_kind;
            pin = old.GetCommittedSoftPinTimeout();
            if (pin && *pin <= now) {
                state_->deadlines.Remove(tenant.MakeScopedKey(slot.key()));
                pin.reset();
            }
            auto deadline = old.EvictionDeadline();
            if (slot.state().is_processing)
                deadline = std::max(
                    deadline, old.put_start_time + state_->options.release);
            ns.BeforeReplace(slot);
            retired = old.PopReplicas();
            State::SyncObjectCounts(old);
            slot.TearDown();
            if (deadline > now)
                state_->discarded.Add(std::move(retired), deadline);
        }
        slot.Publish(req.writer, now, bytes, std::move(targets), pin, hard,
                     type, std::move(group), std::move(affinity), kind);
        slot.metadata().session_id = std::move(session);

        return Begin(slot, cfg.session_ids ? cfg.session_ids->at(i) : "",
                     req.soft_pin);
    };

    std::vector<SegmentPool::Allocation> work;
    work.reserve(n);
    boost::unordered_flat_map<std::string_view, size_t> first;
    std::vector<std::pair<size_t, size_t>> duplicates;
    if (n > 1) first.reserve(n);
    for (size_t i = 0; i < n; ++i) {
        const auto& key = req.keys[i];
        if (!req.sizes[i] || key.empty() ||
            out.items[i].error() == E::OBJECT_ALREADY_EXISTS)
            continue;
        if (n > 1) {
            auto [it, inserted] = first.try_emplace(key, i);
            if (!inserted) {
                duplicates.emplace_back(i, it->second);
                continue;
            }
        }
        auto& row = work.emplace_back();
        row.index = i;
        row.request = MemoryRequest(cfg, *placement, key, req.sizes[i],
                                    req.writer_host, i);
    }
    state_->pool.BatchAllocate(work, cfg.prefer_alloc_in_same_node,
                               state_->options.free_ratio_first);
    for (auto& row : work) out.items[row.index] = install(row);
    for (auto [i, prior] : duplicates) {
        auto e = expected(i).generation ? E::INVALID_VERSION
                                        : E::OBJECT_ALREADY_EXISTS;
        out.items[i] =
            tl::unexpected(out.items[prior] ? e : out.items[prior].error());
    }
    return out;
}

ObjectStore::Pin::Pin(std::shared_ptr<const Origin> origin, std::string key,
                      Replica& source)
    : origin_(std::move(origin)), key_(std::move(key)), held_(source.Pin()) {}

ObjectStore::Pin::~Pin() {
    if (!held_) return;
    // A cancelled task still needs the key guard to refile the eviction index.
    if (auto store = origin_->store.lock()) {
        BatchWriter writer(*store, tenant(), Atomicity::kPerKey);
        const auto cancel = PinChange::Release(*this);
        writer.PinReplicas({&cancel, 1}, false);
        (void)writer.Finish();
    }
}

ObjectStore::Pin& ObjectStore::Pin::operator=(Pin&& other) noexcept {
    if (this != &other) {
        Pin retired(std::move(*this));
        origin_ = std::move(other.origin_);
        key_ = std::move(other.key_);
        held_ = std::move(other.held_);
    }
    return *this;
}

ObjectStore::BatchWriter::BatchWriter(State& store,
                                      std::optional<TenantId> tenant,
                                      Atomicity mode)
    : store_(store), tenant_(std::move(tenant)), mode_(mode) {
    if (tenant_ ? !tenant_->IsValid() : mode != Atomicity::kAllOrNone)
        mode_.reset();
}
ObjectStore::BatchWriter::BatchWriter(BatchWriter&&) noexcept = default;
ObjectStore::BatchWriter::~BatchWriter() = default;

ObjectStore::Change& ObjectStore::BatchWriter::Row(size_t i,
                                                   std::string_view key) {
    if (i < rows_.size() && rows_[i].key == key) return rows_[i];
    const auto hash = TransparentStringHash{}(key);
    if (rows_.size() == rows_.capacity()) {
        if (auto it = keys_.find(PrehashedStringView{key, hash});
            it != keys_.end())
            return rows_[it->second];
        // Moving inline strings invalidates the views, not the hashes.
        keys_.clear();
        rows_.reserve(2 * rows_.size());
        for (size_t j = 0; j < rows_.size(); ++j)
            keys_.emplace(PrehashedStringView{rows_[j].key, rows_[j].hash}, j);
    }
    auto& row = rows_.emplace_back();
    row.key = key;
    row.hash = hash;
    const auto [it, inserted] =
        keys_.emplace(PrehashedStringView{row.key, hash}, rows_.size() - 1);
    if (!inserted) rows_.pop_back();
    return rows_[it->second];
}

template <class T, class Stage>
void ObjectStore::BatchWriter::Buffer(std::span<T> updates, Stage stage) {
    if (mode_ != Atomicity::kPerKey) {
        mode_.reset();
        return;
    }
    constexpr bool primary = std::is_same_v<T, const WriteTarget>;
    if (rows_.empty()) {
        rows_.reserve(updates.size());
        keys_.reserve(updates.size());
    }
    for (size_t i = 0; i < updates.size(); ++i) {
        auto& u = updates[i];
        const auto& item = u.item;
        auto& row = Row(i, item.key);
        if (item.key.empty()) row.error = ErrorCode::INVALID_PARAMS;
        // Primary retries keep the version of each input. All other edits
        // for a key must agree on one version.
        if constexpr (!primary) {
            if (item.version != Version{}) {
                if (row.version != Version{} && row.version != item.version)
                    row.error = ErrorCode::INVALID_VERSION;
                row.version = item.version;
            }
            if (row.error != ErrorCode::OK) continue;
        }
        stage(row, u);
    }
}

void ObjectStore::BatchWriter::AddReplicas(Batch<AllocateTarget> requests) {
    Buffer(requests, [](Change& row, const auto& req) {
        if (!req.bytes || req.segment.empty() ||
            (row.bytes && row.bytes != req.bytes) ||
            std::ranges::find(row.segments, req.segment) != row.segments.end())
            row.error = ErrorCode::INVALID_PARAMS;
        row.bytes = req.bytes;
        row.segments.emplace_back(req.segment);
    });
}
void ObjectStore::BatchWriter::AddReplicas(
    std::span<PreparedInstall> requests) {
    Buffer(requests, [](Change& row, auto& req) {
        if (!req.expected) {
            row.resources.push_back(std::move(req.resource));
            return;
        }
        auto& swaps = row.swaps ? *row.swaps : row.swaps.emplace();
        const auto& old = *req.expected;
        if (!old.memory || std::ranges::any_of(swaps, [&](const auto& swap) {
                return std::get<0>(swap) == old.id;
            }))
            row.error = ErrorCode::INVALID_PARAMS;
        else
            swaps.emplace_back(old.id,
                               old.memory->buffer_descriptor.buffer_address_,
                               std::move(req.resource));
    });
}
void ObjectStore::BatchWriter::Complete(Batch<WriteTarget> requests,
                                        bool revoke) {
    if (writes_.empty()) writes_.reserve(requests.size());
    Buffer(requests, [&](Change& row, const WriteTarget& req) {
        if (!row.inputs.empty() && row.revoke != revoke)
            row.error = ErrorCode::INVALID_PARAMS;
        row.revoke = revoke;
        row.inputs.push_back(writes_.size());
        writes_.emplace_back(req.item.version, req.value);
    });
}
void ObjectStore::BatchWriter::SetReplicaStatus(Batch<WriteTarget> updates) {
    Complete(updates, false);
}
void ObjectStore::BatchWriter::SetReplicaStatus(Batch<InPlaceReset> updates) {
    Buffer(updates,
           [](Change& row, const auto& u) { row.Set(row.reset, u.value); });
}
void ObjectStore::BatchWriter::SetReplicaStatus(Batch<ReplicaTarget> entries) {
    Buffer(entries, [](Change& row, const auto& e) {
        row.completed.push_back(e.value);
    });
}
void ObjectStore::BatchWriter::DropReplicas(Batch<WriteTarget> entries) {
    Complete(entries, true);
}
void ObjectStore::BatchWriter::DropReplicas(Batch<ReplicaTarget> entries,
                                            GuardMode guard) {
    Buffer(entries, [guard](Change& row, const auto& e) {
        if (!row.removed.empty() && row.guard != guard)
            row.error = ErrorCode::INVALID_PARAMS;
        row.guard = guard;
        row.removed.push_back(e.value);
    });
}
void ObjectStore::BatchWriter::DropReplicas(Batch<BucketKey> keys,
                                            const UUID& owner) {
    if (mode_ != Atomicity::kAllOrNone || (!bucket_.empty() && owner_ != owner))
        mode_.reset();
    owner_ = owner;
    for (const auto& [id, key] : keys)
        if (!id.IsValid() || key.empty() || (tenant_ && *tenant_ != id))
            mode_.reset();
    bucket_.insert(bucket_.end(), keys.begin(), keys.end());
}
void ObjectStore::BatchWriter::PinReplicas(Batch<PinChange> pins, bool pin) {
    Buffer(pins, [pin](Change& row, const auto& p) {
        if (pin == (p.release != nullptr))
            row.error = ErrorCode::INVALID_PARAMS;
        row.Set(row.pin, p.id);
        row.release = p.release;
    });
}
void ObjectStore::BatchWriter::GrantLeases(Batch<TimedUpdate> grants,
                                           LeaseKind kind) {
    Buffer(grants, [kind, limit = store_.options.max_soft_pin](Change& row,
                                                               const auto& g) {
        if (g.value.count() < 0 ||
            (kind == LeaseKind::kSoftPin && g.value > limit))
            row.error = ErrorCode::INVALID_PARAMS;
        else if (kind == LeaseKind::kSoftPin)
            row.Set(row.soft, g.value);
        else if (!row.lease || *row.lease < g.value)
            row.lease = g.value;
    });
}

ObjectStore::WriteResults ObjectStore::BatchWriter::Finish() {
    using E = ErrorCode;
    WriteResults out;
    keys_.clear();
    auto rows = std::move(rows_);
    auto writes = std::move(writes_);
    const auto mode = std::exchange(mode_, std::nullopt);
    if (!mode) {
        out.items.assign(std::max<size_t>(1, rows.size()),
                         tl::unexpected(E::INVALID_PARAMS));
        return out;
    }
    if (*mode == Atomicity::kAllOrNone) {
        if (!bucket_.empty())
            out.items.push_back(store_.RemoveBucket(owner_, bucket_));
        return out;
    }
    if (rows.empty()) return out;
    auto* ns = store_.directory.Lookup(*tenant_);
    // Only homogeneous primary batches return a status per input, including
    // repeats.
    const auto plain = [&](const Change& r) {
        return !r.inputs.empty() && r.error == E::OK &&
               r.revoke == rows.front().revoke && !r.HasReplicaEdits() &&
               !r.reset && !r.soft &&
               r.lease.value_or(Duration{}) == Duration{};
    };
    const bool replay =
        writes.size() > rows.size() && std::ranges::all_of(rows, plain);
    out.items.resize(replay ? writes.size() : rows.size(),
                     tl::unexpected(E::OBJECT_NOT_FOUND));
    std::vector<SegmentPool::Destinations> work;
    size_t pins = 0, publications = 0;
    for (size_t i = 0; i < rows.size(); ++i) {
        auto& row = rows[i];
        if (!replay && row.inputs.size() > 1) row.error = E::INVALID_PARAMS;
        row.error = row.Validate();
        if (row.error != E::OK) {
            out.items[i] = tl::unexpected(row.error);
            continue;
        }
        if (row.pin && !row.release) ++pins;
        publications += row.inputs.empty() ? row.completed.size() : !row.revoke;
        if (row.bytes) {
            if (work.empty()) work.reserve(rows.size());
            work.push_back({row.segments, row.bytes, row.resources, row.error});
        }
    }
    if (!ns) return out;
    if (!work.empty()) {
        store_.discarded.ReleaseDue(Clock::now());
        store_.pool.BatchAllocate(work);
    }
    std::shared_ptr<const Pin::Origin> origin;
    if (pins) {
        out.pins.reserve(pins);
        origin =
            std::make_shared<Pin::Origin>(store_.weak_from_this(), *tenant_);
    }
    out.published.reserve(publications);
    ns->objects.BatchWrite(
        Batch<Change>(rows), [&](const route::WriteGuard& slot, size_t i) {
            auto& row = rows[i];
            if (row.inputs.empty()) {
                out.items[i] = row.Commit(store_, *ns, slot, out, i, origin);
                return;
            }
            for (auto input : row.inputs) {
                row.write = &writes[input];
                out.items[replay ? input : i] =
                    row.Commit(store_, *ns, slot, out, i, origin);
                if (!replay || !slot.has_object()) break;
                row.completed.clear();
                row.removed.clear();
            }
        });
    return out;
}

ErrorCode ObjectStore::Change::Select(const State& store, Slot slot,
                                      const Replica* source,
                                      Clock::time_point now) {
    using E = ErrorCode;
    auto& m = slot.metadata();
    const bool processing = slot.state().is_processing;
    if (processing && !completed.empty()) return E::INVALID_WRITE;
    if (write) {
        const auto& w = write->second;
        if (w.writer != m.client_id) return E::ILLEGAL_CLIENT;
        if (w.allocation != m.shared_kv_allocation_id ||
            (revoke && !processing))
            return E::INVALID_WRITE;
        bool found = false;
        for (const auto& r : m.GetAllReplicas()) {
            if (r.status() == ReplicaStatus::REMOVED ||
                (w.type == ReplicaType::ALL
                     ? (r.is_disk_replica() || r.is_local_disk_replica())
                     : r.type() != w.type))
                continue;
            if (!revoke && !r.is_available()) return E::REPLICA_IS_GONE;
            found = true;
            if (!revoke && r.is_completed()) continue;
            if (!r.is_processing() || !processing) return E::INVALID_WRITE;
            (revoke ? removed : completed).push_back(r.id());
        }
        return found ? E::OK : E::INVALID_WRITE;
    }
    for (auto id : completed) {
        const auto* r = m.GetReplicaByID(id);
        if (!r || !r->is_processing() || !r->is_available())
            return E::REPLICA_IS_GONE;
    }
    if (removed.empty()) return E::OK;
    if (guard == GuardMode::kEvictable) {
        auto survives = [&](const Replica& r) {
            return Replica::Readable(r) && !IncludesReplica(removed, r.id());
        };
        auto safe = [&](ReplicaID id) {
            const auto* r = m.GetReplicaByID(id);
            return r && r->is_memory_replica() && Replica::Readable(*r) &&
                   (r == source ? release && r->get_refcnt() == 1
                                : !r->is_busy());
        };
        if (processing || lease > Duration::zero() || soft > Duration::zero() ||
            store.EvictionBlock(m, now, false) ||
            !std::ranges::all_of(removed, safe) ||
            !(m.HasReplica(survives) ||
              std::ranges::any_of(resources, survives)))
            removed.clear();
        return E::OK;
    }
    if (processing) return E::INVALID_WRITE;
    if (guard == GuardMode::kLeaseExpired && !m.IsLeaseExpired(now))
        return E::OBJECT_HAS_LEASE;
    for (auto id : removed) {
        const auto* r = m.GetReplicaByID(id);
        if (!r || r->status() == ReplicaStatus::REMOVED ||
            IncludesReplica(completed, id))
            return E::INVALID_PARAMS;
        const bool releasing = source == r && release;
        if (r->get_refcnt() > (releasing ? 1u : 0u) ||
            (r == source && !releasing))
            return E::OBJECT_REPLICA_BUSY;
        if (r->is_memory_replica() && r->is_completed() &&
            !m.IsLeaseExpired(now) && (!releasing || store.journal.IsEnabled()))
            return E::OBJECT_HAS_LEASE;
    }
    return E::OK;
}

ObjectStore::Result<uint64_t> ObjectStore::Change::CheckInstalls(Slot slot) {
    using E = ErrorCode;
    auto& m = slot.metadata();
    if (bytes && bytes != m.TotalLength())
        return tl::unexpected(E::INVALID_PARAMS);
    for (const auto& name : segments)
        if (m.HasReplica([&](const Replica& r) { return r.on_segment(name); }))
            return tl::unexpected(E::OBJECT_ALREADY_EXISTS);
    if (swaps)
        for (const auto& [id, address, replacement] : *swaps) {
            auto* old = m.GetReplicaByID(id);
            if (!old || !old->is_live_memory_replica() ||
                old->get_descriptor()
                        .get_memory_descriptor()
                        .buffer_descriptor.buffer_address_ != address ||
                !replacement.is_live_memory_replica() ||
                !replacement.is_available() ||
                replacement.get_memory_buffer_size() != m.TotalLength() ||
                IncludesReplica(removed, id))
                return tl::unexpected(E::INVALID_VERSION);
        }
    uint64_t extra = 0;
    for (auto it = resources.begin(); it != resources.end();) {
        const auto& r = *it;
        if (!r.is_available()) return tl::unexpected(E::REPLICA_IS_GONE);
        if (r.is_memory_replica()) {
            if (!version.generation || slot.state().is_processing ||
                (!r.is_completed() && !r.is_processing()) ||
                r.get_memory_buffer_size() != m.TotalLength() ||
                extra > UINT64_MAX - m.TotalLength())
                return tl::unexpected(E::INVALID_PARAMS);
            extra += m.TotalLength();
        } else {
            if (!r.is_local_disk_replica() || !r.is_completed() ||
                r.get_descriptor().get_local_disk_descriptor().object_size !=
                    m.TotalLength())
                return tl::unexpected(E::INVALID_PARAMS);
            const auto owner = r.get_local_disk_client_id();
            const auto same = [&](const Replica& old) {
                return old.status() != ReplicaStatus::REMOVED &&
                       old.get_local_disk_client_id() == owner;
            };
            if (m.HasReplica(same) ||
                std::any_of(resources.begin(), it, same)) {
                it = resources.erase(it);
                continue;
            }
        }
        ++it;
    }
    return extra;
}

ObjectStore::Status ObjectStore::Change::Commit(
    State& store, metadata::Namespace& ns, Slot slot, WriteResults& result,
    size_t idx, const std::shared_ptr<const Pin::Origin>& origin) {
    if (error != ErrorCode::OK) return tl::unexpected(error);
    const auto now = Clock::now();
    auto& m = slot.metadata();
    using E = ErrorCode;
    auto& state = slot.state();
    const Version current{slot.generation(), m.put_start_time};
    if ((version != Version{} && version != current) ||
        (write && write->first != Version{} && write->first != current))
        return tl::unexpected(E::INVALID_VERSION);
    if (!release && !m.IsValid()) return tl::unexpected(E::OBJECT_NOT_FOUND);
    if ((write || reset) && !revoke && store.Protected(m))
        return tl::unexpected(E::UNAVAILABLE_IN_CURRENT_STATUS);
    if (reset) {
        if (state.is_processing || !m.IsLeaseExpired(now) ||
            !OrdinaryMemory(m) || m.HasReplica(&Replica::fn_is_busy) ||
            !m.AllReplicas(Replica::Readable))
            return tl::unexpected(E::UNAVAILABLE_IN_CURRENT_STATUS);
        if (auto ok = ns.Grow(slot, 0); !ok) return ok;
        m.client_id = reset->writer;
        m.put_start_time = now;
        state.kv_content_invalidated = true;
        m.MutablePart(0).SetChecksum(std::nullopt);
        result.targets.resize(result.items.size());
        result.targets[idx] =
            Begin(slot, std::move(reset->session), reset->soft_pin);
        State::SyncObjectCounts(m);
        return {};
    }
    auto* source = pin ? m.GetReplicaByID(*pin) : nullptr;
    Replica::Descriptor descriptor;
    if (soft) {
        if (m.shared_kv_allocation_id || m.HasReplica([](const Replica& r) {
                return r.is_shared_kv_replica();
            }))
            return tl::unexpected(E::NOT_SUPPORTED);
        if (state.is_processing || m.pending_soft_pin_action ||
            !m.HasReplica(&Replica::fn_is_completed))
            return tl::unexpected(E::REPLICA_IS_NOT_READY);
    }
    if (pin && !source) return tl::unexpected(E::REPLICA_IS_GONE);
    if (release && !source->OwnsPin(release->held_))
        return tl::unexpected(E::INVALID_VERSION);
    if (source && !release &&
        (!source->is_completed() ||
         !source->getDescriptorIfAvailable(descriptor)))
        return tl::unexpected(E::REPLICA_IS_NOT_READY);
    auto growth = write ? Result<uint64_t>(0) : CheckInstalls(slot);
    if (!growth) return tl::unexpected(growth.error());
    if (auto err = Select(store, slot, source, now); err != E::OK)
        return tl::unexpected(err);
    if (*growth) {
        if (auto ok = ns.Grow(slot, *growth); !ok) return ok;
    }
    const bool logged =
        store.journal.IsEnabled() &&
        (!completed.empty() || revoke ||
         std::ranges::any_of(removed,
                             [&](ReplicaID id) {
                                 return m.GetReplicaByID(id)->is_completed();
                             }) ||
         std::ranges::any_of(resources, &Replica::is_completed));
    if (logged) {
        if (auto ok = store.Persist(ns.id(), slot, *this); !ok) return ok;
    }
    // Capture or release the source before additions can relocate it.
    if (release)
        release->held_.Reset();
    else if (source)
        result.pins.push_back(
            {idx, Pin(origin, std::move(key), *source), std::move(descriptor)});
    if (swaps)
        for (auto& [id, address, r] : *swaps)
            m.GetReplicaByID(id)->SwapBinding(r);
    if (!completed.empty() || !removed.empty() || !resources.empty()) {
        Publish(store, ns, slot, now, logged, result, idx);
        if (!slot.has_object()) return {};
    }
    if (lease) m.GrantReadLease(*lease);
    if (soft)
        store.deadlines.Apply(
            ns.id(), slot.key(),
            m.ApplySoftPin({SoftPinAction::ENABLE, *soft}, now));
    return {};
}

void ObjectStore::Change::Publish(State& store, metadata::Namespace& ns,
                                  Slot slot, Clock::time_point now, bool logged,
                                  WriteResults& result, size_t idx) {
    auto& m = slot.metadata();
    auto& state = slot.state();
    const Version published_version{slot.generation(), m.put_start_time};
    auto report = [&](const Replica& r) {
        if (!r.is_memory_replica() || !r.is_completed()) return;
        const auto& owner = r.getClientSession();
        result.published.push_back(
            {key.empty() ? std::string(slot.key()) : std::exchange(key, {}),
             published_version, r.id(),
             owner ? std::optional(owner->ClientId()) : std::nullopt,
             m.TotalLength()});
    };
    bool commit_soft = false;
    for (const auto id : completed) {
        commit_soft |= m.PendingSoftPinOwnsReplica(id);
        m.CommitSessionTag(id);
        auto* r = m.GetReplicaByID(id);
        if (r->is_completed()) continue;
        r->mark_complete();
        report(*r);
    }
    if (!completed.empty()) {
        if (write) {
            m.MutablePart(0).SetChecksum(write->second.checksum);
            if (!lease) m.ExtendReadLeaseTo(now);
        }
        if (commit_soft)
            store.deadlines.Apply(ns.id(), slot.key(),
                                  m.CommitPendingSoftPin(now));
    }
    if (!write && !resources.empty()) {
        result.targets.resize(result.items.size());
        result.targets[idx].version = published_version;
        auto& targets = result.targets[idx].replicas;
        targets.reserve(resources.size());
        for (const auto& r : resources) {
            targets.push_back(r.get_descriptor());
            report(r);
        }
        m.AddReplicas(std::move(resources));
    }
    if (!removed.empty() && !logged) {
        const auto until = m.EvictionDeadline();
        resources = store.Detach(ns, slot, removed);
        if (!write && until > now &&
            std::ranges::any_of(resources, [](const Replica& r) {
                return r.is_completed() && r.is_memory_replica();
            }))
            store.discarded.Add(std::move(resources), until);
        if (!slot.has_object()) return;
    } else
        State::SyncObjectCounts(m);
    if (!removed.empty()) {
        m.ClearPendingSoftPinIfNoViableReplica();
        m.ClearSessionTagIfNoViableReplica();
    }
    if (write) state.is_processing = m.HasReplica(&Replica::fn_is_processing);
}

}  // namespace mooncake
